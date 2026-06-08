// tftpclient_go/internal/app/app.go
package app

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/natefinch/lumberjack"
	"github.com/pin/tftp/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"tftpclient_go/internal/config"
	"tftpclient_go/internal/eventbus"
	"tftpclient_go/internal/filemanager"
	"tftpclient_go/internal/scheduler"
	"tftpclient_go/internal/serverconfig"
	"tftpclient_go/internal/store"
	"tftpclient_go/internal/web"
)

// App is the main controller that integrates all components for TFTP
// file transfer operations.
type App struct {
	config     *config.Config
	configPath string
	logger     *zap.SugaredLogger
	fileMgr    *filemanager.Manager
	serverCfg  *serverconfig.Config
	scheduler  *scheduler.Scheduler
	sendState  *SendState
	server     *tftp.Server
	scanTicker *time.Ticker
	ctx        context.Context
	cancel     context.CancelFunc
	sendSem    chan struct{}
	eventBus   *eventbus.Bus
	recvFiles  map[string]struct{} // files currently being received, keyed by full path
	recvMu     sync.Mutex
	db         *store.Store
	webServer  *httpServerWrap
	startTime  time.Time
	activeSends int32
}

// httpServerWrap holds the HTTP server for graceful shutdown.
type httpServerWrap struct {
	*http.Server
}

// New creates a new App instance from the given configuration.
func New(cfg *config.Config, configPath string) (*App, error) {
	ctx, cancel := context.WithCancel(context.Background())
	a := &App{
		config:     cfg,
		configPath: configPath,
		ctx:        ctx,
		cancel:     cancel,
		sendSem:    make(chan struct{}, cfg.MaxSendSessions),
		recvFiles:  make(map[string]struct{}),
		startTime:  time.Now(),
	}

	if err := a.initLogger(); err != nil {
		return nil, fmt.Errorf("init logger: %w", err)
	}

	a.serverCfg = serverconfig.New(cfg.Servers, cfg.SchedulePolicy)
	a.sendState = NewSendState(filepath.Join(cfg.LogPath, "send_state.json"))
	a.fileMgr = filemanager.New(5, a.onFileReadyToSend)
	a.scheduler = scheduler.New(
		a.serverCfg,
		a.onSendRequest,
		a.onAllSucceeded,
		a.onPartialCompleted,
		a.onAllFailed,
	)

	if cfg.EventSocketPath != "" {
		bus, err := eventbus.New(cfg.EventSocketPath)
		if err != nil {
			a.logger.Warnf("Failed to create event bus: %v — IPC disabled", err)
		} else {
			a.eventBus = bus
		}
	}

	if cfg.DBPath != "" {
		db, err := store.New(cfg.DBPath)
		if err != nil {
			a.logger.Warnf("Failed to open database: %v — DB disabled", err)
		} else {
			a.db = db
			a.syncConfigToDB()
			a.logger.Infof("Database opened: %s", cfg.DBPath)
		}
	}

	if cfg.WebPort > 0 && (cfg.WebEnabled == nil || *cfg.WebEnabled) {
		addr := fmt.Sprintf("%s:%d", cfg.WebBind, cfg.WebPort)
		srv, err := web.New(a, a.db, configPath, addr)
		if err != nil {
			a.logger.Warnf("Failed to create web server: %v — Web UI disabled", err)
		} else {
			a.webServer = &httpServerWrap{srv}
			go func() {
				a.logger.Infof("Web server listening on %s", addr)
				if err := srv.ListenAndServe(); err != nil {
					a.logger.Warnf("Web server stopped: %v", err)
				}
			}()
		}
	}

	if err := a.initTFTPServer(); err != nil {
		return nil, fmt.Errorf("init tftp server: %w", err)
	}

	return a, nil
}

func (a *App) syncConfigToDB() {
	cfgMap := map[string]string{
		"local_port":           fmt.Sprintf("%d", a.config.LocalPort),
		"scan_interval":        a.config.ScanInterval.String(),
		"comtrade_path":        a.config.ComtradePath,
		"is_backup":            fmt.Sprintf("%v", a.config.IsBackup),
		"backup_path":          a.config.BackupPath,
		"log_path":             a.config.LogPath,
		"max_receive_sessions": fmt.Sprintf("%d", a.config.MaxReceiveSessions),
		"max_send_sessions":    fmt.Sprintf("%d", a.config.MaxSendSessions),
		"schedule_policy":      a.config.SchedulePolicy,
		"web_port":             fmt.Sprintf("%d", a.config.WebPort),
		"web_bind":             a.config.WebBind,
		"log_output":           a.config.LogOutput,
		"event_socket_path":    a.config.EventSocketPath,
		"tftp_timeout":         a.config.TFTP.Timeout.String(),
		"tftp_max_retries":     fmt.Sprintf("%d", a.config.TFTP.MaxRetries),
		"tftp_block_size":      fmt.Sprintf("%d", a.config.TFTP.BlockSize),
	}
	var servers []store.ServerRow
	for _, s := range a.config.Servers {
		servers = append(servers, store.ServerRow{
			Name:     s.Name,
			Address:  s.Address,
			Port:     int(s.Port),
			Enabled:  s.Enabled,
			Priority: s.Priority,
		})
	}
	if err := a.db.SyncConfigFull(cfgMap, servers); err != nil {
		a.logger.Warnf("Failed to sync config to DB: %v", err)
	}
}

// ---- web.App interface ----

func (a *App) Config() *config.Config              { return a.config }
func (a *App) ServerConfig() *serverconfig.Config   { return a.serverCfg }
func (a *App) Uptime() time.Duration                { return time.Since(a.startTime) }
func (a *App) ActiveSends() int                     { return int(atomic.LoadInt32(&a.activeSends)) }

// ReloadServers rebuilds serverCfg from the store (if available) or from config.
func (a *App) ReloadServers() {
	if a.db != nil {
		rows, err := a.db.GetServers()
		if err == nil && len(rows) > 0 {
			entries := make([]config.ServerEntry, 0, len(rows))
			for _, sr := range rows {
				entries = append(entries, config.ServerEntry{
					Name:     sr.Name,
					Address:  sr.Address,
					Port:     uint16(sr.Port),
					Enabled:  sr.Enabled,
					Priority: sr.Priority,
				})
			}
			a.config.Servers = entries
		}
	}
	a.serverCfg = serverconfig.New(a.config.Servers, a.config.SchedulePolicy)
	a.logger.Infof("Servers reloaded: %d enabled", len(a.serverCfg.EnabledServers()))
}

func (a *App) ApplyConfig(updates map[string]string) error {
	for k, v := range updates {
		switch k {
		case "scan_interval":
			d, err := time.ParseDuration(v)
			if err != nil {
				return fmt.Errorf("invalid scan_interval: %s", v)
			}
			a.config.ScanInterval = d
			if a.scanTicker != nil {
				a.scanTicker.Reset(d)
			}
		case "max_send_sessions":
			var n int
			fmt.Sscanf(v, "%d", &n)
			if n < 1 || n > 100 {
				return fmt.Errorf("max_send_sessions must be 1-100")
			}
			a.config.MaxSendSessions = n
			// Resize semaphore channel (drain and recreate)
			a.sendSem = make(chan struct{}, n)
		case "max_receive_sessions":
			fmt.Sscanf(v, "%d", &a.config.MaxReceiveSessions)
		case "schedule_policy":
			a.config.SchedulePolicy = config.ParseSchedulePolicy(v)
			a.serverCfg = serverconfig.New(a.config.Servers, a.config.SchedulePolicy)
		case "local_port":
			return fmt.Errorf("local_port requires restart")
		default:
			// Generic scalar update
			applyScalar(k, v)
		}
	}
	return nil
}

func applyScalar(k, v string) {
	// Handled in config save; runtime ApplyConfig only cares about
	// the fields enumerated above.
	_ = k
	_ = v
}

func (a *App) ManualSend(filePath, serverName string) error {
	if strings.Contains(filePath, "..") {
		return fmt.Errorf("invalid path")
	}
	if _, err := os.Stat(filePath); err != nil {
		return fmt.Errorf("file not found: %s", filePath)
	}

	if serverName != "" {
		// Find specific server
		var target *serverconfig.Server
		for _, s := range a.serverCfg.EnabledServers() {
			if s.Name == serverName {
				target = &s
				break
			}
		}
		if target == nil {
			return fmt.Errorf("server not found or disabled: %s", serverName)
		}
		go a.handleSend(filePath, *target)
	} else {
		// Send to all enabled servers via scheduler
		a.scheduler.EnqueueFile(filePath)
	}
	return nil
}

func (a *App) emitEvent(evt eventbus.Event) {
	if a.eventBus != nil {
		a.eventBus.Emit(evt)
	}
	if a.config.LogOutput != "file" && a.db != nil {
		if err := a.db.InsertEvent(evt); err != nil {
			a.logger.Warnf("Failed to log event to DB: %v", err)
		}
	}
}

// ---- Core App methods ----

func (a *App) initLogger() error {
	fileSync := zapcore.AddSync(&lumberjack.Logger{
		Filename:   filepath.Join(a.config.LogPath, "tftpclient.log"),
		MaxSize:    a.config.Log.MaxSizeMB,
		MaxBackups: a.config.Log.MaxBackups,
	})
	consoleSync := zapcore.AddSync(os.Stdout)

	fileLevel := parseLevel(a.config.Log.FileLevel)
	consoleLevel := parseLevel(a.config.Log.ConsoleLevel)

	core := zapcore.NewTee(
		zapcore.NewCore(
			zapcore.NewConsoleEncoder(zap.NewDevelopmentEncoderConfig()),
			consoleSync,
			consoleLevel,
		),
		zapcore.NewCore(
			zapcore.NewConsoleEncoder(zap.NewDevelopmentEncoderConfig()),
			fileSync,
			fileLevel,
		),
	)
	a.logger = zap.New(core).Sugar()
	return nil
}

func (a *App) initTFTPServer() error {
	a.server = tftp.NewServer(a.readHandler, a.writeHandler)
	a.server.SetTimeout(a.config.TFTP.Timeout)
	a.server.SetHook(&tftpHook{app: a})
	return nil
}

// tftpHook implements tftp.Hook to capture transfer events for IPC.
type tftpHook struct {
	app *App
}

func (h *tftpHook) OnSuccess(stats tftp.TransferStats) {
	h.app.onTransferSuccess(stats)
}

func (h *tftpHook) OnFailure(stats tftp.TransferStats, err error) {
	h.app.onTransferFailure(stats)
}

// Start starts the TFTP client: begins directory scanning and starts
// the TFTP server listener. This method blocks on the TFTP server.
func (a *App) Start() error {
	a.logger.Info("Starting TFTP client")
	a.logger.Infof("Local port: %d", a.config.LocalPort)
	a.logger.Infof("COMTRADE path: %s", a.config.ComtradePath)
	a.logger.Infof("Max send sessions: %d", a.config.MaxSendSessions)

	servers := a.serverCfg.EnabledServers()
	for _, s := range servers {
		a.logger.Infof("Server: %s (%s:%d, priority=%d)", s.Name, s.Address, s.Port, s.Priority)
	}
	a.logger.Infof("Schedule policy: %s", a.config.SchedulePolicy)

	if len(a.sendState.States) > 0 {
		a.logger.Infof("Loaded send state: %d file(s) with pending sends", len(a.sendState.States))
	}

	a.scanTicker = time.NewTicker(a.config.ScanInterval)
	go a.scanLoop()

	addr := fmt.Sprintf(":%d", a.config.LocalPort)
	a.logger.Infof("TFTP server listening on %s", addr)
	return a.server.ListenAndServe(addr)
}

// Stop gracefully stops the App: cancels scanning, stops the TFTP server.
func (a *App) Stop() {
	a.logger.Info("Stopping TFTP client...")
	a.cancel()
	if a.scanTicker != nil {
		a.scanTicker.Stop()
	}
	a.server.Shutdown()
	if a.eventBus != nil {
		a.eventBus.Close()
	}
	if a.webServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		a.webServer.Shutdown(ctx)
	}
	if a.db != nil {
		a.db.Close()
	}
	a.logger.Info("TFTP client stopped")
}

func (a *App) scanLoop() {
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-a.scanTicker.C:
			a.scanDirectory()
		}
	}
}

func (a *App) scanDirectory() {
	dir := a.config.ComtradePath
	entries, err := os.ReadDir(dir)
	if err != nil {
		a.logger.Warnf("Failed to read directory %s: %v", dir, err)
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if a.fileMgr.IsLocked(path) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		a.fileMgr.UpdateStability(path, info.Size())
		if a.fileMgr.CheckStability(path) {
			a.fileMgr.ClearStability(path)
			a.logger.Infof("File stable, ready to send: %s", path)
			a.fileMgr.MarkPendingSend(path)
		}
	}
}

func (a *App) onFileReadyToSend(filePath string) {
	a.scheduler.EnqueueFile(filePath)
}

func (a *App) onSendRequest(filePath string, server serverconfig.Server) {
	a.handleSend(filePath, server)
}

func (a *App) handleSend(filePath string, server serverconfig.Server) {
	atomic.AddInt32(&a.activeSends, 1)
	defer atomic.AddInt32(&a.activeSends, -1)

	a.sendSem <- struct{}{}
	defer func() { <-a.sendSem }()

	if a.sendState.IsCompleted(filePath, server.Name) {
		a.logger.Infof("Already sent %s to %s, skipping", filepath.Base(filePath), server.Name)
		a.scheduler.NotifyCompleted(filePath, server.Name)
		return
	}

	if !a.fileMgr.MarkSending(filePath) {
		a.scheduler.NotifyFailed(filePath, server.Name, "file locked")
		return
	}

	file, err := os.Open(filePath)
	if err != nil {
		a.fileMgr.MarkIdle(filePath)
		a.scheduler.NotifyFailed(filePath, server.Name, err.Error())
		return
	}
	defer file.Close()

	addr := fmt.Sprintf("%s:%d", server.Address, server.Port)
	client, err := tftp.NewClient(addr)
	if err != nil {
		a.fileMgr.MarkIdle(filePath)
		a.scheduler.NotifyFailed(filePath, server.Name, err.Error())
		return
	}
	client.SetTimeout(a.config.TFTP.Timeout)
	if a.config.TFTP.MaxRetries < 0 {
		client.SetRetries(1 << 30) // -1 = infinite: use very large count
	} else {
		client.SetRetries(a.config.TFTP.MaxRetries)
	}

	wt, err := client.Send(filepath.Base(filePath), "octet")
	if err != nil {
		a.fileMgr.MarkIdle(filePath)
		a.scheduler.NotifyFailed(filePath, server.Name, err.Error())
		return
	}
	n, err := wt.ReadFrom(file)
	if err != nil {
		a.fileMgr.MarkIdle(filePath)
		a.scheduler.NotifyFailed(filePath, server.Name, err.Error())
		return
	}
	a.logger.Infof("Sent %s to %s (%d bytes)", filepath.Base(filePath), server.Name, n)
	a.sendState.MarkCompleted(filePath, server.Name)
	a.fileMgr.MarkIdle(filePath)
	a.scheduler.NotifyCompleted(filePath, server.Name)

	a.emitEvent(eventbus.Event{
		Type:       "file_sent",
		File:       filePath,
		Size:       n,
		Server:     server.Name,
		ServerAddr: addr,
	})
}

func (a *App) onAllSucceeded(filePath string) {
	a.logger.Infof("All servers succeeded for: %s", filePath)
	a.sendState.RemoveFile(filePath)
	a.backupOrDelete(filePath)

	a.emitEvent(eventbus.Event{
		Type:   "send_complete",
		File:   filePath,
		Status: "all_succeeded",
	})
}

func (a *App) onPartialCompleted(filePath string, succeeded, failed []string) {
	a.logger.Warnf("Partial send for %s: succeeded=%v, failed=%v - will retry in 60s",
		filePath, succeeded, failed)

	a.emitEvent(eventbus.Event{
		Type:      "send_complete",
		File:      filePath,
		Status:    "partial",
		Succeeded: succeeded,
		Failed:    failed,
	})

	time.AfterFunc(60*time.Second, func() {
		if _, err := os.Stat(filePath); err == nil {
			a.logger.Infof("Retrying partial file: %s", filePath)
			a.scheduler.EnqueueFile(filePath)
		}
	})
}

func (a *App) onAllFailed(filePath string, reason string) {
	a.emitEvent(eventbus.Event{
		Type:   "send_complete",
		File:   filePath,
		Status: "all_failed",
		Reason: reason,
	})

	// Don't retry if no servers are enabled — the scan loop will pick
	// up the file automatically when servers become available again.
	if strings.Contains(reason, "no enabled") {
		a.logger.Warnf("All servers failed for %s: %s — won't retry (no enabled servers)", filePath, reason)
		return
	}

	a.logger.Warnf("All servers failed for %s: %s - will retry in 30s", filePath, reason)

	time.AfterFunc(30*time.Second, func() {
		if _, err := os.Stat(filePath); err == nil {
			a.logger.Infof("Retrying failed file: %s", filePath)
			a.scheduler.EnqueueFile(filePath)
		}
	})
}

func (a *App) readHandler(filename string, rf io.ReaderFrom) error {
	return nil
}

func (a *App) writeHandler(filename string, wt io.WriterTo) error {
	if strings.Contains(filename, "..") || strings.Contains(filename, "/") || strings.Contains(filename, "\\") {
		return fmt.Errorf("invalid filename: %s", filename)
	}

	filePath := filepath.Join(a.config.ComtradePath, filename)
	if !a.fileMgr.MarkReceiving(filePath) {
		return fmt.Errorf("file locked: %s", filePath)
	}

	a.recvMu.Lock()
	a.recvFiles[filePath] = struct{}{}
	a.recvMu.Unlock()

	file, err := os.Create(filePath)
	if err != nil {
		a.recvMu.Lock()
		delete(a.recvFiles, filePath)
		a.recvMu.Unlock()
		a.fileMgr.MarkIdle(filePath)
		return fmt.Errorf("create file: %w", err)
	}

	n, err := wt.WriteTo(file)
	if err != nil {
		file.Close()
		os.Remove(filePath)
		a.recvMu.Lock()
		delete(a.recvFiles, filePath)
		a.recvMu.Unlock()
		a.fileMgr.MarkIdle(filePath)
		return fmt.Errorf("write file: %w", err)
	}
	file.Close()

	a.logger.Infof("Received %s (%d bytes)", filename, n)
	a.fileMgr.MarkPendingSend(filePath)
	return nil
}

func (a *App) onTransferSuccess(stats tftp.TransferStats) {
	fullPath := filepath.Join(a.config.ComtradePath, stats.Filename)

	a.recvMu.Lock()
	_, isRecv := a.recvFiles[fullPath]
	if isRecv {
		delete(a.recvFiles, fullPath)
	}
	a.recvMu.Unlock()

	if !isRecv {
		return
	}

	var size int64
	if info, err := os.Stat(fullPath); err == nil {
		size = info.Size()
	}

	a.emitEvent(eventbus.Event{
		Type:       "file_received",
		File:       fullPath,
		Size:       size,
		RemoteAddr: stats.RemoteAddr.String(),
	})
}

func (a *App) onTransferFailure(stats tftp.TransferStats) {
	fullPath := filepath.Join(a.config.ComtradePath, stats.Filename)

	a.recvMu.Lock()
	delete(a.recvFiles, fullPath)
	a.recvMu.Unlock()
}

func (a *App) backupOrDelete(filePath string) {
	if a.config.IsBackup {
		dest := filepath.Join(a.config.BackupPath, filepath.Base(filePath))
		if err := copyFile(filePath, dest); err != nil {
			a.logger.Warnf("Backup failed: %v", err)
			return
		}
		os.Remove(filePath)
		a.logger.Infof("Backed up to %s", dest)
	} else {
		os.Remove(filePath)
		a.logger.Infof("Removed %s", filePath)
	}
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, in)
	return err
}

func parseLevel(s string) zapcore.Level {
	switch strings.ToLower(s) {
	case "debug":
		return zapcore.DebugLevel
	case "info":
		return zapcore.InfoLevel
	case "warn":
		return zapcore.WarnLevel
	case "error":
		return zapcore.ErrorLevel
	default:
		return zapcore.InfoLevel
	}
}
