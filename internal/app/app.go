// tftpclient_go/internal/app/app.go
package app

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/natefinch/lumberjack"
	"github.com/pin/tftp/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"tftpclient_go/internal/config"
	"tftpclient_go/internal/filemanager"
	"tftpclient_go/internal/scheduler"
	"tftpclient_go/internal/serverconfig"
)

// App is the main controller that integrates all components for TFTP
// file transfer operations.
type App struct {
	config     *config.Config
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
}

// New creates a new App instance from the given configuration.
func New(cfg *config.Config) (*App, error) {
	ctx, cancel := context.WithCancel(context.Background())
	a := &App{
		config:  cfg,
		ctx:     ctx,
		cancel:  cancel,
		sendSem: make(chan struct{}, cfg.MaxSendSessions),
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

	if err := a.initTFTPServer(); err != nil {
		return nil, fmt.Errorf("init tftp server: %w", err)
	}

	return a, nil
}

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
	return nil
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
	go a.handleSend(filePath, server)
}

func (a *App) handleSend(filePath string, server serverconfig.Server) {
	a.sendSem <- struct{}{}
	defer func() { <-a.sendSem }()

	// Check if already sent to this server (survives restart)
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
	client.SetRetries(a.config.TFTP.MaxRetries)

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
}

func (a *App) onAllSucceeded(filePath string) {
	a.logger.Infof("All servers succeeded for: %s", filePath)
	a.sendState.RemoveFile(filePath)
	a.backupOrDelete(filePath)
}

func (a *App) onPartialCompleted(filePath string, succeeded, failed []string) {
	a.logger.Warnf("Partial send for %s: succeeded=%v, failed=%v - file kept for retry",
		filePath, succeeded, failed)
}

func (a *App) onAllFailed(filePath string, reason string) {
	a.logger.Warnf("All servers failed for %s: %s - file kept for retry", filePath, reason)
}

func (a *App) readHandler(filename string, rf io.ReaderFrom) error {
	// No read (download) support; return nil to disable.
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

	file, err := os.Create(filePath)
	if err != nil {
		a.fileMgr.MarkIdle(filePath)
		return fmt.Errorf("create file: %w", err)
	}

	n, err := wt.WriteTo(file)
	if err != nil {
		file.Close()
		os.Remove(filePath)
		a.fileMgr.MarkIdle(filePath)
		return fmt.Errorf("write file: %w", err)
	}
	file.Close()

	a.logger.Infof("Received %s (%d bytes)", filename, n)
	a.fileMgr.MarkPendingSend(filePath)
	return nil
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
