// tftpclient_go/internal/web/server.go
package web

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"tftpclient_go/internal/config"
	"tftpclient_go/internal/eventbus"
	"tftpclient_go/internal/serverconfig"
	"tftpclient_go/internal/store"
)

// App is the interface the web package expects from the application layer.
type App interface {
	Config() *config.Config
	ServerConfig() *serverconfig.Config
	ApplyConfig(updates map[string]string) error
	ReloadServers()
	ManualSend(filePath, serverName string) error
	Uptime() time.Duration
	ActiveSends() int
}

// Server serves the web UI and REST API.
type Server struct {
	app        App
	store      *store.Store
	configPath string
	mux        *http.ServeMux
}

// New creates an HTTP Server with all routes registered.
func New(app App, st *store.Store, cfgPath, addr string) (*http.Server, error) {
	s := &Server{app: app, store: st, configPath: cfgPath, mux: http.NewServeMux()}
	s.registerRoutes()

	return &http.Server{
		Addr:         addr,
		Handler:      s.mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}, nil
}

func (s *Server) registerRoutes() {
	// Static files
	staticFS, _ := fs.Sub(staticFiles, "static")
	s.mux.Handle("GET /", http.FileServer(http.FS(staticFS)))

	// Config
	s.mux.HandleFunc("GET /api/config", s.handleGetConfig)
	s.mux.HandleFunc("PUT /api/config", s.handleUpdateConfig)
	s.mux.HandleFunc("POST /api/config/save", s.handleSaveConfig)

	// Servers
	s.mux.HandleFunc("GET /api/servers", s.handleGetServers)
	s.mux.HandleFunc("POST /api/servers", s.handleAddServer)
	s.mux.HandleFunc("PUT /api/servers/", s.handleUpdateServer)

	// Events
	s.mux.HandleFunc("GET /api/events", s.handleQueryEvents)
	s.mux.HandleFunc("GET /api/events/stats", s.handleEventStats)

	// Status
	s.mux.HandleFunc("GET /api/status", s.handleStatus)

	// Files and manual send
	s.mux.HandleFunc("GET /api/files", s.handleListFiles)
	s.mux.HandleFunc("POST /api/send", s.handleSendFile)
}

// --- Config handlers ---

func (s *Server) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	cfg := s.app.Config()
	cfgMap := configToMap(cfg)
	// Overlay with store values (reflects web changes)
	if s.store != nil {
		if dbCfg, err := s.store.GetConfig(); err == nil {
			for k, v := range dbCfg {
				cfgMap[k] = v
			}
		}
	}
	writeJSON(w, cfgMap)
}

func (s *Server) handleUpdateConfig(w http.ResponseWriter, r *http.Request) {
	var updates map[string]string
	if err := json.NewDecoder(r.Body).Decode(&updates); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if err := s.app.ApplyConfig(updates); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	// Persist to store
	if s.store != nil {
		for k, v := range updates {
			s.store.SetConfig(k, v)
		}
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

func (s *Server) handleSaveConfig(w http.ResponseWriter, r *http.Request) {
	// Save current SQLite config back to config.yaml
	if s.store == nil {
		writeError(w, http.StatusPreconditionFailed, "store not enabled")
		return
	}
	dbCfg, err := s.store.GetConfig()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	cfg := s.app.Config()

	// Apply DB values to a copy of the config struct
	applyMapToConfig(dbCfg, cfg)

	// Merge servers from store
	if servers, err := s.store.GetServers(); err == nil {
		cfg.Servers = make([]config.ServerEntry, 0, len(servers))
		for _, sr := range servers {
			cfg.Servers = append(cfg.Servers, config.ServerEntry{
				Name:     sr.Name,
				Address:  sr.Address,
				Port:     uint16(sr.Port),
				Enabled:  sr.Enabled,
				Priority: sr.Priority,
			})
		}
	}

	data, err := yaml.Marshal(cfg)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := os.WriteFile(s.configPath, data, 0644); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

// --- Server handlers ---

func (s *Server) handleGetServers(w http.ResponseWriter, r *http.Request) {
	if s.store != nil {
		servers, err := s.store.GetServers()
		if err == nil {
			writeJSON(w, servers)
			return
		}
	}
	// Fall back to config
	srvCfg := s.app.ServerConfig()
	enabled := srvCfg.EnabledServers()
	type serverOut struct {
		Name     string `json:"name"`
		Address  string `json:"address"`
		Port     uint16 `json:"port"`
		Enabled  bool   `json:"enabled"`
		Priority int    `json:"priority"`
	}
	var out []serverOut
	for _, srv := range enabled {
		out = append(out, serverOut{srv.Name, srv.Address, srv.Port, true, srv.Priority})
	}
	writeJSON(w, out)
}

func (s *Server) handleUpdateServer(w http.ResponseWriter, r *http.Request) {
	// Extract server name from path: /api/servers/{name}
	name := strings.TrimPrefix(r.URL.Path, "/api/servers/")
	if name == "" {
		writeError(w, http.StatusBadRequest, "missing server name")
		return
	}
	var body map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if s.store != nil {
		newName, _ := body["name"].(string)
		addr, _ := body["address"].(string)
		port := int(getFloat(body, "port"))
		enabled := true
		if v, ok := body["enabled"]; ok {
			if b, ok := v.(bool); ok {
				enabled = b
			} else if n, ok := v.(float64); ok {
				enabled = n != 0
			}
		}
		priority := int(getFloat(body, "priority"))

		sr := store.ServerRow{Name: newName, Address: addr, Port: port, Enabled: enabled, Priority: priority}
		if sr.Name == "" {
			sr.Name = name
		} else if sr.Name != name {
			// Rename: delete old name first
			s.store.DeleteServer(name)
		}
		if err := s.store.UpsertServer(sr); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	s.app.ReloadServers()
	writeJSON(w, map[string]string{"status": "ok"})
}

func getFloat(m map[string]interface{}, key string) float64 {
	if v, ok := m[key]; ok {
		if f, ok := v.(float64); ok {
			return f
		}
	}
	return 0
}

func (s *Server) handleAddServer(w http.ResponseWriter, r *http.Request) {
	var sr store.ServerRow
	if err := json.NewDecoder(r.Body).Decode(&sr); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if sr.Name == "" || sr.Address == "" || sr.Port == 0 {
		writeError(w, http.StatusBadRequest, "name, address, and port are required")
		return
	}
	if s.store != nil {
		if err := s.store.UpsertServer(sr); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	s.app.ReloadServers()
	writeJSON(w, map[string]string{"status": "ok"})
}

// --- Event handlers ---

func (s *Server) handleQueryEvents(w http.ResponseWriter, r *http.Request) {
	if s.store == nil {
		writeJSON(w, &store.EventQueryResult{Events: []eventbus.Event{}, Total: 0})
		return
	}
	typ := r.URL.Query().Get("type")
	limit := parseIntParam(r, "limit", 50)
	offset := parseIntParam(r, "offset", 0)

	result, err := s.store.QueryEvents(typ, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, result)
}

func (s *Server) handleEventStats(w http.ResponseWriter, r *http.Request) {
	if s.store == nil {
		writeJSON(w, &store.Stats{})
		return
	}
	stats, err := s.store.GetStats()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, stats)
}

// --- Status handler ---

type statusResp struct {
	Uptime       string `json:"uptime"`
	ActiveSends  int    `json:"active_sends"`
	MaxSendSess  int    `json:"max_send_sessions"`
	LocalPort    int    `json:"local_port"`
	SchedulePol  string `json:"schedule_policy"`
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	cfg := s.app.Config()
	writeJSON(w, statusResp{
		Uptime:       s.app.Uptime().Truncate(time.Second).String(),
		ActiveSends:  s.app.ActiveSends(),
		MaxSendSess:  cfg.MaxSendSessions,
		LocalPort:    int(cfg.LocalPort),
		SchedulePol:  cfg.SchedulePolicy,
	})
}

// --- File handlers ---

type fileInfo struct {
	Name    string    `json:"name"`
	Path    string    `json:"path"`
	Size    int64     `json:"size"`
	ModTime time.Time `json:"mod_time"`
}

func (s *Server) handleListFiles(w http.ResponseWriter, r *http.Request) {
	dir := s.app.Config().ComtradePath
	entries, err := os.ReadDir(dir)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var files []fileInfo
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		files = append(files, fileInfo{
			Name:    e.Name(),
			Path:    filepath.Join(dir, e.Name()),
			Size:    info.Size(),
			ModTime: info.ModTime(),
		})
	}
	writeJSON(w, files)
}

type sendReq struct {
	File   string `json:"file"`
	Server string `json:"server"`
}

func (s *Server) handleSendFile(w http.ResponseWriter, r *http.Request) {
	var req sendReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.File == "" {
		writeError(w, http.StatusBadRequest, "file is required")
		return
	}

	// Security: path must be within ComtradePath
	comtradePath := s.app.Config().ComtradePath
	if err := validatePath(req.File, comtradePath); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if err := s.app.ManualSend(req.File, req.Server); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

func validatePath(filePath, baseDir string) error {
	if strings.Contains(filePath, "..") {
		return fmt.Errorf("invalid path: %s", filePath)
	}
	abs, err := filepath.Abs(filePath)
	if err != nil {
		return fmt.Errorf("resolve path: %w", err)
	}
	baseAbs, err := filepath.Abs(baseDir)
	if err != nil {
		return fmt.Errorf("resolve base: %w", err)
	}
	// Check the file is within baseDir or equals baseDir+filename
	baseAbs = filepath.Clean(baseAbs) + string(filepath.Separator)
	if !strings.HasPrefix(filepath.Clean(abs)+string(filepath.Separator), baseAbs) && filepath.Clean(abs) != filepath.Clean(baseAbs) {
		return fmt.Errorf("file not in comtrade path")
	}
	return nil
}

// --- Helpers ---

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func parseIntParam(r *http.Request, key string, def int) int {
	v := r.URL.Query().Get(key)
	if v == "" {
		return def
	}
	var n int
	fmt.Sscanf(v, "%d", &n)
	return n
}

func configToMap(cfg *config.Config) map[string]string {
	return map[string]string{
		"local_port":           fmt.Sprintf("%d", cfg.LocalPort),
		"scan_interval":        cfg.ScanInterval.String(),
		"comtrade_path":        cfg.ComtradePath,
		"is_backup":            fmt.Sprintf("%v", cfg.IsBackup),
		"backup_path":          cfg.BackupPath,
		"log_path":             cfg.LogPath,
		"max_receive_sessions": fmt.Sprintf("%d", cfg.MaxReceiveSessions),
		"max_send_sessions":    fmt.Sprintf("%d", cfg.MaxSendSessions),
		"schedule_policy":      cfg.SchedulePolicy,
		"web_port":             fmt.Sprintf("%d", cfg.WebPort),
		"web_bind":             cfg.WebBind,
		"log_output":           cfg.LogOutput,
		"event_socket_path":    cfg.EventSocketPath,
		"tftp_timeout":         cfg.TFTP.Timeout.String(),
		"tftp_max_retries":     fmt.Sprintf("%d", cfg.TFTP.MaxRetries),
		"tftp_block_size":      fmt.Sprintf("%d", cfg.TFTP.BlockSize),
	}
}

func applyMapToConfig(m map[string]string, cfg *config.Config) {
	// This is a best-effort write-back from DB to YAML.
	// Only scalar values are supported.
	for k, v := range m {
		switch k {
		case "local_port":
			fmt.Sscanf(v, "%d", &cfg.LocalPort)
		case "scan_interval":
			if d, err := time.ParseDuration(v); err == nil {
				cfg.ScanInterval = d
			}
		case "comtrade_path":
			cfg.ComtradePath = v
		case "is_backup":
			cfg.IsBackup = v == "true"
		case "backup_path":
			cfg.BackupPath = v
		case "log_path":
			cfg.LogPath = v
		case "max_receive_sessions":
			fmt.Sscanf(v, "%d", &cfg.MaxReceiveSessions)
		case "max_send_sessions":
			fmt.Sscanf(v, "%d", &cfg.MaxSendSessions)
		case "schedule_policy":
			cfg.SchedulePolicy = v
		case "event_socket_path":
			cfg.EventSocketPath = v
		case "tftp_timeout":
			if d, err := time.ParseDuration(v); err == nil {
				cfg.TFTP.Timeout = d
			}
		case "tftp_max_retries":
			fmt.Sscanf(v, "%d", &cfg.TFTP.MaxRetries)
		case "tftp_block_size":
			fmt.Sscanf(v, "%d", &cfg.TFTP.BlockSize)
		}
	}
}

