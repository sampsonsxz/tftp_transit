// tftpclient_go/internal/store/store.go
package store

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"

	"tftpclient_go/internal/eventbus"
)

// Store wraps a SQLite database for config, servers, and event log persistence.
type Store struct {
	db *sql.DB
}

// Stats holds aggregate event counts for the current day.
type Stats struct {
	TodayReceived int `json:"today_received"`
	TodaySent     int `json:"today_sent"`
	TotalEvents   int `json:"total_events"`
}

// EventQueryResult wraps a page of events with total count.
type EventQueryResult struct {
	Events []eventbus.Event `json:"events"`
	Total  int              `json:"total"`
}

// New opens (or creates) the SQLite database at dbPath and runs migrations.
func New(dbPath string) (*Store, error) {
	db, err := sql.Open("sqlite", dbPath+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1) // SQLite serializes writes

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return s, nil
}

func (s *Store) migrate() error {
	ddl := `
	CREATE TABLE IF NOT EXISTS config (
		key        TEXT PRIMARY KEY,
		value      TEXT NOT NULL,
		updated_at TEXT NOT NULL DEFAULT (datetime('now'))
	);

	CREATE TABLE IF NOT EXISTS servers (
		name     TEXT PRIMARY KEY,
		address  TEXT NOT NULL,
		port     INTEGER NOT NULL,
		enabled  INTEGER NOT NULL DEFAULT 1,
		priority INTEGER NOT NULL DEFAULT 0
	);

	CREATE TABLE IF NOT EXISTS event_log (
		id          INTEGER PRIMARY KEY AUTOINCREMENT,
		timestamp   TEXT NOT NULL,
		type        TEXT NOT NULL,
		file_path   TEXT NOT NULL,
		filename    TEXT NOT NULL DEFAULT '',
		file_size   INTEGER DEFAULT 0,
		remote_addr TEXT DEFAULT '',
		server_name TEXT DEFAULT '',
		server_addr TEXT DEFAULT '',
		status      TEXT DEFAULT '',
		detail      TEXT DEFAULT ''
	);

	CREATE INDEX IF NOT EXISTS idx_event_log_ts ON event_log(timestamp);
	CREATE INDEX IF NOT EXISTS idx_event_log_type ON event_log(type);
	`
	_, err := s.db.Exec(ddl)
	return err
}

// SetConfig upserts a single config key-value pair.
func (s *Store) SetConfig(key, value string) error {
	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO config (key, value, updated_at) VALUES (?, ?, datetime('now'))`,
		key, value,
	)
	return err
}

// GetConfig returns all config key-value pairs.
func (s *Store) GetConfig() (map[string]string, error) {
	rows, err := s.db.Query(`SELECT key, value FROM config ORDER BY key`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]string)
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, rows.Err()
}

// GetServers returns all servers from the database.
func (s *Store) GetServers() ([]ServerRow, error) {
	rows, err := s.db.Query(`SELECT name, address, port, enabled, priority FROM servers ORDER BY priority, name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ServerRow
	for rows.Next() {
		var sr ServerRow
		if err := rows.Scan(&sr.Name, &sr.Address, &sr.Port, &sr.Enabled, &sr.Priority); err != nil {
			return nil, err
		}
		out = append(out, sr)
	}
	return out, rows.Err()
}

// ServerRow represents a server entry stored in SQLite.
type ServerRow struct {
	Name     string `json:"name"`
	Address  string `json:"address"`
	Port     int    `json:"port"`
	Enabled  bool   `json:"enabled"`
	Priority int    `json:"priority"`
}

// UpsertServer inserts or updates a single server entry.
func (s *Store) UpsertServer(sr ServerRow) error {
	enabled := 0
	if sr.Enabled {
		enabled = 1
	}
	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO servers (name, address, port, enabled, priority) VALUES (?, ?, ?, ?, ?)`,
		sr.Name, sr.Address, sr.Port, enabled, sr.Priority,
	)
	return err
}

// DeleteServer removes a server entry by name.
func (s *Store) DeleteServer(name string) error {
	_, err := s.db.Exec(`DELETE FROM servers WHERE name = ?`, name)
	return err
}

// InsertEvent writes a single event record to the database.
func (s *Store) InsertEvent(evt eventbus.Event) error {
	detail := ""
	if len(evt.Succeeded) > 0 || len(evt.Failed) > 0 || evt.Reason != "" {
		// Build a compact JSON detail string manually
		detail = buildDetail(evt)
	}
	_, err := s.db.Exec(
		`INSERT INTO event_log (timestamp, type, file_path, filename, file_size, remote_addr, server_name, server_addr, status, detail)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		evt.Timestamp.UTC().Format("2006-01-02T15:04:05Z"),
		evt.Type,
		evt.File,
		evt.Filename,
		evt.Size,
		evt.RemoteAddr,
		evt.Server,
		evt.ServerAddr,
		evt.Status,
		detail,
	)
	return err
}

func buildDetail(evt eventbus.Event) string {
	parts := make([]byte, 0, 256)
	parts = append(parts, '{')
	if evt.Reason != "" {
		parts = append(parts, `"reason":"`...)
		parts = append(parts, evt.Reason...)
		parts = append(parts, '"')
	}
	if len(evt.Succeeded) > 0 {
		if parts[len(parts)-1] != '{' {
			parts = append(parts, ',')
		}
		parts = append(parts, `"succeeded":[`...)
		for i, s := range evt.Succeeded {
			if i > 0 {
				parts = append(parts, ',')
			}
			parts = append(parts, '"')
			parts = append(parts, s...)
			parts = append(parts, '"')
		}
		parts = append(parts, ']')
	}
	if len(evt.Failed) > 0 {
		if parts[len(parts)-1] != '{' {
			parts = append(parts, ',')
		}
		parts = append(parts, `"failed":[`...)
		for i, s := range evt.Failed {
			if i > 0 {
				parts = append(parts, ',')
			}
			parts = append(parts, '"')
			parts = append(parts, s...)
			parts = append(parts, '"')
		}
		parts = append(parts, ']')
	}
	parts = append(parts, '}')
	return string(parts)
}

// QueryEvents returns paginated events, optionally filtered by type.
func (s *Store) QueryEvents(typ string, limit, offset int) (*EventQueryResult, error) {
	var rows *sql.Rows
	var err error

	if typ != "" {
		rows, err = s.db.Query(
			`SELECT timestamp, type, file_path, filename, file_size, remote_addr, server_name, server_addr, status, detail
			 FROM event_log WHERE type = ? ORDER BY id DESC LIMIT ? OFFSET ?`,
			typ, limit, offset,
		)
	} else {
		rows, err = s.db.Query(
			`SELECT timestamp, type, file_path, filename, file_size, remote_addr, server_name, server_addr, status, detail
			 FROM event_log ORDER BY id DESC LIMIT ? OFFSET ?`,
			limit, offset,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []eventbus.Event
	for rows.Next() {
		var evt eventbus.Event
		var ts string
		var detail string
		if err := rows.Scan(&ts, &evt.Type, &evt.File, &evt.Filename, &evt.Size,
			&evt.RemoteAddr, &evt.Server, &evt.ServerAddr, &evt.Status, &detail); err != nil {
			return nil, err
		}
		evt.Timestamp, _ = time.Parse("2006-01-02T15:04:05Z", ts)
		// Re-hydrate Succeeded/Failed/Reason from detail JSON if present
		// For simplicity, we skip full deserialization of detail in queries;
		// the frontend can parse it if needed.
		events = append(events, evt)
	}

	total := 0
	countSQL := `SELECT COUNT(*) FROM event_log`
	if typ != "" {
		countSQL += ` WHERE type = ?`
	}
	if typ != "" {
		s.db.QueryRow(countSQL, typ).Scan(&total)
	} else {
		s.db.QueryRow(countSQL).Scan(&total)
	}

	return &EventQueryResult{Events: events, Total: total}, rows.Err()
}

// GetStats returns aggregate statistics for the current day (UTC).
func (s *Store) GetStats() (*Stats, error) {
	st := &Stats{}
	today := time.Now().UTC().Format("2006-01-02") + "%"

	s.db.QueryRow(`SELECT COUNT(*) FROM event_log WHERE type = 'file_received' AND timestamp LIKE ?`, today).Scan(&st.TodayReceived)
	s.db.QueryRow(`SELECT COUNT(*) FROM event_log WHERE type = 'file_sent' AND timestamp LIKE ?`, today).Scan(&st.TodaySent)
	s.db.QueryRow(`SELECT COUNT(*) FROM event_log`).Scan(&st.TotalEvents)

	return st, nil
}

// ConfigRow is used to export full config from SQLite to YAML.
type ConfigRow struct {
	Key       string
	Value     string
	UpdatedAt string
}

// IsInitialized returns true if the config table already has rows (i.e.
// a previous sync or web changes have populated the store).
func (s *Store) IsInitialized() bool {
	var count int
	s.db.QueryRow(`SELECT COUNT(*) FROM config`).Scan(&count)
	return count > 0
}

// SyncConfigFull writes the entire parsed YAML config into config + servers tables.
// Only inserts — does NOT overwrite existing keys, so web UI changes survive restarts.
// cfgMap: flattened config key-value pairs.
// servers: server entries to upsert.
func (s *Store) SyncConfigFull(cfgMap map[string]string, servers []ServerRow) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for k, v := range cfgMap {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO config (key, value, updated_at) VALUES (?, ?, datetime('now'))`, k, v); err != nil {
			return err
		}
	}
	for _, sr := range servers {
		enabled := 0
		if sr.Enabled {
			enabled = 1
		}
		if _, err := tx.Exec(`INSERT OR IGNORE INTO servers (name, address, port, enabled, priority) VALUES (?, ?, ?, ?, ?)`,
			sr.Name, sr.Address, sr.Port, enabled, sr.Priority); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Close closes the database connection.
func (s *Store) Close() error {
	return s.db.Close()
}

