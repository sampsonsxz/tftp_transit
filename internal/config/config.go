// tftpclient_go/internal/config/config.go
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	LocalPort          uint16        `yaml:"local_port"`
	ScanInterval       time.Duration `yaml:"scan_interval"`
	ComtradePath       string        `yaml:"comtrade_path"`
	IsBackup           bool          `yaml:"is_backup"`
	BackupPath         string        `yaml:"backup_path"`
	LogPath            string        `yaml:"log_path"`
	MaxReceiveSessions int           `yaml:"max_receive_sessions"`
	MaxSendSessions    int           `yaml:"max_send_sessions"`
	Log                LogConfig     `yaml:"log"`
	Servers            []ServerEntry `yaml:"servers"`
	SchedulePolicy     string        `yaml:"schedule_policy"`
	TFTP               TFTPConfig    `yaml:"tftp"`
}

type LogConfig struct {
	ConsoleLevel string `yaml:"console_level"`
	FileLevel    string `yaml:"file_level"`
	MaxSizeMB    int    `yaml:"max_size_mb"`
	MaxBackups   int    `yaml:"max_backups"`
}

type ServerEntry struct {
	Name     string `yaml:"name"`
	Address  string `yaml:"address"`
	Port     uint16 `yaml:"port"`
	Enabled  bool   `yaml:"enabled"`
	Priority int    `yaml:"priority"`
}

type TFTPConfig struct {
	Timeout    time.Duration `yaml:"timeout"`
	MaxRetries int           `yaml:"max_retries"`
	BlockSize  int           `yaml:"block_size"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	cfg := &Config{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	applyDefaults(cfg)
	return cfg, nil
}

func applyDefaults(cfg *Config) {
	if cfg.LocalPort == 0 {
		cfg.LocalPort = 6669
	}
	if cfg.ScanInterval == 0 {
		cfg.ScanInterval = 5 * time.Second
	}
	if cfg.MaxReceiveSessions == 0 {
		cfg.MaxReceiveSessions = 10
	}
	if cfg.MaxSendSessions == 0 {
		cfg.MaxSendSessions = 5
	}
	if cfg.Log.MaxSizeMB == 0 {
		cfg.Log.MaxSizeMB = 5
	}
	if cfg.Log.MaxBackups == 0 {
		cfg.Log.MaxBackups = 3
	}
	if cfg.TFTP.Timeout == 0 {
		cfg.TFTP.Timeout = 2 * time.Second
	}
	if cfg.TFTP.MaxRetries == 0 {
		cfg.TFTP.MaxRetries = 5
	}
	if cfg.TFTP.BlockSize == 0 {
		cfg.TFTP.BlockSize = 512
	}
}

func ParseSchedulePolicy(s string) string {
	switch s {
	case "broadcast", "priority_first", "round_robin":
		return s
	default:
		return "broadcast"
	}
}
