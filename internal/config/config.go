package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config holds all runtime configuration for the equipment maintenance service.
type Config struct {
	HTTP      HTTPConfig      `yaml:"http"`
	Storage   StorageConfig   `yaml:"storage"`
	Scheduler SchedulerConfig `yaml:"scheduler"`
	Stream    StreamConfig    `yaml:"stream"`
	Worker    WorkerConfig    `yaml:"worker"`
}

type HTTPConfig struct {
	Addr            string `yaml:"addr"`
	ReadTimeout     int    `yaml:"read_timeout_seconds"`
	WriteTimeout    int    `yaml:"write_timeout_seconds"`
	ShutdownTimeout int    `yaml:"shutdown_timeout_seconds"`
}

type StorageConfig struct {
	DataDir string `yaml:"data_dir"`
	DBFile  string `yaml:"db_file"`
}

type SchedulerConfig struct {
	DispatchInterval int `yaml:"dispatch_interval_seconds"`
	OverdueInterval  int `yaml:"overdue_interval_seconds"`
	CapacityInterval int `yaml:"capacity_interval_seconds"`
	MaxRetries       int `yaml:"max_retries"`
	BackoffSeconds   int `yaml:"backoff_seconds"`
}

type StreamConfig struct {
	ReplayWindow     int `yaml:"replay_window"`
	SubscriberBuffer int `yaml:"subscriber_buffer"`
	PollInterval     int `yaml:"poll_interval_millis"`
}

type WorkerConfig struct {
	Enabled bool `yaml:"enabled"`
}

// Default returns a config with production-safe defaults. The HTTP entrypoint
// listens on the fixed port 59937 unless overridden.
func Default() Config {
	return Config{
		HTTP: HTTPConfig{
			Addr:            ":59937",
			ReadTimeout:     15,
			WriteTimeout:    60,
			ShutdownTimeout: 15,
		},
		Storage: StorageConfig{
			DataDir: "./data",
			DBFile:  "eqms.db",
		},
		Scheduler: SchedulerConfig{
			DispatchInterval: 2,
			OverdueInterval:  5,
			CapacityInterval: 10,
			MaxRetries:       5,
			BackoffSeconds:   2,
		},
		Stream: StreamConfig{
			ReplayWindow:     10000,
			SubscriberBuffer: 64,
			PollInterval:     100,
		},
		Worker: WorkerConfig{Enabled: true},
	}
}

// Load reads an optional YAML config file then applies environment variable
// overrides. Missing files are not an error: defaults are used instead.
func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		if data, err := os.ReadFile(path); err == nil {
			if err := yaml.Unmarshal(data, &cfg); err != nil {
				return cfg, fmt.Errorf("parse config %s: %w", path, err)
			}
		} else if !os.IsNotExist(err) {
			return cfg, fmt.Errorf("read config %s: %w", path, err)
		}
	}
	applyEnv(&cfg)
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// applyEnv overrides config from environment variables so deployments can change
// port, data directory and timeouts without editing files.
func applyEnv(cfg *Config) {
	if v := os.Getenv("EQMS_HTTP_ADDR"); v != "" {
		cfg.HTTP.Addr = v
	}
	if v := os.Getenv("EQMS_PORT"); v != "" {
		cfg.HTTP.Addr = ":" + strings.TrimPrefix(v, ":")
	}
	if v := os.Getenv("EQMS_DATA_DIR"); v != "" {
		cfg.Storage.DataDir = v
	}
	if v := os.Getenv("EQMS_DB_FILE"); v != "" {
		cfg.Storage.DBFile = v
	}
	if v := os.Getenv("EQMS_READ_TIMEOUT"); v != "" {
		setInt(v, &cfg.HTTP.ReadTimeout)
	}
	if v := os.Getenv("EQMS_WRITE_TIMEOUT"); v != "" {
		setInt(v, &cfg.HTTP.WriteTimeout)
	}
	if v := os.Getenv("EQMS_SHUTDOWN_TIMEOUT"); v != "" {
		setInt(v, &cfg.HTTP.ShutdownTimeout)
	}
	if v := os.Getenv("EQMS_REPLAY_WINDOW"); v != "" {
		setInt(v, &cfg.Stream.ReplayWindow)
	}
	if v := os.Getenv("EQMS_MAX_RETRIES"); v != "" {
		setInt(v, &cfg.Scheduler.MaxRetries)
	}
	if v := os.Getenv("EQMS_WORKER_ENABLED"); v != "" {
		cfg.Worker.Enabled = strings.EqualFold(v, "true") || v == "1"
	}
}

func setInt(v string, dst *int) {
	if n, err := strconv.Atoi(v); err == nil && n > 0 {
		*dst = n
	}
}

// Validate checks invariants after loading.
func (c Config) Validate() error {
	if c.HTTP.Addr == "" {
		return fmt.Errorf("http.addr is required")
	}
	if c.Storage.DataDir == "" {
		return fmt.Errorf("storage.data_dir is required")
	}
	if c.Storage.DBFile == "" {
		return fmt.Errorf("storage.db_file is required")
	}
	if c.Scheduler.MaxRetries < 1 {
		return fmt.Errorf("scheduler.max_retries must be at least 1")
	}
	if c.Stream.ReplayWindow < 100 {
		return fmt.Errorf("stream.replay_window must be at least 100")
	}
	if c.Stream.SubscriberBuffer < 1 {
		return fmt.Errorf("stream.subscriber_buffer must be at least 1")
	}
	return nil
}

// DBPath returns the full SQLite database file path.
func (c Config) DBPath() string {
	return filepath.Join(c.Storage.DataDir, c.Storage.DBFile)
}

// EnsureDataDir creates the data directory if it does not exist.
func (c Config) EnsureDataDir() error {
	return os.MkdirAll(c.Storage.DataDir, 0o755)
}
