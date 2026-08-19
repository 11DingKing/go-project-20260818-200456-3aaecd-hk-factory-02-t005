package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefault_PortIs59937(t *testing.T) {
	cfg := Default()
	assert.Equal(t, ":59937", cfg.HTTP.Addr)
}

func TestLoad_FromYAMLFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	content := "http:\n  addr: ':6001'\nstorage:\n  data_dir: ./testdata-d\n"
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	cfg, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, ":6001", cfg.HTTP.Addr)
	assert.Equal(t, "./testdata-d", cfg.Storage.DataDir)
}

func TestLoad_EnvOverridesConfig(t *testing.T) {
	t.Setenv("EQMS_PORT", "7000")
	t.Setenv("EQMS_DATA_DIR", "/tmp/eqms-env")
	t.Setenv("EQMS_REPLAY_WINDOW", "500")
	cfg, err := Load("")
	require.NoError(t, err)
	assert.Equal(t, ":7000", cfg.HTTP.Addr)
	assert.Equal(t, "/tmp/eqms-env", cfg.Storage.DataDir)
	assert.Equal(t, 500, cfg.Stream.ReplayWindow)
}

func TestLoad_MissingFileUsesDefaults(t *testing.T) {
	cfg, err := Load("/nonexistent/path/config.yaml")
	require.NoError(t, err)
	assert.Equal(t, ":59937", cfg.HTTP.Addr)
}

func TestValidate_RejectsBadConfig(t *testing.T) {
	cfg := Default()
	cfg.HTTP.Addr = ""
	assert.Error(t, cfg.Validate())
	cfg2 := Default()
	cfg2.Scheduler.MaxRetries = 0
	assert.Error(t, cfg2.Validate())
	cfg3 := Default()
	cfg3.Stream.ReplayWindow = 1
	assert.Error(t, cfg3.Validate())
}

func TestDBPath_JoinsDataDirAndFile(t *testing.T) {
	cfg := Default()
	cfg.Storage.DataDir = "/var/eqms"
	cfg.Storage.DBFile = "data.db"
	assert.Equal(t, filepath.Join("/var/eqms", "data.db"), cfg.DBPath())
}

func TestEnsureDataDir_CreatesDirectory(t *testing.T) {
	cfg := Default()
	cfg.Storage.DataDir = filepath.Join(t.TempDir(), "nested", "data")
	require.NoError(t, cfg.EnsureDataDir())
	info, err := os.Stat(cfg.Storage.DataDir)
	require.NoError(t, err)
	assert.True(t, info.IsDir())
}
