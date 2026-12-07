package helper

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// GetConfigPath returns the config file path from CONFIG_FILE, defaulting to local_config.yaml.
func GetConfigPath() string {
	if path := os.Getenv("CONFIG_FILE"); path != "" {
		return path
	}
	return "local_config.yaml"
}

// GetDKVSAddr returns the DKVS RPC address from DKVS_ADDR or the active YAML config.
func GetDKVSAddr() (string, error) {
	if addr := os.Getenv("DKVS_ADDR"); addr != "" {
		return addr, nil
	}

	data, err := os.ReadFile(GetConfigPath())
	if err != nil {
		return "", err
	}
	var cfg struct {
		DKVSHost string `yaml:"dkvs_host"`
		DKVSPort int    `yaml:"dkvs_port"`
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return "", err
	}
	if cfg.DKVSPort <= 0 {
		return "", nil
	}
	host := cfg.DKVSHost
	if host == "" {
		host = "localhost"
	}
	return fmt.Sprintf("%s:%d", host, cfg.DKVSPort), nil
}

// GetLeaderAddr returns the Leader gRPC host:port from the active YAML config.
func GetLeaderAddr() (string, error) {
	data, err := os.ReadFile(GetConfigPath())
	if err != nil {
		return "", err
	}
	var cfg struct {
		LeaderHost string `yaml:"leader_host"`
		LeaderPort int    `yaml:"leader_port"`
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return "", err
	}
	if cfg.LeaderHost == "" {
		cfg.LeaderHost = "localhost"
	}
	return fmt.Sprintf("%s:%d", cfg.LeaderHost, cfg.LeaderPort), nil
}

// ResolveWorkerHost resolves a full or partial VM identifier against configured nodes.
func ResolveWorkerHost(vmID string) (string, int, error) {
	data, err := os.ReadFile(GetConfigPath())
	if err != nil {
		return "", 0, err
	}
	var cfg struct {
		WorkerPort int `yaml:"worker_port"`
		Nodes      []struct {
			HostName string `yaml:"hostname"`
		} `yaml:"nodes"`
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return "", 0, err
	}
	for _, n := range cfg.Nodes {
		if n.HostName == vmID {
			return n.HostName, cfg.WorkerPort, nil
		}
	}
	for _, n := range cfg.Nodes {
		if strings.Contains(n.HostName, vmID) {
			return n.HostName, cfg.WorkerPort, nil
		}
	}
	return vmID, cfg.WorkerPort, nil
}

// GetDKVSBatchConfig returns optional DKVS batch size and flush interval from env or YAML config.
func GetDKVSBatchConfig() (int, time.Duration) {
	var batchSize int
	var flushInterval time.Duration

	if data, err := os.ReadFile(GetConfigPath()); err == nil {
		var cfg struct {
			DKVSBatchSize int `yaml:"dkvs_batch_size"`
			DKVSFlushMs   int `yaml:"dkvs_flush_ms"`
		}
		if yaml.Unmarshal(data, &cfg) == nil {
			if cfg.DKVSBatchSize > 0 {
				batchSize = cfg.DKVSBatchSize
			}
			if cfg.DKVSFlushMs > 0 {
				flushInterval = time.Duration(cfg.DKVSFlushMs) * time.Millisecond
			}
		}
	}

	if v := os.Getenv("DKVS_BATCH_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			batchSize = n
		}
	}
	if v := os.Getenv("DKVS_FLUSH_MS"); v != "" {
		if ms, err := strconv.Atoi(v); err == nil && ms > 0 {
			flushInterval = time.Duration(ms) * time.Millisecond
		}
	}

	return batchSize, flushInterval
}
