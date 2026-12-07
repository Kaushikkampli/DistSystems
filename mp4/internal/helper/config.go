package helper

import (
	"fmt"
	"os"
	"strings"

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
