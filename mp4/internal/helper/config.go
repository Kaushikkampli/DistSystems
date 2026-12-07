package helper

import (
	"fmt"
	"os"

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
