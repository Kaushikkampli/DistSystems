package helper

import "os"

// GetConfigPath returns the config file path from CONFIG_FILE, defaulting to local_config.yaml.
func GetConfigPath() string {
	if path := os.Getenv("CONFIG_FILE"); path != "" {
		return path
	}
	return "local_config.yaml"
}
