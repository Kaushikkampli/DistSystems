package main

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

type Node struct {
	HostName string
	Port     int
}

type LeaderConfig struct {
	Nodes []Node
}

func main() {
	fmt.Println("I am the leader!")

	file, err := os.Open("base_config.yaml")
	if err != nil {
		panic(err)
	}
	defer file.Close()

	// Read the file and parse the YAML
	var config LeaderConfig
	decoder := yaml.NewDecoder(file)
	if err := decoder.Decode(&config); err != nil {
		panic(err)
	}

	fmt.Printf("Parsed config: %+v\n", config)
}
