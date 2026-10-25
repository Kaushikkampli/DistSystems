package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"sort"

	"gopkg.in/yaml.v3"
)

func hashKey(key string) []byte {
	hasher := sha256.New()
	hasher.Write([]byte(key))
	return hasher.Sum(nil)
}

func initDHT() {
	data, err := os.ReadFile("base_config.yaml")
	if err != nil {
		fmt.Println("Error reading file:", err)
		return
	}

	os.Mkdir("data", 0755)

	var nodes []Node

	err = yaml.Unmarshal(data, &nodes)
	if err != nil {
		fmt.Println("Error unmarshalling YAML:", err)
		return
	}

	for _, node := range nodes {
		sha := hashKey(node.HostName)
		DHTNodes = append(DHTNodes, DHTNode{
			HostName: node.HostName,
			LogFile:  node.LogFile,
			SHA:      sha,
		})
	}

	sort.Slice(DHTNodes, func(i, j int) bool {
		return bytes.Compare(DHTNodes[i].SHA, DHTNodes[j].SHA) < 0
	})
}

func getNodeForKey(key string) DHTNode {
	hashedKey := hashKey(key)
	idx := searchInsertPosition(hashedKey)
	return DHTNodes[idx]
}
