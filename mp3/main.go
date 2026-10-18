package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"sort"

	"gopkg.in/yaml.v3"
)

var DHT [][]byte

type Node struct {
	HostName string
	LogFile  string
}

func hashKey(key string) []byte {
	hasher := sha256.New()
	hasher.Write([]byte(key))
	return hasher.Sum(nil)
}

func main() {

	data, err := os.ReadFile("base_config.yaml")
	if err != nil {
		fmt.Println("Error reading file:", err)
		return
	}

	var nodes []Node

	err = yaml.Unmarshal(data, &nodes)
	if err != nil {
		fmt.Println("Error unmarshalling YAML:", err)
		return
	}

	for _, node := range nodes {
		sha := hashKey(node.HostName)
		DHT = append(DHT, sha)
	}

	sort.Slice(DHT, func(i, j int) bool {
		return bytes.Compare(DHT[i], DHT[j]) < 0
	})

	PUT("fa26-cs425-8810.cs.illinois.edu", "1")
}

func PUT(key string, val string) {
	hashedKey := hashKey(key)
	idx := searchInsertPosition(hashedKey)
	fmt.Printf("storing in node at idx %d = %v", idx, DHT[idx])
	fmt.Printf("HashedKey %x, HashedPosition %x", hashedKey, DHT[idx])
}

func searchInsertPosition(key []byte) int {
	l := 0
	h := len(DHT) - 1

	for l <= h {
		mid := (l + h) / 2
		res := bytes.Compare(key, DHT[mid])
		if res == 0 {
			return mid
		} else if res < 0 {
			h = mid - 1
		} else {
			l = mid + 1
		}
	}

	if l == len(DHT) {
		return 0
	}

	return l
}
