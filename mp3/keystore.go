package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

var logMutex sync.Mutex

func fetchDHTNodesWithKey(key string) []DHTNode {
	var dhts []DHTNode
	for _, dhtNode := range DHTNodes {

		_, err := sendGetKeyRequest(&dhtNode, key)
		if err != nil {
			fmt.Println("Error from GET Node", dhtNode.node.IP+":"+dhtNode.node.Port, ":", err)
			continue
		}
		dhts = append(dhts, dhtNode)
	}
	return dhts
}

func StoreKey(filename string, key string) ([]DHTNode, error) {
	value, err := fetchBytesFromFile(filename)
	if err != nil {
		fmt.Println("Error reading value file:", err)
		return nil, err
	}

	ind := getDHTIndexForKey(key)
	if ind == -1 {
		fmt.Println("No DHT nodes available to store the key.")
		return nil, fmt.Errorf("no DHT nodes available")
	}

	primary := DHTNodes[ind]

	v := Version{
		Timestamp: time.Now(),
		ProcessId: primary.node.IP + ":" + primary.node.StorePort,
	}

	type putResult struct {
		dhtNode DHTNode
		err     error
	}

	var putResults = make(chan putResult, len(DHTNodes))

	for i := 0; i < Replicas; i++ {
		dhtNode := DHTNodes[(ind+i)%len(DHTNodes)]

		go func() {
			fmt.Printf("Sending PUT to %s\n", dhtNode.node.IP)

			err := sendPutRequest(dhtNode, StoreEntry{
				Key:     key,
				Value:   value,
				Version: v,
			})
			putResults <- putResult{dhtNode: dhtNode, err: err}
		}()

		fmt.Printf("PUT sent to %s\n", dhtNode.node.IP)
	}

	acks := 0
	received := 0
	ackNodes := make([]DHTNode, 0, Replicas)

	for {
		select {
		case res := <-putResults:
			received++
			if res.err == nil {
				acks++
				ackNodes = append(ackNodes, res.dhtNode)
			}
		case <-time.After(10 * time.Second):
			fmt.Println("Timeout waiting for PUT acknowledgments.")
			return nil, fmt.Errorf("timeout waiting for PUT acknowledgments")
		}
		if acks >= WriteQuorum || received == Replicas {
			break
		}

	}
	return ackNodes, nil
}

func logUpdate(record StoreEntry) error {
	logMutex.Lock()
	defer logMutex.Unlock()

	file, err := os.OpenFile("data/store.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Println("Error opening log file:", err)
		return err
	}
	defer file.Close()

	jsonData, err := json.Marshal(record)
	if err != nil {
		fmt.Println("Error marshalling record to JSON:", err)
		return err
	}

	jsonData = append(jsonData, '\n')

	if _, err := file.Write(jsonData); err != nil {
		fmt.Println("Error writing to log file:", err)
		return err
	}

	if err := file.Sync(); err != nil {
		fmt.Println("Error writing to log file:", err)
		return err
	}

	return nil
}

func addOrUpdateKey(entry StoreEntry) error {
	err := logUpdate(entry)
	setKeyStoreValue(entry.Key, entry)
	if err != nil {
		fmt.Println("Error logging update:", err)
		return err
	}

	return nil
}
