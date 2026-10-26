package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

var logMutex sync.Mutex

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

func searchInsertPosition(key []byte) int {
	l := 0
	h := len(DHTNodes) - 1

	for l <= h {
		mid := (l + h) / 2
		res := bytes.Compare(key, DHTNodes[mid].SHA)
		if res == 0 {
			return mid
		} else if res < 0 {
			h = mid - 1
		} else {
			l = mid + 1
		}
	}

	if l == len(DHTNodes) {
		return 0
	}

	return l
}
