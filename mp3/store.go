package main

import (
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
	if err != nil {
		fmt.Println("Error logging update:", err)
		return err
	}

	return nil
}
