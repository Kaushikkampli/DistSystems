package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
)

var keyStoreMutex sync.Mutex

func ensureStorage() error {
	if err := os.MkdirAll("data", 0755); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}

	file, err := os.OpenFile("data/store.log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("create store log: %w", err)
	}
	return file.Close()
}

func getKeyStoreValue(key string) (StoreEntry, bool) {
	keyStoreMutex.Lock()
	defer keyStoreMutex.Unlock()

	entry, exists := KeyStore[key]
	return entry, exists
}

func storeIfNewer(entry StoreEntry) error {
	keyStoreMutex.Lock()
	defer keyStoreMutex.Unlock()

	current, exists := KeyStore[entry.Key]
	if exists && !isNewerVersion(entry, current) {
		return nil
	}

	if err := logUpdate(entry); err != nil {
		return err
	}
	KeyStore[entry.Key] = entry
	log.Printf("[STORE] key=%s version=%s", entry.Key, entry.Version.Timestamp)
	return nil
}

func clearKeyStore() error {
	keyStoreMutex.Lock()
	defer keyStoreMutex.Unlock()

	KeyStore = make(map[string]StoreEntry)
	return os.Truncate("data/store.log", 0)
}

func loadKeyStoreFromLog() error {
	file, err := os.Open("data/store.log")
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()

	loaded := make(map[string]StoreEntry)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		var entry StoreEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			return fmt.Errorf("decode store log entry: %w", err)
		}

		current, exists := loaded[entry.Key]
		if !exists || isNewerVersion(entry, current) {
			loaded[entry.Key] = entry
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read store log: %w", err)
	}

	keyStoreMutex.Lock()
	KeyStore = loaded
	keyStoreMutex.Unlock()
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
