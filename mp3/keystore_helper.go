package main

import (
	"bytes"
	"os"
	"sync"
)

var keyStoreMutex sync.Mutex

func getKeyStoreValue(key string) (StoreEntry, bool) {
	keyStoreMutex.Lock()
	defer keyStoreMutex.Unlock()

	entry, exists := KeyStore[key]
	return entry, exists
}

func setKeyStoreValue(key string, value StoreEntry) {
	keyStoreMutex.Lock()
	defer keyStoreMutex.Unlock()

	KeyStore[key] = value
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
	return nil
}

func clearKeyStore() error {
	keyStoreMutex.Lock()
	defer keyStoreMutex.Unlock()

	KeyStore = make(map[string]StoreEntry)
	return os.Truncate("data/store.log", 0)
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
