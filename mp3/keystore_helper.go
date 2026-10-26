package main

import "sync"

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
