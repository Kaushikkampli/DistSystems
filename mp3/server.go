package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
)

func startServer(port string) {
	http.HandleFunc("/put", handlePut)
	http.HandleFunc("/getkey", handleGetKeyRequest)
	http.ListenAndServe(":"+port, nil)
}

func handlePut(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		var req StoreEntry
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		addOrUpdateKey(req)
	}

	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
}

func handleGetKeyRequest(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		key := r.URL.Query().Get("key")
		if key == "" {
			http.Error(w, "missing key parameter", http.StatusBadRequest)
			return
		}

		entry, exists := getKeyStoreValue(key)
		if !exists {
			http.Error(w, "key not found", http.StatusNotFound)
			return
		}

		json.NewEncoder(w).Encode(entry)
		return
	}

	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
}

func buildURL(dhtNode DHTNode, endpoint string) string {
	return fmt.Sprintf("http://%s:%s/%s", dhtNode.node.IP, dhtNode.node.StorePort, endpoint)
}

func sendPutRequest(node DHTNode, entry StoreEntry) error {
	jsonData, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	url := buildURL(node, "put")
	_, err = http.Post(url, "application/json", bytes.NewBuffer(jsonData))
	return err
}

func sendGetKeyRequest(dhtNode *DHTNode, key string) (StoreEntry, error) {
	// Implementation for sending GET request
	url := buildURL(*dhtNode, "getkey?key="+key)
	resp, err := http.Get(url)
	if err != nil {
		return StoreEntry{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return StoreEntry{}, fmt.Errorf("GET request failed with status: %s", resp.Status)
	}

	var result StoreEntry
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return StoreEntry{}, err
	}

	return result, nil
}
