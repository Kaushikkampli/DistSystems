package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
)

func startServer(port string) {
	http.HandleFunc("/put", handlePut)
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

func sendPutRequest(node DHTNode, entry StoreEntry) error {
	jsonData, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	url := fmt.Sprintf("http://%s:%s/put", node.node.IP, node.node.StorePort)

	_, err = http.Post(url, "application/json", bytes.NewBuffer(jsonData))
	return err
}
