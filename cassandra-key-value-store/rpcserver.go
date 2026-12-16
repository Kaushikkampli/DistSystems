package main

import (
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"strings"
)

var errnotFound = errors.New("key not found")

func startRPCServer(port string) {
	if err := rpc.RegisterName("Storage", &StorageRPC{}); err != nil {
		fmt.Printf("Error registering storage RPC: %v\n", err)
		return
	}

	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		fmt.Printf("Error starting storage RPC server on port %s: %v\n", port, err)
		return
	}
	defer listener.Close()

	fmt.Printf("Storage RPC server listening on port %s\n", port)
	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Printf("Error accepting storage RPC connection: %v\n", err)
			continue
		}
		go rpc.ServeConn(conn)
	}
}

func (s *StorageRPC) Put(entry StoreEntry, response *bool) error {
	if entry.Key == "" {
		return errors.New("key must not be empty")
	}
	if err := storeIfNewer(entry); err != nil {
		return err
	}
	*response = true
	return nil
}

func (s *StorageRPC) Get(request GetKeyRequest, response *StoreEntry) error {
	if request.Key == "" {
		return errors.New("key must not be empty")
	}

	entry, exists := getKeyStoreValue(request.Key)
	if !exists {
		return errnotFound
	}
	*response = entry
	return nil
}

func (s *StorageRPC) MultiPut(request MultiPutRequest, response *bool) error {
	filename := fmt.Sprintf("data/business_%d.txt", request.Index)

	_, err := StoreKey(filename, request.Key)
	if err != nil {
		return fmt.Errorf("multiput for key %q failed: %w", request.Key, err)
	}

	*response = true
	return nil
}

func storageAddress(address string) string {
	address = strings.TrimPrefix(address, "http://")
	address = strings.TrimPrefix(address, "https://")
	return strings.TrimSuffix(address, "/")
}

func sendPutRequest(node DHTNode, entry StoreEntry) error {
	client, err := rpc.Dial("tcp", node.node.IP+":"+node.node.StorePort)
	if err != nil {
		return err
	}
	defer client.Close()

	var stored bool
	if err := client.Call("Storage.Put", entry, &stored); err != nil {
		return err
	}
	if !stored {
		return errors.New("storage RPC returned unsuccessful PUT")
	}
	return nil
}

func sendGetKeyRequest(address string, key string) (StoreEntry, error) {
	client, err := rpc.Dial("tcp", storageAddress(address))
	if err != nil {
		return StoreEntry{}, err
	}
	defer client.Close()

	var result StoreEntry
	err = client.Call("Storage.Get", GetKeyRequest{
		Key: key,
	}, &result)
	if err != nil {
		return StoreEntry{}, err
	}
	return result, nil
}
