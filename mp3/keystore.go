package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

var logMutex sync.Mutex

// TODO figure out mutiple calls
// > ls test
// Error from GET Node wirelessprv-10-193-218-198.near.illinois.edu:5001 : GET request failed with status: 404 Not Found
// Error from GET Node wirelessprv-10-193-218-198.near.illinois.edu:5001 : GET request failed with status: 404 Not Found
// key test SHA - '9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08':
// DHT nodes for key 'test':
// wirelessprv-10-193-218-198.near.illinois.edu:5000 - 16f8968a3d45da63d07d0a7913ecab49c80f1e552cf4c76610c020406c160e15
// wirelessprv-10-193-218-198.near.illinois.edu:5002 - 9937faa44b77a5f1441960043d79d485b93e9622351b7098521d38a241d0e16b

// >

func fetchDHTNodesWithKey(key string) []DHTNode {
	var dhts []DHTNode
	for _, dhtNode := range DHTNodes {

		_, err := sendGetKeyRequest(dhtNode.node.IP+":"+dhtNode.node.StorePort, key)
		if err != nil {
			fmt.Println("Error from GET Node", dhtNode.node.IP+":"+dhtNode.node.Port, ":", err)
			continue
		}
		dhts = append(dhts, dhtNode)
	}
	return dhts
}

func isNewerVersion(candidate StoreEntry, current StoreEntry) bool {
	if candidate.Version.Timestamp.After(current.Version.Timestamp) {
		return true
	}

	if candidate.Version.Timestamp.Equal(current.Version.Timestamp) {
		return candidate.Version.ProcessId > current.Version.ProcessId
	}

	return false
}

func getFromReplica(node DHTNode, key string) (StoreEntry, error) {
	return sendGetKeyRequest(node.node.IP+":"+node.node.StorePort, key)
}

type eventualReadResult struct {
	node  DHTNode
	entry StoreEntry
	err   error
}

func readReplicas(key string, quorum int) ([]eventualReadResult, <-chan eventualReadResult, int, error) {
	ind := getDHTIndexForKey(key)
	if ind == -1 {
		return nil, nil, 0, fmt.Errorf("no DHT nodes available")
	}

	results := make(chan eventualReadResult, Replicas)
	for i := 0; i < Replicas; i++ {
		node := DHTNodes[(ind+i)%len(DHTNodes)]
		log.Printf("[READ] key=%s querying replica=%s", key, node.node.IP)
		go func() {
			entry, err := getFromReplica(node, key)
			results <- eventualReadResult{node: node, entry: entry, err: err}
		}()
	}

	receivedResults := make([]eventualReadResult, 0, Replicas)
	successes := 0
	received := 0
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()

	for successes < quorum && received < Replicas {
		select {
		case result := <-results:
			received++
			receivedResults = append(receivedResults, result)
			if result.err != nil {
				log.Printf("[READ] key=%s replica=%s error=%v", key, result.node.node.IP, result.err)
				continue
			}
			log.Printf("[READ] key=%s response replica=%s version=%s", key, result.node.node.IP, result.entry.Version.Timestamp)
			successes++
		case <-timer.C:
			return nil, nil, 0, fmt.Errorf("timeout waiting for GET quorum")
		}
	}

	if successes < quorum {
		return nil, nil, 0, fmt.Errorf("read quorum not met: received %d successful responses", successes)
	}

	return receivedResults, results, Replicas - received, nil
}

func getEventual(key string) (StoreEntry, error) {
	receivedResults, results, remaining, err := readReplicas(key, ReadQuorum)
	if err != nil {
		return StoreEntry{}, err
	}

	newest := newestReadEntry(receivedResults)
	if getConsistencyMode() == EventualRR {
		go repairEventualReplicas(key, newest, receivedResults, results, remaining)
	}
	log.Printf("[READ] key=%s returned version=%s", key, newest.Version.Timestamp)
	return newest, nil
}

func getStrong(key string) (StoreEntry, error) {
	receivedResults, _, _, err := readReplicas(key, strongQuorum())
	if err != nil {
		return StoreEntry{}, err
	}

	newest := newestReadEntry(receivedResults)
	if newest.Key == "" {
		return StoreEntry{}, errnotFound
	}

	ind := getDHTIndexForKey(key)
	if ind == -1 {
		return StoreEntry{}, fmt.Errorf("no DHT nodes available")
	}

	replicaNodes := make([]DHTNode, Replicas)
	for i := 0; i < Replicas; i++ {
		replicaNodes[i] = DHTNodes[(ind+i)%len(DHTNodes)]
	}

	if _, err := writeReplicas(replicaNodes, newest, strongQuorum()); err != nil {
		return StoreEntry{}, fmt.Errorf("strong read write-back failed: %w", err)
	}

	return newest, nil
}

func newestReadEntry(results []eventualReadResult) StoreEntry {
	var newest StoreEntry
	for i, result := range results {
		if result.err == nil && (i == 0 || isNewerVersion(result.entry, newest)) {
			newest = result.entry
		}
	}
	return newest
}

func readHighestVersion(key string) (Version, error) {
	receivedResults, _, _, err := readReplicas(key, strongQuorum())
	if err != nil {
		return Version{}, err
	}
	return newestReadEntry(receivedResults).Version, nil
}

func strongQuorum() int {
	return Replicas/2 + 1
}

func repairEventualReplicas(
	key string,
	newest StoreEntry,
	receivedResults []eventualReadResult,
	results <-chan eventualReadResult,
	remaining int,
) {
	allResults := append([]eventualReadResult(nil), receivedResults...)
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()

	for i := 0; i < remaining; i++ {
		select {
		case result := <-results:
			allResults = append(allResults, result)
		case <-timer.C:
			i = remaining
		}
	}

	for _, result := range allResults {
		if result.err == nil && isNewerVersion(result.entry, newest) {
			newest = result.entry
		}
	}

	for _, result := range allResults {
		if result.err == nil && result.entry.Key == key && isNewerVersion(newest, result.entry) {
			log.Printf("[READ_REPAIR] key=%s dispatch replica=%s version=%s", key, result.node.node.IP, newest.Version.Timestamp)
		}
		repairReplicaIfStale(key, newest, result)
	}
}

func repairReplicaIfStale(
	key string,
	newest StoreEntry,
	result eventualReadResult,
) {
	if result.err != nil || result.entry.Key != key || !isNewerVersion(newest, result.entry) {
		return
	}

	if err := sendPutRequest(result.node, newest); err != nil {
		fmt.Printf("Read repair failed for key %s on %s: %v\n", key, result.node.node.IP, err)
	}
}

func StoreKey(filename string, key string) ([]DHTNode, error) {
	switch getConsistencyMode() {
	case Strong:
		return storeStrong(filename, key)
	case EventualNoRR, EventualRR:
		return storeEventual(filename, key)
	default:
		return nil, fmt.Errorf("unsupported consistency mode: %q", getConsistencyMode())
	}
}

func storeStrong(filename string, key string) ([]DHTNode, error) {
	value, err := fetchBytesFromFile(filename)
	if err != nil {
		return nil, err
	}

	ind := getDHTIndexForKey(key)
	if ind == -1 {
		return nil, fmt.Errorf("no DHT nodes available")
	}

	highest, err := readHighestVersion(key)
	if err != nil {
		return nil, err
	}

	primary := DHTNodes[ind]
	processID := primary.node.IP + ":" + primary.node.StorePort
	now := time.Now()
	if !now.After(highest.Timestamp) {
		now = highest.Timestamp.Add(time.Nanosecond)
	}

	replicaNodes := make([]DHTNode, Replicas)
	for i := 0; i < Replicas; i++ {
		replicaNodes[i] = DHTNodes[(ind+i)%len(DHTNodes)]
	}

	return writeReplicas(replicaNodes, StoreEntry{
		Key:   key,
		Value: value,
		Version: Version{
			Timestamp: now,
			ProcessId: processID,
		},
	}, strongQuorum())
}

func storeEventual(filename string, key string) ([]DHTNode, error) {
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

	replicaNodes := make([]DHTNode, Replicas)
	for i := 0; i < Replicas; i++ {
		replicaNodes[i] = DHTNodes[(ind+i)%len(DHTNodes)]
	}

	return writeReplicas(replicaNodes, StoreEntry{
		Key:     key,
		Value:   value,
		Version: v,
	}, WriteQuorum)
}

func writeReplicas(replicaNodes []DHTNode, entry StoreEntry, quorum int) ([]DHTNode, error) {
	type writeResult struct {
		node DHTNode
		err  error
	}

	results := make(chan writeResult, len(replicaNodes))
	for _, node := range replicaNodes {
		go func(node DHTNode) {
			fmt.Printf("Sending PUT to %s\n", node.node.IP)
			err := sendPutRequest(node, entry)
			results <- writeResult{node: node, err: err}
		}(node)
		fmt.Printf("PUT sent to %s\n", node.node.IP)
	}

	acks := 0
	received := 0
	ackNodes := make([]DHTNode, 0, len(replicaNodes))
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()

	for {
		select {
		case res := <-results:
			received++
			if res.err == nil {
				acks++
				ackNodes = append(ackNodes, res.node)
			}
		case <-timer.C:
			fmt.Println("Timeout waiting for PUT acknowledgments.")
			return nil, fmt.Errorf("timeout waiting for PUT acknowledgments")
		}
		if acks >= quorum {
			break
		}
		if received == len(replicaNodes) {
			return nil, fmt.Errorf("write quorum not met: received %d successful acknowledgments, need %d", acks, quorum)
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
