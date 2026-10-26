package main

import (
	"bytes"
	"crypto/sha256"
	"sort"
)

func hashKey(key string) []byte {
	hasher := sha256.New()
	hasher.Write([]byte(key))
	return hasher.Sum(nil)
}

func rebuildDHTRing() {
	members := syncRetriveMembers()
	DHTNodes = nil

	for _, member := range members {
		sha := hashKey(member.IP + ":" + member.Port)
		DHTNodes = append(DHTNodes, DHTNode{
			node: member.Node,
			SHA:  sha,
		})
	}

	sort.Slice(DHTNodes, func(i, j int) bool {
		return bytes.Compare(DHTNodes[i].SHA, DHTNodes[j].SHA) < 0
	})
}

func getNodeForKey(key string) DHTNode {
	hashedKey := hashKey(key)
	idx := searchInsertPosition(hashedKey)
	return DHTNodes[idx]
}

func getDHTIndexForKey(key string) int {
	hashedKey := hashKey(key)
	return searchInsertPosition(hashedKey)
}
