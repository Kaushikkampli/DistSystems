package main

import (
	"bytes"
	"fmt"
)

func PUT(key string, val []byte) {
	hashedKey := hashKey(key)
	idx := searchInsertPosition(hashedKey)
	fmt.Printf("storing in node at idx %d = %v", idx, DHTNodes[idx])
	fmt.Printf("HashedKey %x, HashedPosition %x", hashedKey, DHTNodes[idx].SHA)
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
