package helper

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
)

func GenerateSHA256Hash(input string) string {
	hash := sha256.Sum256([]byte(input))
	return hex.EncodeToString(hash[:])
}

// PartitionIndex deterministically maps key to a partition in [0, numPartitions) using SHA-256.
func PartitionIndex(key string, numPartitions int) int {
	if numPartitions <= 1 {
		return 0
	}
	sum := sha256.Sum256([]byte(key))
	val := binary.BigEndian.Uint64(sum[:8])
	return int(val % uint64(numPartitions))
}
