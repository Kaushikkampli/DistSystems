package helper

import (
	"crypto/sha256"
	"encoding/hex"
)

func GenerateSHA256Hash(input string) string {
	hash := sha256.Sum256([]byte(input))
	return hex.EncodeToString(hash[:])
}
