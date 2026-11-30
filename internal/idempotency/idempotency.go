package idempotency

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
)

var (
	ErrKeyTooLong = errors.New("idempotency key exceeds maximum length of 256 characters")
	ErrKeyEmpty   = errors.New("idempotency key cannot be blank whitespace")
)

const MaxKeyLength = 256

// SanitizeKey validates and trims user-supplied idempotency keys.
func SanitizeKey(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", ErrKeyEmpty
	}
	if len(trimmed) > MaxKeyLength {
		return "", ErrKeyTooLong
	}
	return trimmed, nil
}

// GenerateKeyFromPayload generates a deterministic SHA-256 idempotency key from a payload.
func GenerateKeyFromPayload(queue string, payload []byte) string {
	hasher := sha256.New()
	hasher.Write([]byte(queue))
	hasher.Write([]byte(":"))
	hasher.Write(payload)
	return hex.EncodeToString(hasher.Sum(nil))
}
