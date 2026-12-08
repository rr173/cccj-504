package batchlog

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
)

func urlPathEscape(s string) string {
	return url.PathEscape(s)
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
