//go:build integration

package integration

import (
	"fmt"
	"os"
	"sync/atomic"
	"time"
)

var customerCounter atomic.Int64

func uniqueCustomer(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), customerCounter.Add(1))
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
