// Package notify contains the notification domain model: the wire envelope,
// its logical identity and the rules for comparing notifications arriving
// from different buses.
package notify

import (
	"encoding/json"
	"fmt"
)

// Envelope is the canonical payload carried on both buses.
//
// Seq numbers notifications per customer starting at 1. The logical identity
// of a notification is the pair (CustomerID, Seq): it is independent of which
// bus transported it and of that bus's own delivery numbering. Two buses may
// legitimately use the same broker-level sequence/delivery tag for different
// notifications, and that tag is therefore never used for merging.
type Envelope struct {
	CustomerID string `json:"customer_id"`
	Seq        int64  `json:"seq"`
	Body       string `json:"body"`
}

// Validate enforces the domain invariants on a received envelope.
func (e Envelope) Validate() error {
	if e.CustomerID == "" {
		return fmt.Errorf("envelope has empty customer_id")
	}
	if e.Seq <= 0 {
		return fmt.Errorf("envelope for customer %q has non-positive seq %d", e.CustomerID, e.Seq)
	}
	return nil
}

// Key is the logical identity. Equal keys on different buses are the same
// notification delivered twice, never two notifications to merge.
type Key struct {
	CustomerID string
	Seq        int64
}

// Identity returns the logical key of the envelope.
func (e Envelope) Identity() Key {
	return Key{CustomerID: e.CustomerID, Seq: e.Seq}
}

// String renders the key for logs and metrics.
func (k Key) String() string {
	return fmt.Sprintf("%s#%d", k.CustomerID, k.Seq)
}

// Marshal renders the envelope to the wire payload.
func (e Envelope) Marshal() ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

// Unmarshal parses a wire payload and validates it.
func Unmarshal(raw []byte) (Envelope, error) {
	e := Envelope{}
	if err := json.Unmarshal(raw, &e); err != nil {
		return Envelope{}, fmt.Errorf("unmarshal envelope: %w", err)
	}
	if err := e.Validate(); err != nil {
		return Envelope{}, err
	}
	return e, nil
}
