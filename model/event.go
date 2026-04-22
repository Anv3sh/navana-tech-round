package model

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
)

// EventRecord is the canonical representation of a stored webhook event.
type EventRecord struct {
	Source      string          `json:"source"`
	EventID     string          `json:"event_id"`
	EventType   string          `json:"event_type"`
	OccurredAt  string          `json:"occurred_at"`
	Payload     json.RawMessage `json:"payload"`
	PayloadHash string          `json:"payload_hash"`
	ReceivedAt  string          `json:"received_at"`
	Status      string          `json:"status"`
}

// CacheKey returns the composite lookup key for (source, event_id).
func CacheKey(source, eventID string) string {
	return source + ":" + eventID
}

// HashPayload computes a stable SHA-256 hex digest of a JSON payload.
// It re-marshals via a generic interface{} to canonicalise key order.
func HashPayload(raw json.RawMessage) (string, error) {
	var v interface{}
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", err
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return fmt.Sprintf("%x", sum), nil
}

// IngestRequest is the JSON body expected on POST /v1/events.
type IngestRequest struct {
	Source     string          `json:"source"`
	EventID    string          `json:"event_id"`
	EventType  string          `json:"event_type"`
	OccurredAt string          `json:"occurred_at"`
	Payload    json.RawMessage `json:"payload"`
}

// Validate returns an error string for the first missing required field.
func (r *IngestRequest) Validate() string {
	switch {
	case r.Source == "":
		return "missing required field: source"
	case r.EventID == "":
		return "missing required field: event_id"
	case r.EventType == "":
		return "missing required field: event_type"
	case r.OccurredAt == "":
		return "missing required field: occurred_at"
	case len(r.Payload) == 0:
		return "missing required field: payload"
	}
	return ""
}
