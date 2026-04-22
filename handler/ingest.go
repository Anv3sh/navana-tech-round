package handler

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/Anv3sh/navana-tech-round/model"
	"github.com/Anv3sh/navana-tech-round/ratelimit"
	"github.com/Anv3sh/navana-tech-round/store"
	// "github.com/Pocket-Fm/go-common/logger"
)

type ingestResponse struct {
	Status string             `json:"status"`
	Event  *model.EventRecord `json:"event,omitempty"`
	Error  string             `json:"error,omitempty"`
}

// IngestHandler handles POST /v1/events.
type IngestHandler struct {
	cache   *store.Cache
	csv     *store.CSVStore
	limiter *ratelimit.Limiter
}

// NewIngestHandler returns a configured IngestHandler.
func NewIngestHandler(c *store.Cache, s *store.CSVStore, l *ratelimit.Limiter) *IngestHandler {
	return &IngestHandler{cache: c, csv: s, limiter: l}
}

func (h *IngestHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.limiter.Allow() {
		
		writeJSON(w, http.StatusTooManyRequests, ingestResponse{
			Status: "rate_limited",
			Error:  "too many requests, try again later",
		})
		return
	}

	var req model.IngestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, ingestResponse{
			Status: "invalid_request",
			Error:  "request body must be valid JSON",
		})
		return
	}
	
	if msg := req.Validate(); msg != "" {
		// logger.printf("ingest validation failed: %s", msg, "source", req.Source, "event_id", req.EventID)
		writeJSON(w, http.StatusBadRequest, ingestResponse{
			Status: "invalid_request",
			Error:  msg,
		})
		return
	}


	if _, err := time.Parse(time.RFC3339, req.OccurredAt); err != nil {
		// logger.printf("ingest occurred_at invalid: %s", req.OccurredAt, "source", req.Source, "event_id", req.EventID)
		writeJSON(w, http.StatusUnprocessableEntity, ingestResponse{
			Status: "invalid_occurred_at",
			Error:  "occurred_at must be RFC3339 (e.g. 2026-01-15T12:34:56Z)",
		})
		return
	}

	payloadHash, err := model.HashPayload(req.Payload)
	if err != nil {
		// logger.printf("ingest payload hash failed: %v", err, "source", req.Source, "event_id", req.EventID)
		writeJSON(w, http.StatusBadRequest, ingestResponse{
			Status: "invalid_request",
			Error:  "payload must be valid JSON",
		})
		return
	}

	key := model.CacheKey(req.Source, req.EventID)

	// Acquire per-key lock to serialise concurrent requests for the same event.
	h.cache.LockKey(key)
	defer h.cache.UnlockKey(key)

	result, existing := h.cache.Check(key, payloadHash)

	switch result {
	case store.ResultDuplicate:
		writeJSON(w, http.StatusOK, ingestResponse{
			Status: "duplicate",
			Event:  existing,
		})
		return

	case store.ResultConflict:
		writeJSON(w, http.StatusConflict, ingestResponse{
			Status: "conflict",
			Error: "event already exists with a different payload; " +
				"stored_hash=" + existing.PayloadHash + " incoming_hash=" + payloadHash,
		})
		return
	}

	// Not found — persist and cache.
	rec := &model.EventRecord{
		Source:      req.Source,
		EventID:     req.EventID,
		EventType:   req.EventType,
		OccurredAt:  req.OccurredAt,
		Payload:     req.Payload,
		PayloadHash: payloadHash,
		ReceivedAt:  time.Now().UTC().Format(time.RFC3339),
		Status:      "ok",
	}

	if err := h.csv.Append(rec); err != nil {
		writeJSON(w, http.StatusInternalServerError, ingestResponse{
			Status: "storage_error",
			Error:  "failed to persist event: " + err.Error(),
		})
		return
	}

	h.cache.Insert(key, rec)

	writeJSON(w, http.StatusCreated, ingestResponse{
		Status: "created",
		Event:  rec,
	})
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
