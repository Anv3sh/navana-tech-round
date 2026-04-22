package handler

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/Anv3sh/navana-tech-round/model"
	"github.com/Anv3sh/navana-tech-round/store"
)

type fetchResponse struct {
	Status string             `json:"status"`
	Event  *model.EventRecord `json:"event,omitempty"`
	Error  string             `json:"error,omitempty"`
}

// FetchHandler handles GET /v1/events/{source}/{event_id}.
type FetchHandler struct {
	cache *store.Cache
}

// NewFetchHandler returns a configured FetchHandler.
func NewFetchHandler(c *store.Cache) *FetchHandler {
	return &FetchHandler{cache: c}
}

func (h *FetchHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Path: /v1/events/{source}/{event_id}
	// Strip the prefix "/v1/events/" and split on the first "/".
	path := strings.TrimPrefix(r.URL.Path, "/v1/events/")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		writeJSON(w, http.StatusBadRequest, fetchResponse{
			Status: "invalid_request",
			Error:  "path must be /v1/events/{source}/{event_id}",
		})
		return
	}

	source, eventID := parts[0], parts[1]
	key := model.CacheKey(source, eventID)

	rec := h.cache.Get(key)
	if rec == nil {
		writeJSON(w, http.StatusNotFound, fetchResponse{
			Status: "not_found",
			Error:  fmt.Sprintf("event not found: %s / %s", source, eventID),
		})
		return
	}

	writeJSON(w, http.StatusOK, fetchResponse{
		Status: "ok",
		Event:  rec,
	})
}
