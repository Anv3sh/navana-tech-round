package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"

	"github.com/Anv3sh/navana-tech-round/handler"
	"github.com/Anv3sh/navana-tech-round/ratelimit"
	"github.com/Anv3sh/navana-tech-round/store"
)

const (
	defaultPort    = "8080"
	defaultDataDir = "data"
	csvFileName    = "events.csv"

	// Token-bucket config: 100 req/s sustained, burst of 200.
	rateLimitPerSec = 100
	burstSize       = 200
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = defaultPort
	}

	dataDir := os.Getenv("DATA_DIR")
	if dataDir == "" {
		dataDir = defaultDataDir
	}
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		log.Fatalf("cannot create data directory %s: %v", dataDir, err)
	}

	csvPath := filepath.Join(dataDir, csvFileName)

	csvStore, err := store.NewCSVStore(csvPath)
	if err != nil {
		log.Fatalf("failed to initialise CSV store at %s: %v", csvPath, err)
	}

	cache := store.NewCache()
	records, err := csvStore.LoadAll()
	if err != nil {
		log.Fatalf("failed to load events from CSV: %v", err)
	}
	cache.Seed(records)
	log.Printf("loaded %d event(s) from %s", len(records), csvPath)

	limiter := ratelimit.New(rateLimitPerSec, burstSize)
	defer limiter.Stop()

	mux := http.NewServeMux()

	ingest := handler.NewIngestHandler(cache, csvStore, limiter)
	fetch := handler.NewFetchHandler(cache)

	mux.Handle("POST /v1/events", ingest)

	// Route GET /v1/events/{source}/{event_id} — stdlib mux wildcards
	// require Go 1.22+; we handle path parsing inside the handler for compatibility.
	mux.Handle("GET /v1/events/", fetch)

	addr := fmt.Sprintf(":%s", port)
	log.Printf("webhook ingestor listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
