package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
)

const baseURL = "http://localhost:8080"

func main() {
	serverURL := baseURL
	if u := os.Getenv("SERVER_URL"); u != "" {
		serverURL = u
	}

	fmt.Println("=== Webhook Ingestor Test Client ===")
	fmt.Println()

	passed := 0
	failed := 0

	run := func(name string, fn func() (gotStatus int, gotBody string, pass bool)) {
		status, body, ok := fn()
		result := "PASS"
		if !ok {
			result = "FAIL"
			failed++
		} else {
			passed++
		}
		fmt.Printf("%-45s status=%-4d %s\n", name, status, result)
		if !ok {
			fmt.Printf("    body: %s\n", body)
		}
	}

	// ── Test 1: normal insert ────────────────────────────────────────────────
	run("1. Normal insert (expect 201)", func() (int, string, bool) {
		body := `{
			"source":      "partner_a",
			"event_id":    "evt_001",
			"event_type":  "user.updated",
			"occurred_at": "2026-01-15T12:34:56Z",
			"payload":     {"user_id": 42, "name": "Alice"}
		}`
		status, respBody := post(serverURL+"/v1/events", body)
		return status, respBody, status == http.StatusCreated
	})

	// ── Test 2: exact duplicate ──────────────────────────────────────────────
	run("2. Exact duplicate (expect 200 duplicate)", func() (int, string, bool) {
		body := `{
			"source":      "partner_a",
			"event_id":    "evt_001",
			"event_type":  "user.updated",
			"occurred_at": "2026-01-15T12:34:56Z",
			"payload":     {"user_id": 42, "name": "Alice"}
		}`
		status, respBody := post(serverURL+"/v1/events", body)
		if status != http.StatusOK {
			return status, respBody, false
		}
		var resp map[string]interface{}
		_ = json.Unmarshal([]byte(respBody), &resp)
		return status, respBody, resp["status"] == "duplicate"
	})

	// ── Test 3: conflict (same source+event_id, different payload) ───────────
	run("3. Conflict (expect 409)", func() (int, string, bool) {
		body := `{
			"source":      "partner_a",
			"event_id":    "evt_001",
			"event_type":  "user.updated",
			"occurred_at": "2026-01-15T12:34:56Z",
			"payload":     {"user_id": 42, "name": "Bob"}
		}`
		status, respBody := post(serverURL+"/v1/events", body)
		return status, respBody, status == http.StatusConflict
	})

	// ── Test 4: fetch existing event ─────────────────────────────────────────
	run("4. Fetch existing event (expect 200)", func() (int, string, bool) {
		status, respBody := get(serverURL + "/v1/events/partner_a/evt_001")
		if status != http.StatusOK {
			return status, respBody, false
		}
		var resp map[string]interface{}
		_ = json.Unmarshal([]byte(respBody), &resp)
		return status, respBody, resp["status"] == "ok"
	})

	// ── Test 5: fetch missing event ──────────────────────────────────────────
	run("5. Fetch missing event (expect 404)", func() (int, string, bool) {
		status, respBody := get(serverURL + "/v1/events/partner_a/evt_does_not_exist")
		return status, respBody, status == http.StatusNotFound
	})

	// ── Test 6: missing required field ───────────────────────────────────────
	run("6. Missing source field (expect 400)", func() (int, string, bool) {
		body := `{
			"event_id":    "evt_002",
			"event_type":  "user.created",
			"occurred_at": "2026-01-15T12:34:56Z",
			"payload":     {}
		}`
		status, respBody := post(serverURL+"/v1/events", body)
		return status, respBody, status == http.StatusBadRequest
	})

	// ── Test 7: invalid occurred_at ──────────────────────────────────────────
	run("7. Invalid occurred_at (expect 422)", func() (int, string, bool) {
		body := `{
			"source":      "partner_a",
			"event_id":    "evt_003",
			"event_type":  "user.created",
			"occurred_at": "not-a-date",
			"payload":     {}
		}`
		status, respBody := post(serverURL+"/v1/events", body)
		return status, respBody, status == http.StatusUnprocessableEntity
	})

	// ── Test 8: burst mode ───────────────────────────────────────────────────
	fmt.Println()
	fmt.Println("--- Burst mode: 50 concurrent POSTs for the same new event ---")

	burstBody := `{
		"source":      "partner_burst",
		"event_id":    "evt_burst_001",
		"event_type":  "order.placed",
		"occurred_at": "2026-01-15T13:00:00Z",
		"payload":     {"order_id": 9999}
		
	}`

	const workers = 50
	var (
		created    int64
		duplicates int64
		conflicts  int64
		errors     int64
		wg         sync.WaitGroup
	)

	statusCounts := make([]int, workers)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			status, _ := post(serverURL+"/v1/events", burstBody)
			statusCounts[idx] = status
			switch status {
			case http.StatusCreated:
				atomic.AddInt64(&created, 1)
			case http.StatusOK:
				atomic.AddInt64(&duplicates, 1)
			case http.StatusConflict:
				atomic.AddInt64(&conflicts, 1)
			default:
				atomic.AddInt64(&errors, 1)
			}
		}(i)
	}
	wg.Wait()

	fmt.Printf("  201 created:   %d\n", created)
	fmt.Printf("  200 duplicate: %d\n", duplicates)
	fmt.Printf("  409 conflict:  %d\n", conflicts)
	fmt.Printf("  other (errors/429): %d\n", errors)

	burstPass := created == 1 && conflicts == 0 && (duplicates+errors) == workers-1
	burstResult := "PASS"
	if !burstPass {
		burstResult = "FAIL"
		failed++
	} else {
		passed++
	}
	fmt.Printf("%-45s              %s\n", "8. Burst (1 created, rest duplicate/429)", burstResult)

	fmt.Println()
	fmt.Printf("Results: %d passed, %d failed\n", passed, failed)
	if failed > 0 {
		os.Exit(1)
	}
}

func post(url, body string) (int, string) {
	resp, err := http.Post(url, "application/json", bytes.NewBufferString(body)) //nolint:gosec
	if err != nil {
		fmt.Fprintf(os.Stderr, "POST %s error: %v\n", url, err)
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func get(url string) (int, string) {
	resp, err := http.Get(url) //nolint:gosec
	if err != nil {
		fmt.Fprintf(os.Stderr, "GET %s error: %v\n", url, err)
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}
