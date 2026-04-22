package store

import (
	"encoding/csv"
	"encoding/json"
	"os"
	"sync"

	"github.com/Anv3sh/navana-tech-round/model"
)

var csvHeader = []string{
	"source", "event_id", "event_type", "occurred_at",
	"payload_hash", "payload", "received_at", "status",
}

// CSVStore handles append-only persistence to a single CSV file.
type CSVStore struct {
	mu       sync.Mutex
	filePath string
}

// NewCSVStore opens (or creates) the CSV file and returns a store.
// It initialises the header row when the file is new.
func NewCSVStore(filePath string) (*CSVStore, error) {
	s := &CSVStore{filePath: filePath}
	if err := s.ensureHeader(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *CSVStore) ensureHeader() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, err := os.Stat(s.filePath)
	if os.IsNotExist(err) {
		f, err := os.Create(s.filePath)
		if err != nil {
			return err
		}
		defer f.Close()
		w := csv.NewWriter(f)
		if err := w.Write(csvHeader); err != nil {
			return err
		}
		w.Flush()
		return w.Error()
	}
	return err
}

// LoadAll reads every row from the CSV and returns a slice of EventRecords.
// Called once at startup to seed the in-memory cache.
func (s *CSVStore) LoadAll() ([]*model.EventRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	f, err := os.Open(s.filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := csv.NewReader(f)
	rows, err := r.ReadAll()
	if err != nil {
		return nil, err
	}

	var records []*model.EventRecord
	for i, row := range rows {
		if i == 0 {
			continue // skip header
		}
		if len(row) < 8 {
			continue
		}
		rec := &model.EventRecord{
			Source:      row[0],
			EventID:     row[1],
			EventType:   row[2],
			OccurredAt:  row[3],
			PayloadHash: row[4],
			Payload:     json.RawMessage(row[5]),
			ReceivedAt:  row[6],
			Status:      row[7],
		}
		records = append(records, rec)
	}
	return records, nil
}

// Append adds a single EventRecord as a new row in the CSV.
func (s *CSVStore) Append(rec *model.EventRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	f, err := os.OpenFile(s.filePath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	row := []string{
		rec.Source,
		rec.EventID,
		rec.EventType,
		rec.OccurredAt,
		rec.PayloadHash,
		string(rec.Payload),
		rec.ReceivedAt,
		rec.Status,
	}
	if err := w.Write(row); err != nil {
		return err
	}
	w.Flush()
	return w.Error()
}
