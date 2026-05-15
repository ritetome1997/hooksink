package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Record is the envelope stored for every accepted webhook payload.
type Record struct {
	ID       string          `json:"id"`
	Source   string          `json:"source"`
	Received string          `json:"received_at"`
	Bytes    int             `json:"bytes"`
	Payload  json.RawMessage `json:"payload"`
}

// Result describes where a single record landed.
type Result struct {
	Segment string `json:"segment"`
	Offset  int64  `json:"offset"`
	Bytes   int    `json:"bytes"`
	Rotated bool   `json:"rotated"`
}

// SegmentStat summarises one append-only file.
type SegmentStat struct {
	Name    string `json:"name"`
	Bytes   int64  `json:"bytes"`
	Records int    `json:"records"`
}

// Stats is the output of the --stats mode.
type Stats struct {
	Dir          string        `json:"dir"`
	MaxBytes     int64         `json:"max_bytes"`
	Segments     []SegmentStat `json:"segments"`
	TotalBytes   int64         `json:"total_bytes"`
	TotalRecords int           `json:"total_records"`
}

var (
	// ErrEmptyPayload is returned when stdin carried no bytes.
	ErrEmptyPayload = errors.New("payload is empty")
	// ErrInvalidJSON is returned when the payload cannot be parsed.
	ErrInvalidJSON = errors.New("payload is not valid json")
)

// Sink appends JSON records to size-capped segment files inside one directory.
type Sink struct {
	dir      string
	maxBytes int64
	now      func() time.Time
}

// NewSink prepares the inbox directory and validates the segment limit.
func NewSink(dir string, maxBytes int64) (*Sink, error) {
	if dir == "" {
		return nil, errors.New("dir must not be empty")
	}
	if maxBytes < 256 {
		return nil, fmt.Errorf("max bytes must be at least 256, got %d", maxBytes)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Sink{dir: dir, maxBytes: maxBytes, now: time.Now}, nil
}

// MaxBytes reports the configured rotation threshold.
func (s *Sink) MaxBytes() int64 { return s.maxBytes }

func segmentName(index int) string {
	return fmt.Sprintf("segment-%06d.jsonl", index)
}

func segmentIndex(name string) (int, bool) {
	base := strings.TrimSuffix(strings.TrimPrefix(name, "segment-"), ".jsonl")
	if base == name || base == "" {
		return 0, false
	}
	index := 0
	for _, r := range base {
		if r < '0' || r > '9' {
			return 0, false
		}
		index = index*10 + int(r-'0')
	}
	return index, index > 0
}

func (s *Sink) segments() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if _, ok := segmentIndex(entry.Name()); !ok {
			continue
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names, nil
}

func (s *Sink) active() (string, int64, int, error) {
	names, err := s.segments()
	if err != nil {
		return "", 0, 0, err
	}
	if len(names) == 0 {
		return segmentName(1), 0, 1, nil
	}
	last := names[len(names)-1]
	index, _ := segmentIndex(last)
	info, err := os.Stat(filepath.Join(s.dir, last))
	if err != nil {
		return "", 0, 0, err
	}
	return last, info.Size(), index, nil
}

func recordID(now time.Time, payload []byte) string {
	seed := append([]byte(now.UTC().Format(time.RFC3339Nano)), payload...)
	sum := sha256.Sum256(seed)
	return hex.EncodeToString(sum[:8])
}

// Write validates the payload and appends it, rotating first when needed.
func (s *Sink) Write(source string, payload []byte) (Result, error) {
	if len(payload) == 0 {
		return Result{}, ErrEmptyPayload
	}
	if !json.Valid(payload) {
		return Result{}, ErrInvalidJSON
	}
	now := s.now().UTC()
	line, err := json.Marshal(Record{
		ID:       recordID(now, payload),
		Source:   source,
		Received: now.Format(time.RFC3339Nano),
		Bytes:    len(payload),
		Payload:  json.RawMessage(payload),
	})
	if err != nil {
		return Result{}, err
	}
	line = append(line, '\n')
	if int64(len(line)) > s.maxBytes {
		return Result{}, fmt.Errorf("record of %d bytes exceeds segment limit %d", len(line), s.maxBytes)
	}
	name, size, index, err := s.active()
	if err != nil {
		return Result{}, err
	}
	rotated := false
	if size > 0 && size+int64(len(line)) > s.maxBytes {
		index++
		name = segmentName(index)
		size = 0
		rotated = true
	}
	file, err := os.OpenFile(filepath.Join(s.dir, name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return Result{}, err
	}
	written, err := file.Write(line)
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return Result{}, err
	}
	return Result{Segment: name, Offset: size, Bytes: written, Rotated: rotated}, nil
}

// Stats walks the directory and counts bytes and records per segment.
func (s *Sink) Stats() (Stats, error) {
	names, err := s.segments()
	if err != nil {
		return Stats{}, err
	}
	stats := Stats{Dir: s.dir, MaxBytes: s.maxBytes, Segments: make([]SegmentStat, 0, len(names))}
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(s.dir, name))
		if err != nil {
			return Stats{}, err
		}
		records := 0
		for _, b := range data {
			if b == '\n' {
				records++
			}
		}
		stats.Segments = append(stats.Segments, SegmentStat{Name: name, Bytes: int64(len(data)), Records: records})
		stats.TotalBytes += int64(len(data))
		stats.TotalRecords += records
	}
	return stats, nil
}
