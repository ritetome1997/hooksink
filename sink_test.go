package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newTestSink(t *testing.T, dir string, maxBytes int64) *Sink {
	t.Helper()
	sink, err := NewSink(dir, maxBytes)
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	stamp := time.Date(2024, 5, 1, 12, 0, 0, 0, time.UTC)
	sink.now = func() time.Time { return stamp }
	return sink
}

func TestWriteAppendsToFirstSegment(t *testing.T) {
	dir := t.TempDir()
	sink := newTestSink(t, dir, 4096)
	result, err := sink.Write("rpc", []byte(`{"method":"eth_blockNumber"}`))
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if result.Segment != "segment-000001.jsonl" {
		t.Fatalf("segment = %q", result.Segment)
	}
	if result.Offset != 0 || result.Rotated {
		t.Fatalf("unexpected result: %+v", result)
	}
	data, err := os.ReadFile(filepath.Join(dir, result.Segment))
	if err != nil {
		t.Fatalf("read segment: %v", err)
	}
	if !strings.Contains(string(data), `"source":"rpc"`) {
		t.Fatalf("record missing source: %s", data)
	}
	if !strings.HasSuffix(string(data), "\n") {
		t.Fatalf("record is not newline terminated")
	}
}

func TestWriteRotatesAtLimit(t *testing.T) {
	dir := t.TempDir()
	sink := newTestSink(t, dir, 320)
	payload := []byte(`{"method":"eth_getLogs","params":[{"fromBlock":"0x1","toBlock":"0x2"}]}`)
	rotated := false
	for i := 0; i < 4; i++ {
		result, err := sink.Write("rpc", payload)
		if err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		rotated = rotated || result.Rotated
	}
	if !rotated {
		t.Fatalf("expected at least one rotation")
	}
	names, err := sink.segments()
	if err != nil {
		t.Fatalf("segments: %v", err)
	}
	if len(names) < 2 {
		t.Fatalf("expected multiple segments, got %v", names)
	}
}

func TestWriteRejectsBadPayloads(t *testing.T) {
	sink := newTestSink(t, t.TempDir(), 4096)
	if _, err := sink.Write("rpc", nil); err != ErrEmptyPayload {
		t.Fatalf("empty payload err = %v", err)
	}
	if _, err := sink.Write("rpc", []byte("not json")); err != ErrInvalidJSON {
		t.Fatalf("invalid json err = %v", err)
	}
}

func TestStatsCountsRecords(t *testing.T) {
	sink := newTestSink(t, t.TempDir(), 4096)
	for i := 0; i < 3; i++ {
		if _, err := sink.Write("rpc", []byte(`{"id":1}`)); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	stats, err := sink.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.TotalRecords != 3 || stats.TotalBytes == 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestRunWritesRecord(t *testing.T) {
	dir := t.TempDir()
	var out, errOut strings.Builder
	code := run([]string{"--dir", dir, "--max-bytes", "1024", "--source", "rpc"},
		strings.NewReader(`{"method":"eth_chainId"}`), &out, &errOut)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, errOut.String())
	}
	var result Result
	if err := json.Unmarshal([]byte(out.String()), &result); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	if result.Bytes == 0 || result.Segment == "" {
		t.Fatalf("unexpected result: %+v", result)
	}
}
