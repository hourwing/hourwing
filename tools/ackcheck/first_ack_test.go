package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestFirstACKGate(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		gate                             bool
		failAt                           int32
		status, requests, exit, failures int
	}{
		{"first-503", true, 1, 503, 1, 2, 1},
		{"first-unexpected-200", true, 1, 200, 1, 2, 1},
		{"all-acked", true, 0, 0, 16, 0, 0},
		{"later-503", true, 2, 503, 16, 0, 1},
		{"ungated", false, 1, 503, 16, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				status := http.StatusNoContent
				if attempts.Add(1) == tc.failAt {
					status = tc.status
				}
				w.WriteHeader(status)
			}))
			defer server.Close()
			path := filepath.Join(t.TempDir(), "client.ledger")
			args := []string{"write", "--write-url", server.URL, "--ledger", path, "--batches", "16", "--rate", "0", "--series", "32", "--batch-series", "8", "--steps", "2", "--concurrency", "1", "--retries", "0"}
			if tc.gate {
				args = append(args, "--require-first-ack")
			}
			_, exit, err := execute(context.Background(), args)
			if err != nil || exit != tc.exit || int(attempts.Load()) != tc.requests {
				t.Fatalf("exit=%d err=%v request count=%d", exit, err, attempts.Load())
			}
			h, err := readLedger(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(h.Batches) != tc.requests || h.Attempts != tc.requests || h.Failures != tc.failures {
				t.Fatalf("sealed ledger counts: prepared=%d attempts=%d failures=%d", len(h.Batches), h.Attempts, h.Failures)
			}
			for i := 0; i < tc.requests; i++ {
				b, ok := h.Batches[uint64(i)]
				if !ok || b.ID != uint64(i) || h.Ack[b.ID] != (int32(i+1) != tc.failAt) {
					t.Fatalf("bad batch %d", i)
				}
			}
		})
	}
	for _, pair := range [][2]int{{2, 0}, {1, 1}} {
		t.Run(fmt.Sprintf("invalid-%d-%d", pair[0], pair[1]), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "client.ledger")
			_, _, err := execute(context.Background(), []string{"write", "--ledger", path, "--batches", "16", "--concurrency", fmt.Sprint(pair[0]), "--retries", fmt.Sprint(pair[1]), "--require-first-ack"})
			if err == nil {
				t.Fatal("accepted unsafe lanes or retries")
			}
		})
	}
}
