// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/quick"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

func fixture() Config {
	return Config{Generator: generatorVersion, Run: "test", Seed: 19, Series: 4, BatchSeries: 2, Steps: 2, IntervalMS: 1000, StartMS: 1700000000000, Labels: map[string]string{"tenant": "0", "writer": "x"}}
}

func TestGeneratorRoundTripProperty(t *testing.T) {
	check := func(seed uint64, id uint8) bool {
		c := fixture()
		c.Seed = seed
		b := c.Batch(uint64(id))
		p, e := c.Payload(b)
		if e != nil {
			return false
		}
		var wr prompb.WriteRequest
		if wr.Unmarshal(p) != nil {
			return false
		}
		if len(wr.Timeseries) != b.Count {
			return false
		}
		for i, ts := range wr.Timeseries {
			if !sort.SliceIsSorted(ts.Labels, func(i, j int) bool { return ts.Labels[i].Name < ts.Labels[j].Name }) {
				return false
			}
			for j, s := range ts.Samples {
				if s.Timestamp != b.StartMS+int64(j)*c.IntervalMS || s.Value != c.Value(b.First+i, b.Step+int64(j)) || math.Trunc(s.Value) != s.Value || s.Value >= 1<<40 {
					return false
				}
			}
		}
		encoded, _ := json.Marshal(b)
		var copy Batch
		return json.Unmarshal(encoded, &copy) == nil && reflect.DeepEqual(b, copy) && reflect.DeepEqual(b, c.Batch(uint64(id)))
	}
	if err := quick.Check(check, &quick.Config{MaxCount: 200}); err != nil {
		t.Fatal(err)
	}
}

func TestCanonicalLabelsProperty(t *testing.T) {
	if err := quick.Check(func(a, b string) bool {
		one := map[string]string{"a": a, "b": b}
		two := map[string]string{}
		two["b"] = b
		two["a"] = a
		return canonicalLabels(one) == canonicalLabels(two) && canonicalLabels(one) != canonicalLabels(map[string]string{"a": a + "b", "b": b})
	}, nil); err != nil {
		t.Fatal(err)
	}
}

func sealedFixture(t *testing.T, ackedBatches uint64) (string, History) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.ledger")
	c := fixture()
	l, e := createLedger(path, c)
	if e != nil {
		t.Fatal(e)
	}
	for id := uint64(0); id < 2; id++ {
		b := c.Batch(id)
		if e = l.Append(Record{Kind: "PREPARE", Batch: &b}); e != nil {
			t.Fatal(e)
		}
		kind := "ACK"
		status := 204
		if id >= ackedBatches {
			kind = "FAIL"
			status = 503
		}
		if e = l.Append(Record{Kind: kind, ID: id, Attempt: 1, Status: status}); e != nil {
			t.Fatal(e)
		}
	}
	if e = l.Append(Record{Kind: "SEAL"}); e != nil {
		t.Fatal(e)
	}
	if e = l.Close(); e != nil {
		t.Fatal(e)
	}
	h, e := readLedger(path)
	if e != nil {
		t.Fatal(e)
	}
	return path, h
}

func TestLedgerRoundTripCorruptionAndTail(t *testing.T) {
	path, h := sealedFixture(t, 1)
	if len(h.Batches) != 2 || len(h.Ack) != 1 || h.Failures != 1 {
		t.Fatalf("bad ledger: %+v", h)
	}
	if _, e := createLedger(path, fixture()); e == nil {
		t.Fatal("must not overwrite observer ledger")
	}
	data, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	for _, n := range []int{0, 3, len(data) - 1, len(data) - 20, len(data) - 100} {
		p := filepath.Join(t.TempDir(), "tail")
		if e = os.WriteFile(p, data[:n], 0600); e != nil {
			t.Fatal(e)
		}
		if _, e = readLedger(p); e == nil {
			t.Fatalf("accepted incomplete tail at %d", n)
		}
	}
	data[20] ^= 1
	p := filepath.Join(t.TempDir(), "bad")
	if e = os.WriteFile(p, data, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = readLedger(p); e == nil {
		t.Fatal("checksum corruption accepted")
	}
}

type memoryReader []Tuple

func (r memoryReader) Read(_ context.Context, _ *http.Client, _ string, low, high int64, emit func(Tuple) error) error {
	for _, s := range r {
		if s.Timestamp >= low && s.Timestamp <= high {
			if e := emit(s); e != nil {
				return e
			}
		}
	}
	return nil
}
func tuples(h History) memoryReader {
	var rows memoryReader
	ids := make([]int, 0, len(h.Batches))
	for id := range h.Batches {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	for _, id := range ids {
		b := h.Batches[uint64(id)]
		for s := b.First; s < b.First+b.Count; s++ {
			for j := 0; j < b.Steps; j++ {
				rows = append(rows, Tuple{h.Config.Metric(s), b.StartMS + int64(j)*h.Config.IntervalMS, h.Config.Value(s, b.Step+int64(j))})
			}
		}
	}
	return rows
}

func TestVerifierOracleMutations(t *testing.T) {
	_, h := sealedFixture(t, 1)
	tests := []struct {
		name                                       string
		mutate                                     func(memoryReader) memoryReader
		missing, wrong, extra, duplicates, allowed int64
	}{
		{"all", func(r memoryReader) memoryReader { return r }, 0, 0, 0, 0, 0},
		{"delete_acked", func(r memoryReader) memoryReader { return r[1:] }, 1, 0, 0, 0, 0},
		{"wrong_value", func(r memoryReader) memoryReader { r[0].Value++; return r }, 0, 1, 0, 0, 0},
		{"omit_series", func(r memoryReader) memoryReader { return r[2:] }, 2, 0, 0, 0, 0},
		{"identical_duplicate", func(r memoryReader) memoryReader { return append(r, r[0]) }, 0, 0, 0, 1, 0},
		{"conflicting_duplicate", func(r memoryReader) memoryReader { s := r[0]; s.Value++; return append(r, s) }, 0, 1, 0, 0, 0},
		{"lose_only_unacked", func(r memoryReader) memoryReader { return r[:4] }, 0, 0, 0, 0, 4},
		{"wrong_unacked", func(r memoryReader) memoryReader { r[4].Value++; return r }, 0, 1, 0, 0, 0},
		{"extra_timestamp", func(r memoryReader) memoryReader { s := r[0]; s.Timestamp++; return append(r, s) }, 0, 0, 1, 0, 0},
		{"extra_identity", func(r memoryReader) memoryReader { s := r[0]; s.Metric = h.Config.Metric(900); return append(r, s) }, 0, 0, 1, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, e := verify(context.Background(), h, tt.mutate(tuples(h)), newClient(time.Second), VerifyOptions{WindowMS: 750, MaxSamples: 100, Details: 100, RequireAckedSamples: 4})
			if e != nil {
				t.Fatal(e)
			}
			if r.AckedSamples != 4 || r.UnackedSamples != 4 || r.Missing != tt.missing || r.Wrong != tt.wrong || r.Extra != tt.extra || r.Duplicates != tt.duplicates || r.AllowedMissing != tt.allowed || r.Passed != (tt.missing+tt.wrong+tt.extra == 0) {
				t.Fatalf("wrong oracle counts: %+v", r)
			}
			if tt.name == "all" {
				for _, d := range r.Digests {
					if d.Expected != d.Actual {
						t.Fatal("hash mismatch")
					}
				}
			}
		})
	}
}

func TestExportRejectsNullValue(t *testing.T) {
	row := `{"metric":{"__name__":"m"},"values":[null],"timestamps":[1700000000001]}` + "\n"
	err := decodeExport(strings.NewReader(row), func(Tuple) error {
		t.Fatal("null sample emitted as a numeric value")
		return nil
	})
	if err == nil {
		t.Fatal("export containing a null value accepted")
	}
}

func TestReaderTruncationPartialLimits(t *testing.T) {
	good := `{"metric":{"__name__":"m"},"values":[1],"timestamps":[1700000000000]}` + "\n"
	for _, body := range []string{good[:len(good)-1], good[:len(good)-3], `{"metric":{"a":"b"},"values":[1],"timestamps":[]}` + "\n"} {
		if e := decodeExport(strings.NewReader(body), func(Tuple) error { return nil }); e == nil {
			t.Fatalf("accepted truncated/broken export %q", body)
		}
	}
	if e := decodeExport(strings.NewReader(good), func(Tuple) error { return nil }); e != nil {
		t.Fatal(e)
	}
	for _, body := range []string{
		`{"status":"success","data":{"resultType":"matrix","result":[]},"warnings":["truncated"]}`,
		`{"status":"success","data":{"resultType":"matrix","result":[]},"isPartial":true}`,
		`{"status":"success","data":{"resultType":"vector","result":[]}}`,
		`{"status":"success","data":{"resultType":"matrix","result":[]}} garbage`,
	} {
		if e := decodeMatrix(strings.NewReader(body), func(Tuple) error { return nil }); e == nil {
			t.Fatal("accepted invalid matrix")
		}
	}
	_, h := sealedFixture(t, 1)
	if _, e := verify(context.Background(), h, tuples(h), newClient(time.Second), VerifyOptions{WindowMS: 10000, MaxSamples: 1}); e == nil {
		t.Fatal("memory guard failed")
	}
}

func TestVerifyRequiredAckedSamples(t *testing.T) {
	// The sealed ledger has two four-sample batches. Return every prepared
	// sample, including unacknowledged ones, so presence cannot satisfy the gate.
	for _, tt := range []struct {
		name         string
		ackedBatches uint64
		minimum      string
		wantAcked    int64
		wantCode     int
	}{
		{"zero_acks", 0, "8", 0, 2},
		{"insufficient_acks", 1, "8", 4, 2},
		{"all_expected_acks", 2, "8", 8, 0},
		{"above_minimum", 2, "7", 8, 0},
		{"default_diagnostic", 0, "", 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ledger, h := sealedFixture(t, tt.ackedBatches)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				enc := json.NewEncoder(w)
				for _, row := range tuples(h) {
					if err := enc.Encode(map[string]any{"metric": row.Metric, "timestamps": []int64{row.Timestamp}, "values": []float64{row.Value}}); err != nil {
						t.Error(err)
						return
					}
				}
			}))
			defer server.Close()
			args := []string{"verify", "--ledger", ledger, "--read-url", server.URL}
			if tt.minimum != "" {
				args = append(args, "--require-acked-samples", tt.minimum)
			}
			raw, code, err := execute(context.Background(), args)
			if err != nil {
				t.Fatal(err)
			}
			r := raw.(VerifyResult)
			if code != tt.wantCode || r.Passed != (tt.wantCode == 0) || r.AckedSamples != tt.wantAcked ||
				r.Returned != 8 || r.UnackedPresent != 8-tt.wantAcked || r.Missing != 0 || r.Wrong != 0 || r.Extra != 0 {
				t.Fatalf("exit %d, result %+v", code, r)
			}
		})
	}
}

func TestHTTPAdaptersRawBoundary(t *testing.T) {
	for _, kind := range []string{"export", "range-vector"} {
		t.Run(kind, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if q.Get("nocache") != "1" || q.Get("deny_partial_response") != "1" {
					t.Error("missing cache/partial controls")
				}
				if kind == "export" {
					if q.Get("start") != "1700000000.001" || q.Get("end") != "1700000000.002" {
						t.Error("wrong export bounds")
					}
					fmt.Fprintln(w, `{"metric":{"__name__":"m"},"values":[1],"timestamps":[1700000000001]}`)
				} else {
					if q.Get("query") != "m[2ms]" || q.Get("time") != "1700000000.002" {
						t.Error("wrong range-vector bounds")
					}
					fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"m"},"values":[[1700000000.001,"1"]]}]}}`)
				}
			}))
			defer srv.Close()
			count := 0
			r := HTTPReader{URL: srv.URL, Kind: kind}
			if e := r.Read(context.Background(), srv.Client(), "m", 1700000000001, 1700000000002, func(s Tuple) error {
				count++
				if s.Timestamp != 1700000000001 || s.Value != 1 {
					t.Error("raw tuple changed")
				}
				return nil
			}); e != nil {
				t.Fatal(e)
			}
			if count != 1 {
				t.Fatal(count)
			}
		})
	}
	for _, s := range []string{"1700000000.0011", "NaN", "-1", "9223372036854775.999"} {
		if _, e := decimalMillis(s); e == nil {
			t.Fatalf("bad timestamp accepted: %s", s)
		}
	}
}

func TestWriterRetriesLedgerAndRawRoundTrip(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	var payloads [][]byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Encoding") != "snappy" || r.Header.Get("Content-Type") != "application/x-protobuf" || r.Header.Get("X-Prometheus-Remote-Write-Version") != "0.1.0" {
			t.Error("remote-write headers")
		}
		p, e := io.ReadAll(r.Body)
		if e != nil {
			t.Error(e)
		}
		decoded, e := snappy.Decode(nil, p)
		if e != nil {
			t.Error(e)
		}
		var wr prompb.WriteRequest
		if e = wr.Unmarshal(decoded); e != nil {
			t.Error(e)
		}
		mu.Lock()
		seen[string(p)]++
		attempt := seen[string(p)]
		payloads = append(payloads, decoded)
		mu.Unlock()
		if attempt == 1 {
			http.Error(w, "persisted but response failed", 500)
			return
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	c := fixture()
	path := filepath.Join(t.TempDir(), "writer.ledger")
	stats, e := writeWorkload(context.Background(), c, path, WriteOptions{URL: srv.URL, Concurrency: 2, Retries: 1, Timeout: time.Second, Batches: 6}, nil)
	if e != nil {
		t.Fatal(e)
	}
	if stats.AckedBatches != 6 || stats.FailedAttempts != 6 || stats.AckedSamples != 24 {
		t.Fatalf("bad stats %+v", stats)
	}
	h, e := readLedger(path)
	if e != nil {
		t.Fatal(e)
	}
	if len(h.Ack) != 6 || h.Failures != 6 {
		t.Fatal("lost ACK or failure")
	}
	for _, n := range seen {
		if n != 2 {
			t.Fatal("retry not identical")
		}
	}
	var rows memoryReader
	for _, p := range payloads {
		var wr prompb.WriteRequest
		if e = wr.Unmarshal(p); e != nil {
			t.Fatal(e)
		}
		for _, ts := range wr.Timeseries {
			metric := map[string]string{}
			for _, l := range ts.Labels {
				metric[l.Name] = l.Value
			}
			for _, s := range ts.Samples {
				rows = append(rows, Tuple{metric, s.Timestamp, s.Value})
			}
		}
	}
	r, e := verify(context.Background(), h, rows, srv.Client(), VerifyOptions{WindowMS: 300000, MaxSamples: 1000})
	if e != nil {
		t.Fatal(e)
	}
	if !r.Passed || r.Duplicates != 24 {
		t.Fatalf("bad retry merge %+v", r)
	}
}

func TestLedgerUnsealedAndRegenerationMismatch(t *testing.T) {
	for _, seal := range []bool{false, true} {
		c := fixture()
		path := filepath.Join(t.TempDir(), "ledger")
		l, e := createLedger(path, c)
		if e != nil {
			t.Fatal(e)
		}
		b := c.Batch(0)
		if seal {
			b.Hashes[0] = "forged"
		}
		if e = l.Append(Record{Kind: "PREPARE", Batch: &b}); e != nil {
			t.Fatal(e)
		}
		if seal {
			if e = l.Append(Record{Kind: "SEAL"}); e != nil {
				t.Fatal(e)
			}
		}
		_ = l.Close()
		if _, e = readLedger(path); e == nil {
			t.Fatal("accepted unsealed or forged ledger")
		}
	}
}

func TestExportRejectsTruncatedTransport(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		_, _ = io.Copy(w, bytes.NewBufferString(`{"metric":`))
	}))
	defer srv.Close()
	r := HTTPReader{URL: srv.URL, Kind: "export"}
	if e := r.Read(context.Background(), srv.Client(), "m", 1, 2, func(Tuple) error { return nil }); e == nil {
		t.Fatal("accepted broken transport")
	}
}
