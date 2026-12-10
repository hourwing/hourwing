// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"lukechampine.com/blake3"
)

type VerifyOptions struct {
	WindowMS   int64
	MaxSamples int
	Details    int

	RequireAckedSamples int64
}
type Mismatch struct {
	Kind      string            `json:"kind"`
	Metric    map[string]string `json:"metric"`
	Timestamp int64             `json:"timestamp_ms"`
	Expected  *float64          `json:"expected,omitempty"`
	Actual    *float64          `json:"actual,omitempty"`
}
type Digest struct {
	Series       int    `json:"series"`
	WindowStart  int64  `json:"window_start_ms"`
	Count        int    `json:"ack_count"`
	Returned     int    `json:"returned_ack_count"`
	MinTimestamp int64  `json:"min_timestamp_ms"`
	MaxTimestamp int64  `json:"max_timestamp_ms"`
	Expected     string `json:"expected_blake3"`
	Actual       string `json:"returned_ack_blake3"`
}
type VerifyResult struct {
	Run            string     `json:"run"`
	Passed         bool       `json:"passed"`
	AckedSamples   int64      `json:"acked_samples"`
	UnackedSamples int64      `json:"unacked_samples"`
	UnackedPresent int64      `json:"unacked_present"`
	AllowedMissing int64      `json:"allowed_missing_unacked"`
	Missing        int64      `json:"missing_acked"`
	Wrong          int64      `json:"wrong"`
	Extra          int64      `json:"extra"`
	Duplicates     int64      `json:"identical_duplicates"`
	Returned       int64      `json:"returned_unique_samples"`
	Queries        int        `json:"queries"`
	Seconds        float64    `json:"seconds"`
	Details        []Mismatch `json:"details,omitempty"`
	Digests        []Digest   `json:"digests"`

	RequiredAckedSamples int64 `json:"required_acked_samples,omitempty"`
}
type pointKey struct {
	Series    int
	Timestamp int64
}
type expectedPoint struct {
	Value float64
	Ack   bool
}

func selector(c Config) string { return `cdb_durability{run=` + strconv.Quote(c.Run) + `}` }

func verify(ctx context.Context, h History, r ReadAdapter, client *http.Client, o VerifyOptions) (VerifyResult, error) {
	result := VerifyResult{Run: h.Config.Run, RequiredAckedSamples: o.RequireAckedSamples}
	started := time.Now()
	if o.RequireAckedSamples < 0 {
		return result, fmt.Errorf("--require-acked-samples must be nonnegative")
	}
	if o.WindowMS <= 0 || o.MaxSamples <= 0 || o.Details < 0 {
		return result, fmt.Errorf("invalid verification bounds")
	}
	if len(h.Batches) == 0 {
		return result, fmt.Errorf("empty workload cannot establish durability")
	}
	start, end := int64(math.MaxInt64), int64(0)
	for _, b := range h.Batches {
		if b.StartMS < start {
			start = b.StartMS
		}
		if b.EndMS > end {
			end = b.EndMS
		}
	}
	detail := func(m Mismatch) {
		if len(result.Details) < o.Details {
			result.Details = append(result.Details, m)
		}
	}
	c := h.Config
	for low := start; low <= end; {
		high := low + o.WindowMS - 1
		if high > end || high < low {
			high = end
		}
		expected := map[pointKey]expectedPoint{}
		for id, b := range h.Batches {
			if b.EndMS < low || b.StartMS > high {
				continue
			}
			for s := b.First; s < b.First+b.Count; s++ {
				for j := 0; j < b.Steps; j++ {
					ts := b.StartMS + int64(j)*c.IntervalMS
					if ts < low || ts > high {
						continue
					}
					key := pointKey{s, ts}
					v := expectedPoint{c.Value(s, b.Step+int64(j)), h.Ack[id]}
					if prev, ok := expected[key]; ok {
						v.Ack = v.Ack || prev.Ack
					}
					expected[key] = v
					if len(expected) > o.MaxSamples {
						return result, fmt.Errorf("expected window exceeds --max-window-samples; use a smaller --window")
					}
				}
			}
		}
		actual := map[pointKey]float64{}
		conflicting := map[pointKey]bool{}
		unknown := map[string]map[int64]float64{}
		unknownCount := 0
		err := r.Read(ctx, client, selector(c), low, high, func(t Tuple) error {
			if t.Timestamp < low || t.Timestamp > high {
				return fmt.Errorf("adapter returned tuple outside requested window")
			}
			s, err := strconv.Atoi(t.Metric["series"])
			if err != nil || s < 0 || s >= c.Series || canonicalLabels(t.Metric) != canonicalLabels(c.Metric(s)) {
				key := canonicalLabels(t.Metric)
				if unknown[key] == nil {
					unknown[key] = map[int64]float64{}
				}
				if prev, ok := unknown[key][t.Timestamp]; ok {
					if math.Float64bits(prev) == math.Float64bits(t.Value) {
						result.Duplicates++
					}
					return nil
				}
				unknown[key][t.Timestamp] = t.Value
				unknownCount++
				result.Extra++
				result.Returned++
				detail(Mismatch{Kind: "extra", Metric: t.Metric, Timestamp: t.Timestamp, Actual: &t.Value})
			} else {
				key := pointKey{s, t.Timestamp}
				if prev, ok := actual[key]; ok {
					if math.Float64bits(prev) == math.Float64bits(t.Value) {
						result.Duplicates++
					} else {
						conflicting[key] = true
					}
					return nil
				}
				actual[key] = t.Value
				result.Returned++
			}
			if len(actual)+unknownCount > o.MaxSamples {
				return fmt.Errorf("returned window exceeds --max-window-samples")
			}
			return nil
		})
		if err != nil {
			return result, fmt.Errorf("incomplete read [%d,%d]: %w", low, high, err)
		}
		result.Queries++
		keys := make([]pointKey, 0, len(expected))
		for key := range expected {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].Series != keys[j].Series {
				return keys[i].Series < keys[j].Series
			}
			return keys[i].Timestamp < keys[j].Timestamp
		})
		var d Digest
		eh, ah := blake3.New(32, nil), blake3.New(32, nil)
		flush := func() {
			if d.Count > 0 {
				d.Expected = hex.EncodeToString(eh.Sum(nil))
				d.Actual = hex.EncodeToString(ah.Sum(nil))
				result.Digests = append(result.Digests, d)
			}
		}
		current := -1
		for _, key := range keys {
			e := expected[key]
			v, ok := actual[key]
			metric := c.Metric(key.Series)
			if key.Series != current {
				flush()
				current = key.Series
				d = Digest{Series: current, WindowStart: low}
				eh.Reset()
				ah.Reset()
			}
			if e.Ack {
				result.AckedSamples++
				d.Count++
				if d.Count == 1 {
					d.MinTimestamp = key.Timestamp
				}
				d.MaxTimestamp = key.Timestamp
				hashTuple(eh, canonicalLabels(metric), key.Timestamp, e.Value)
				if ok {
					d.Returned++
					hashTuple(ah, canonicalLabels(metric), key.Timestamp, v)
				} else {
					result.Missing++
					detail(Mismatch{Kind: "missing", Metric: metric, Timestamp: key.Timestamp, Expected: &e.Value})
				}
			} else {
				result.UnackedSamples++
				if ok {
					result.UnackedPresent++
				} else {
					result.AllowedMissing++
				}
			}
			if ok && (math.Float64bits(v) != math.Float64bits(e.Value) || conflicting[key]) {
				result.Wrong++
				detail(Mismatch{Kind: "wrong", Metric: metric, Timestamp: key.Timestamp, Expected: &e.Value, Actual: &v})
			}
			delete(actual, key)
		}
		flush()
		for key, v := range actual {
			result.Extra++
			vv := v
			detail(Mismatch{Kind: "extra", Metric: c.Metric(key.Series), Timestamp: key.Timestamp, Actual: &vv})
		}
		if high == end {
			break
		}
		low = high + 1
	}
	result.Seconds = time.Since(started).Seconds()
	result.Passed = result.AckedSamples >= o.RequireAckedSamples &&
		result.Missing == 0 && result.Wrong == 0 && result.Extra == 0
	return result, nil
}

func readKindURL(base, kind string) string {
	if kind == "export" {
		return strings.TrimRight(base, "/") + "/api/v1/export"
	}
	return strings.TrimRight(base, "/") + "/api/v1/query"
}
