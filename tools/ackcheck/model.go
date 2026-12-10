// SPDX-License-Identifier: Apache-2.0
package main

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"math"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/prometheus/prometheus/prompb"
	"lukechampine.com/blake3"
)

const generatorVersion = "ackcheck-splitmix64-v1"

type Config struct {
	Generator   string            `json:"generator"`
	Run         string            `json:"run"`
	Seed        uint64            `json:"seed"`
	Series      int               `json:"series"`
	BatchSeries int               `json:"batch_series"`
	Steps       int               `json:"steps_per_batch"`
	IntervalMS  int64             `json:"interval_ms"`
	StartMS     int64             `json:"start_ms"`
	Labels      map[string]string `json:"labels"`
}

var labelName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func (c Config) Validate() error {
	if c.Generator != generatorVersion || c.Run == "" || c.Series <= 0 || c.Series > 10000000 || c.BatchSeries <= 0 || c.BatchSeries > c.Series || c.Steps <= 0 || c.Steps > 10000 || c.IntervalMS <= 0 || c.IntervalMS > int64(time.Hour/time.Millisecond) || c.StartMS <= 0 {
		return fmt.Errorf("invalid generator, run, series, batch size, steps, interval, or start")
	}
	if int64(c.BatchSeries)*int64(c.Steps) > 1000000 {
		return fmt.Errorf("batch exceeds one million samples")
	}
	for k, v := range c.Labels {
		if !labelName.MatchString(k) || k == "__name__" || k == "run" || k == "series" || v == "" {
			return fmt.Errorf("invalid/reserved label %q or empty value", k)
		}
	}
	return nil
}

type Batch struct {
	ID      uint64   `json:"id"`
	First   int      `json:"series_first"`
	Count   int      `json:"series_count"`
	Step    int64    `json:"step_first"`
	Steps   int      `json:"steps"`
	StartMS int64    `json:"start_ms"`
	EndMS   int64    `json:"end_ms"`
	Hashes  []string `json:"per_series_blake3"`
}

func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (c Config) Value(series int, step int64) float64 {
	return float64(mix(c.Seed^mix(uint64(series))^mix(uint64(step)+0x12345678)) & ((1 << 40) - 1))
}

func (c Config) Metric(series int) map[string]string {
	m := map[string]string{"__name__": "cdb_durability", "run": c.Run, "series": strconv.Itoa(series)}
	for k, v := range c.Labels {
		m[k] = v
	}
	return m
}

// Canonical labels are sorted and length-prefixed; delimiters in values are safe.
func canonicalLabels(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b := make([]byte, 0, 128)
	for _, k := range keys {
		b = binary.LittleEndian.AppendUint32(b, uint32(len(k)))
		b = append(b, k...)
		v := m[k]
		b = binary.LittleEndian.AppendUint32(b, uint32(len(v)))
		b = append(b, v...)
	}
	return string(b)
}

func hashTuple(h hash.Hash, labels string, ts int64, value float64) {
	b := binary.LittleEndian.AppendUint32(nil, uint32(len(labels)))
	b = append(b, labels...)
	b = binary.LittleEndian.AppendUint64(b, uint64(ts))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(value))
	_, _ = h.Write(b)
}

func (c Config) Batch(id uint64) Batch {
	chunks := (c.Series + c.BatchSeries - 1) / c.BatchSeries
	first := int(id%uint64(chunks)) * c.BatchSeries
	count := c.BatchSeries
	if count > c.Series-first {
		count = c.Series - first
	}
	step := int64(id/uint64(chunks)) * int64(c.Steps)
	b := Batch{ID: id, First: first, Count: count, Step: step, Steps: c.Steps, StartMS: c.StartMS + step*c.IntervalMS, EndMS: c.StartMS + (step+int64(c.Steps)-1)*c.IntervalMS}
	for s := first; s < first+count; s++ {
		h := blake3.New(32, nil)
		labels := canonicalLabels(c.Metric(s))
		for j := 0; j < c.Steps; j++ {
			hashTuple(h, labels, b.StartMS+int64(j)*c.IntervalMS, c.Value(s, step+int64(j)))
		}
		b.Hashes = append(b.Hashes, hex.EncodeToString(h.Sum(nil)))
	}
	return b
}

func (c Config) Payload(b Batch) ([]byte, error) {
	r := prompb.WriteRequest{}
	for s := b.First; s < b.First+b.Count; s++ {
		m := c.Metric(s)
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		ts := prompb.TimeSeries{}
		for _, k := range keys {
			ts.Labels = append(ts.Labels, prompb.Label{Name: k, Value: m[k]})
		}
		for j := 0; j < b.Steps; j++ {
			ts.Samples = append(ts.Samples, prompb.Sample{Timestamp: b.StartMS + int64(j)*c.IntervalMS, Value: c.Value(s, b.Step+int64(j))})
		}
		r.Timeseries = append(r.Timeseries, ts)
	}
	return r.Marshal()
}
