// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

type Tuple struct {
	Metric    map[string]string
	Timestamp int64
	Value     float64
}

// Implement ReadAdapter to add a backend-specific raw scanner. Call emit for
// every raw tuple (duplicates included). An incomplete read must return an error.
type ReadAdapter interface {
	Read(context.Context, *http.Client, string, int64, int64, func(Tuple) error) error
}

type HTTPReader struct {
	URL     string
	Kind    string
	Headers map[string]string
}

func seconds(ms int64) string {
	return strconv.FormatInt(ms/1000, 10) + "." + fmt.Sprintf("%03d", ms%1000)
}

func (r HTTPReader) Read(ctx context.Context, client *http.Client, selector string, start, end int64, emit func(Tuple) error) error {
	u, err := url.Parse(r.URL)
	if err != nil {
		return err
	}
	q := u.Query()
	q.Set("nocache", "1")
	q.Set("deny_partial_response", "1")
	switch r.Kind {
	case "export":
		q.Set("match[]", selector)
		q.Set("start", seconds(start))
		q.Set("end", seconds(end))
		q.Set("reduce_mem_usage", "1")
		q.Set("max_rows_per_line", "10000")
	case "range-vector":
		// Range selectors have an exclusive lower bound; include start exactly.
		q.Set("query", selector+"["+strconv.FormatInt(end-start+1, 10)+"ms]")
		q.Set("time", seconds(end))
	default:
		return fmt.Errorf("unknown raw read adapter %q; query_range resamples and is not an exact durability oracle", r.Kind)
	}
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	for k, v := range r.Headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		p, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("raw read HTTP %d: %s", resp.StatusCode, p)
	}
	if strings.EqualFold(resp.Header.Get("X-VictoriaMetrics-Is-Partial-Response"), "true") {
		return fmt.Errorf("partial raw response")
	}
	// Bound response allocation as well as the verifier's canonical tuple map.
	const maxBytes = 64 << 20
	if resp.ContentLength > maxBytes {
		return fmt.Errorf("raw response exceeds 64 MiB; use smaller windows")
	}
	body := &io.LimitedReader{R: resp.Body, N: maxBytes + 1}
	if r.Kind == "export" {
		err = decodeExport(body, emit)
	} else {
		err = decodeMatrix(body, emit)
	}
	if body.N == 0 {
		return fmt.Errorf("raw response exceeds 64 MiB; use smaller windows")
	}
	return err
}

// Parse the number token itself: encoding/json accepts null into a float64 as zero.
type exportValue float64

func (v *exportValue) UnmarshalJSON(token []byte) error {
	number, err := strconv.ParseFloat(string(token), 64)
	if err != nil {
		return fmt.Errorf("expected numeric export value: %w", err)
	}
	*v = exportValue(number)
	return nil
}

func decodeExport(body io.Reader, emit func(Tuple) error) error {
	// Require complete newline-delimited JSON rows; a partial final row is fatal.
	r := bufio.NewReaderSize(body, 64<<10)
	for {
		line, err := r.ReadBytes('\n')
		if err == io.EOF && len(line) == 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("truncated export row: %w", err)
		}
		var row struct {
			Metric     map[string]string `json:"metric"`
			Values     []exportValue     `json:"values"`
			Timestamps []int64           `json:"timestamps"`
		}
		if err = json.Unmarshal(line, &row); err != nil {
			return fmt.Errorf("invalid export row: %w", err)
		}
		if len(row.Metric) == 0 || len(row.Values) == 0 || len(row.Values) != len(row.Timestamps) {
			return fmt.Errorf("invalid export row dimensions")
		}
		for i, v := range row.Values {
			if err = emit(Tuple{row.Metric, row.Timestamps[i], float64(v)}); err != nil {
				return err
			}
		}
	}
}

func decodeMatrix(body io.Reader, emit func(Tuple) error) error {
	var envelope struct {
		Status    string   `json:"status"`
		Error     string   `json:"error"`
		Warnings  []string `json:"warnings"`
		IsPartial bool     `json:"isPartial"`
		Data      struct {
			Type   string `json:"resultType"`
			Result []struct {
				Metric map[string]string   `json:"metric"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	d := json.NewDecoder(body)
	if err := d.Decode(&envelope); err != nil {
		return err
	}
	var tail any
	if err := d.Decode(&tail); err != io.EOF {
		return fmt.Errorf("trailing/incomplete query response")
	}
	if envelope.Status != "success" || envelope.Data.Type != "matrix" || envelope.IsPartial || len(envelope.Warnings) > 0 {
		return fmt.Errorf("incomplete/failed matrix response: %s %v", envelope.Error, envelope.Warnings)
	}
	for _, row := range envelope.Data.Result {
		if len(row.Metric) == 0 {
			return fmt.Errorf("matrix lacks labels")
		}
		for _, pair := range row.Values {
			if len(pair) != 2 {
				return fmt.Errorf("invalid matrix tuple")
			}
			var sec json.Number
			var value string
			if err := json.Unmarshal(pair[0], &sec); err != nil {
				return err
			}
			if err := json.Unmarshal(pair[1], &value); err != nil {
				return err
			}
			// Parse decimal seconds exactly, without float timestamp rounding.
			ts, err := decimalMillis(string(sec))
			if err != nil {
				return err
			}
			v, err := strconv.ParseFloat(value, 64)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				return fmt.Errorf("invalid matrix value %q", value)
			}
			if err = emit(Tuple{row.Metric, ts, v}); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimalMillis(s string) (int64, error) {
	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return 0, fmt.Errorf("invalid timestamp %q", s)
	}
	sec, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || sec < 0 || sec > math.MaxInt64/1000 {
		return 0, fmt.Errorf("invalid timestamp %q", s)
	}
	frac := ""
	if len(parts) == 2 {
		frac = parts[1]
	}
	if len(frac) > 3 {
		if strings.Trim(frac[3:], "0") != "" {
			return 0, fmt.Errorf("sub-millisecond raw timestamp")
		}
		frac = frac[:3]
	}
	frac += strings.Repeat("0", 3-len(frac))
	ms, err := strconv.ParseInt(frac, 10, 64)
	if err != nil {
		return 0, err
	}
	if sec*1000 > math.MaxInt64-ms {
		return 0, fmt.Errorf("timestamp overflow")
	}
	return sec*1000 + ms, nil
}
