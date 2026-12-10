// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang/snappy"
)

type WriteOptions struct {
	URL             string
	Headers         map[string]string
	Rate            float64 // Samples/second across all lanes; zero means unlimited.
	Concurrency     int
	RequireFirstACK bool
	Retries         int
	Timeout         time.Duration
	Duration        time.Duration
	Batches         uint64
}

type WriteStats struct {
	PreparedBatches int64   `json:"prepared_batches"`
	AckedBatches    int64   `json:"acked_batches"`
	AckedSamples    int64   `json:"acked_samples"`
	FailedAttempts  int64   `json:"failed_attempts"`
	Seconds         float64 `json:"seconds"`
}

func newClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
}

func writeWorkload(parent context.Context, c Config, path string, o WriteOptions, progress *atomic.Int64) (WriteStats, error) {
	var result WriteStats
	if err := c.Validate(); err != nil {
		return result, err
	}
	if o.Concurrency <= 0 || o.Concurrency > 1024 || o.Rate < 0 || o.Retries < 0 || o.Timeout <= 0 || (o.Duration <= 0 && o.Batches == 0 && parent.Done() == nil) {
		return result, fmt.Errorf("invalid writer options (specify duration or batches)")
	}
	if o.RequireFirstACK && (o.Concurrency != 1 || o.Retries != 0) {
		return result, fmt.Errorf("require-first-ack requires one lane and zero retries")
	}
	l, err := createLedger(path, c)
	if err != nil {
		return result, err
	}
	defer l.Close()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	if o.Duration > 0 {
		var deadlineCancel context.CancelFunc
		ctx, deadlineCancel = context.WithTimeout(ctx, o.Duration)
		defer deadlineCancel()
	}
	client := newClient(o.Timeout)
	defer client.CloseIdleConnections()
	start := time.Now()
	var prepared, acked, samples, failed atomic.Int64
	errCh := make(chan error, 1)
	fatal := func(err error) {
		select {
		case errCh <- err:
		default:
		}
		cancel()
	}
	lanes := make([]chan Batch, o.Concurrency)
	var wg sync.WaitGroup
	for i := range lanes {
		lanes[i] = make(chan Batch)
		wg.Add(1)
		go func(ch <-chan Batch) {
			defer wg.Done()
			for b := range ch {
				if ctx.Err() != nil {
					return
				}
				payload, e := c.Payload(b)
				if e != nil {
					fatal(e)
					return
				}
				payload = snappy.Encode(nil, payload)
				if e = l.Append(Record{Kind: "PREPARE", Batch: &b}); e != nil {
					fatal(e)
					return
				}
				prepared.Add(1)
				for attempt := 1; attempt <= o.Retries+1; attempt++ {
					// Do not cancel an in-flight request on workload stop: observe its
					// complete response and sync its outcome before sealing the ledger.
					req, e := http.NewRequest(http.MethodPost, o.URL, bytes.NewReader(payload))
					if e != nil {
						fatal(e)
						return
					}
					for k, v := range o.Headers {
						req.Header.Set(k, v)
					}
					req.Header.Set("Content-Type", "application/x-protobuf")
					req.Header.Set("Content-Encoding", "snappy")
					req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
					req.Header.Set("User-Agent", "hourwing-ackcheck/1")
					resp, e := client.Do(req)
					status := 0
					if resp != nil {
						status = resp.StatusCode
						_, drainErr := io.Copy(io.Discard, resp.Body)
						closeErr := resp.Body.Close()
						if e == nil {
							e = drainErr
						}
						if e == nil {
							e = closeErr
						}
					}
					if e == nil && status >= 200 && status < 300 && (!o.RequireFirstACK || b.ID != 0 || status == http.StatusNoContent) {
						if e = l.Append(Record{Kind: "ACK", ID: b.ID, Attempt: attempt, Status: status}); e != nil {
							fatal(e)
							return
						}
						acked.Add(1)
						samples.Add(int64(b.Count * b.Steps))
						if progress != nil {
							progress.Add(1)
						}
						break
					}
					msg := fmt.Sprintf("HTTP %d", status)
					if e != nil {
						msg = e.Error()
					}
					if e = l.Append(Record{Kind: "FAIL", ID: b.ID, Attempt: attempt, Status: status, Error: msg}); e != nil {
						fatal(e)
						return
					}
					failed.Add(1)
					if o.RequireFirstACK && b.ID == 0 {
						// The sole worker cannot receive batch 1 until this attempt completes.
						// Return after syncing FAIL; the scheduler will drain and seal the ledger.
						cancel()
						return
					}
					if ctx.Err() != nil || (status >= 400 && status < 500 && status != 429) {
						break
					}
					if attempt <= o.Retries {
						timer := time.NewTimer(time.Duration(attempt) * 25 * time.Millisecond)
						select {
						case <-ctx.Done():
							if !timer.Stop() {
								<-timer.C
							}
						case <-timer.C:
						}
					}
					if ctx.Err() != nil {
						break
					}
				}
			}
		}(lanes[i])
	}
	var scheduled int64
scheduling:
	for id := uint64(0); o.Batches == 0 || id < o.Batches; id++ {
		if ctx.Err() != nil {
			break
		}
		if o.Rate > 0 {
			delay := time.Until(start.Add(time.Duration(float64(scheduled) / o.Rate * float64(time.Second))))
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					if !timer.Stop() {
						<-timer.C
					}
					break scheduling
				case <-timer.C:
				}
			}
		}
		b := c.Batch(id)
		// The same series always uses the same lane, preserving timestamp order.
		chunk := b.First / c.BatchSeries
		select {
		case <-ctx.Done():
			break scheduling
		case lanes[chunk%len(lanes)] <- b:
			scheduled += int64(b.Count * b.Steps)
		}
	}
	for _, ch := range lanes {
		close(ch)
	}
	wg.Wait()
	result = WriteStats{PreparedBatches: prepared.Load(), AckedBatches: acked.Load(), AckedSamples: samples.Load(), FailedAttempts: failed.Load(), Seconds: time.Since(start).Seconds()}
	select {
	case err = <-errCh:
		return result, err
	default:
	}
	if err = l.Append(Record{Kind: "SEAL"}); err != nil {
		return result, err
	}
	return result, nil
}
