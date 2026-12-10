// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

type flags struct {
	c                                                        Config
	w                                                        WriteOptions
	v                                                        VerifyOptions
	f                                                        FaultOptions
	base, reader, readURL, ledger, labels, headersFile, args string
}

func parseFlags(command string, argv []string) (flags, error) {
	var p flags
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.StringVar(&p.base, "url", "http://127.0.0.1:8428", "backend base URL (single-node or cluster query prefix)")
	fs.StringVar(&p.w.URL, "write-url", "", "full remote-write URL; defaults to URL/api/v1/write")
	fs.StringVar(&p.reader, "reader", "export", "raw read adapter: export or range-vector (never resampling query_range)")
	fs.StringVar(&p.readURL, "read-url", "", "full raw read URL; defaults to URL/api/v1/export or URL/api/v1/query")
	fs.StringVar(&p.headersFile, "headers-file", "", "JSON object of HTTP headers (e.g. authorization); contents excluded from reports")
	fs.StringVar(&p.ledger, "ledger", "", "ledger path (new file for write; sealed file for verify)")
	fs.StringVar(&p.c.Run, "run", fmt.Sprintf("ackcheck-%d", time.Now().UnixNano()), "unique run label")
	fs.Uint64Var(&p.c.Seed, "seed", 1, "deterministic sample seed")
	fs.IntVar(&p.c.Series, "series", 256, "number of deterministic series")
	fs.IntVar(&p.c.BatchSeries, "batch-series", 128, "series per remote-write batch")
	fs.IntVar(&p.c.Steps, "steps", 1, "timestamps per series in each batch")
	interval := fs.Duration("interval", time.Second, "logical sample interval, integer milliseconds")
	fs.Int64Var(&p.c.StartMS, "start-ms", time.Now().Add(-time.Hour).Truncate(time.Second).UnixMilli(), "first sample timestamp (inside backend retention)")
	fs.StringVar(&p.labels, "labels", `{"tenant":"0","writer":"0"}`, "extra labels as a JSON object (not per-batch labels)")
	fs.Float64Var(&p.w.Rate, "rate", 20000, "aggregate target samples/second; zero means unlimited")
	fs.IntVar(&p.w.Concurrency, "concurrency", 4, "writer lanes; series stay on one lane")
	fs.IntVar(&p.w.Retries, "retries", 2, "additional attempts of identical failed payloads")
	fs.DurationVar(&p.w.Timeout, "timeout", 5*time.Second, "timeout for each HTTP request")
	fs.DurationVar(&p.w.Duration, "duration", 0, "writer duration; drains in-flight requests on expiry")
	fs.Uint64Var(&p.w.Batches, "batches", 0, "maximum generated batches; zero means no count limit")
	window := fs.Duration("window", 5*time.Minute, "bounded raw read/hash window")
	fs.IntVar(&p.v.MaxSamples, "max-window-samples", 1000000, "memory guard per window; exceed => incomplete, never pass")
	if command == "write" {
		fs.BoolVar(&p.w.RequireFirstACK, "require-first-ack", false, "stop after an unconfirmed first batch; requires one lane, no retries and HTTP 204")
	}
	if command == "verify" {
		fs.Int64Var(&p.v.RequireAckedSamples, "require-acked-samples", 0, "minimum distinct ACKed samples required from the sealed ledger")
	}
	fs.IntVar(&p.v.Details, "details", 10, "maximum exact mismatch examples in JSON")
	fs.StringVar(&p.f.Command, "backend", "", "backend executable (fault mode; no shell)")
	fs.StringVar(&p.args, "backend-args", "[]", "backend arguments as JSON array; use a private disposable data path")
	fs.StringVar(&p.f.Health, "health-url", "", "backend readiness URL; defaults to URL/health")
	fs.StringVar(&p.f.Output, "output", "", "new output directory for fault artifacts")
	fs.IntVar(&p.f.Cycles, "cycles", 20, "SIGKILL/restart/verify cycles")
	fs.Int64Var(&p.f.Seed, "fault-seed", 1, "seed for random kill timings")
	fs.DurationVar(&p.f.MinDelay, "kill-min", 200*time.Millisecond, "minimum active writing time before SIGKILL")
	fs.DurationVar(&p.f.MaxDelay, "kill-max", 900*time.Millisecond, "maximum active writing time before SIGKILL")
	fs.DurationVar(&p.f.Settle, "settle", 250*time.Millisecond, "read visibility grace AFTER restart (no wait before kill)")
	if err := fs.Parse(argv); err != nil {
		return p, err
	}
	if fs.NArg() != 0 {
		return p, fmt.Errorf("unexpected positional arguments")
	}
	if *interval <= 0 || *interval%time.Millisecond != 0 || *window <= 0 || *window%time.Millisecond != 0 {
		return p, fmt.Errorf("interval/window must be positive integer milliseconds")
	}
	p.c.Generator = generatorVersion
	p.c.IntervalMS = interval.Milliseconds()
	p.v.WindowMS = window.Milliseconds()
	if err := json.Unmarshal([]byte(p.labels), &p.c.Labels); err != nil {
		return p, err
	}
	if err := json.Unmarshal([]byte(p.args), &p.f.Args); err != nil {
		return p, err
	}
	if p.headersFile != "" {
		b, err := os.ReadFile(p.headersFile)
		if err != nil {
			return p, err
		}
		if err = json.Unmarshal(b, &p.w.Headers); err != nil {
			return p, err
		}
	}
	if p.w.URL == "" {
		p.w.URL = strings.TrimRight(p.base, "/") + "/api/v1/write"
	}
	if p.readURL == "" {
		p.readURL = readKindURL(p.base, p.reader)
	}
	if p.f.Health == "" {
		p.f.Health = strings.TrimRight(p.base, "/") + "/health"
	}
	for _, s := range []string{p.w.URL, p.readURL, p.f.Health} {
		u, e := url.Parse(s)
		if e != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return p, fmt.Errorf("invalid HTTP URL %q", s)
		}
	}
	if p.reader != "export" && p.reader != "range-vector" {
		return p, fmt.Errorf("reader must be export or range-vector; query_range conceals raw gaps")
	}
	return p, nil
}

func execute(ctx context.Context, argv []string) (any, int, error) {
	if len(argv) == 0 {
		return nil, 1, fmt.Errorf("usage: ackcheck {write|verify|fault} [flags]")
	}
	p, err := parseFlags(argv[0], argv[1:])
	if err != nil {
		return nil, 1, err
	}
	reader := HTTPReader{URL: p.readURL, Kind: p.reader, Headers: p.w.Headers}
	switch argv[0] {
	case "write":
		if p.ledger == "" || (p.w.Duration <= 0 && p.w.Batches == 0) {
			return nil, 1, fmt.Errorf("write requires --ledger and --duration or --batches")
		}
		stats, e := writeWorkload(ctx, p.c, p.ledger, p.w, nil)
		code := 0
		if p.w.RequireFirstACK && stats.AckedBatches == 0 {
			code = 2
		}
		return struct {
			Environment Environment `json:"environment"`
			Writer      WriteStats  `json:"writer"`
		}{environment(), stats}, code, e
	case "verify":
		if p.ledger == "" {
			return nil, 1, fmt.Errorf("verify requires --ledger")
		}
		h, e := readLedger(p.ledger)
		if e != nil {
			return nil, 1, e
		}
		client := newClient(p.w.Timeout)
		defer client.CloseIdleConnections()
		result, e := verify(ctx, h, reader, client, p.v)
		code := 0
		if !result.Passed {
			code = 2
		}
		return result, code, e
	case "fault":
		if p.f.Command == "" || p.f.Output == "" {
			return nil, 1, fmt.Errorf("fault requires --backend and --output")
		}
		if p.w.Duration != 0 || p.w.Batches != 0 {
			return nil, 1, fmt.Errorf("fault controls writer lifetime; omit --duration and --batches")
		}
		result, e := runFault(ctx, p.c, p.w, reader, p.v, p.f)
		code := 0
		if result.Totals.Missing+result.Totals.Wrong+result.Totals.Extra > 0 {
			code = 2
		}
		return result, code, e
	default:
		return nil, 1, fmt.Errorf("unknown subcommand %q", argv[0])
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	result, code, err := execute(ctx, os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if result != nil {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		if err = encoder.Encode(result); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	os.Exit(code)
}
