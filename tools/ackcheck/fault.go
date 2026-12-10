// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

type Environment struct {
	At     string `json:"at"`
	Uptime string `json:"uptime"`
	NCPU   string `json:"hw_ncpu"`
	OS     string `json:"os"`
}

func environment() Environment {
	command := func(name string, args ...string) string {
		p, e := exec.Command(name, args...).CombinedOutput()
		if e != nil {
			return fmt.Sprintf("unavailable: %v: %s", e, p)
		}
		return strings.TrimSpace(string(p))
	}
	return Environment{time.Now().UTC().Format(time.RFC3339Nano), command("uptime"), command("sysctl", "-n", "hw.ncpu"), command("sw_vers")}
}

type process struct {
	cmd  *exec.Cmd
	done chan error
	log  *os.File
}

func startBackend(ctx context.Context, command string, args []string, health, logpath string) (*process, error) {
	// Refuse to mistake somebody else's already-running service for this child.
	client := newClient(time.Second)
	defer client.CloseIdleConnections()
	if resp, e := client.Get(health); e == nil {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("health URL already occupied: %s", health)
	}
	log, err := os.OpenFile(logpath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(command, args...)
	cmd.Stdout = log
	cmd.Stderr = log
	if err = cmd.Start(); err != nil {
		_ = log.Close()
		return nil, err
	}
	p := &process{cmd: cmd, done: make(chan error, 1), log: log}
	go func() { p.done <- cmd.Wait() }()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err = <-p.done:
			_ = log.Close()
			return nil, fmt.Errorf("backend exited during startup: %v", err)
		case <-ctx.Done():
			p.stop()
			return nil, ctx.Err()
		case <-deadline.C:
			p.stop()
			return nil, fmt.Errorf("backend readiness timeout")
		case <-tick.C:
			resp, e := client.Get(health)
			if e == nil {
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return p, nil
				}
			}
		}
	}
}

func (p *process) kill() error {
	if err := p.cmd.Process.Kill(); err != nil {
		return err
	}
	err := <-p.done
	_ = p.log.Close()
	exit, ok := err.(*exec.ExitError)
	if !ok {
		return fmt.Errorf("expected SIGKILL exit, got %v", err)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		return fmt.Errorf("unexpected exit status: %v", err)
	}
	return nil
}
func (p *process) stop() {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case <-p.done:
	case <-timer.C:
		_ = p.cmd.Process.Kill()
		<-p.done
	}
	_ = p.log.Close()
}

type FaultOptions struct {
	Command  string        `json:"backend_command"`
	Args     []string      `json:"backend_args"`
	Health   string        `json:"health_url"`
	Output   string        `json:"output_directory"`
	Cycles   int           `json:"cycles"`
	Seed     int64         `json:"fault_seed"`
	MinDelay time.Duration `json:"kill_min_ns"`
	MaxDelay time.Duration `json:"kill_max_ns"`
	Settle   time.Duration `json:"read_settle_ns"`
}
type CycleResult struct {
	Cycle        int          `json:"cycle"`
	Environment  Environment  `json:"environment"`
	PID          int          `json:"killed_pid"`
	DelayMS      float64      `json:"kill_delay_ms"`
	KilledAt     string       `json:"killed_at"`
	Ledger       string       `json:"ledger"`
	Writer       WriteStats   `json:"writer"`
	Verification VerifyResult `json:"verification_after_restart"`
}
type Counts struct {
	Acked          int64 `json:"acked_samples"`
	Missing        int64 `json:"missing_acked"`
	Wrong          int64 `json:"wrong"`
	Extra          int64 `json:"extra"`
	Unacked        int64 `json:"unacked_samples"`
	AllowedMissing int64 `json:"allowed_missing_unacked"`
	UnackedPresent int64 `json:"unacked_present"`
	Duplicates     int64 `json:"identical_duplicates"`
}

func (c *Counts) add(v VerifyResult) {
	c.Acked += v.AckedSamples
	c.Missing += v.Missing
	c.Wrong += v.Wrong
	c.Extra += v.Extra
	c.Unacked += v.UnackedSamples
	c.AllowedMissing += v.AllowedMissing
	c.UnackedPresent += v.UnackedPresent
	c.Duplicates += v.Duplicates
}

type FaultResult struct {
	Schema      string         `json:"schema"`
	Command     []string       `json:"command"`
	Environment Environment    `json:"environment"`
	Options     FaultOptions   `json:"options"`
	Workload    Config         `json:"workload"`
	Complete    bool           `json:"complete"`
	Error       string         `json:"error,omitempty"`
	Cycles      []CycleResult  `json:"cycles"`
	Final       []VerifyResult `json:"final_after_fresh_restart"`
	Totals      Counts         `json:"totals"`
	Seconds     float64        `json:"seconds"`
}

func saveJSON(path string, value any) error {
	p, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	p = append(p, '\n')
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(p); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	return err
}

func waitContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func runFault(ctx context.Context, c Config, w WriteOptions, r ReadAdapter, v VerifyOptions, o FaultOptions) (result FaultResult, err error) {
	result = FaultResult{Schema: "ackcheck-fault-v1", Command: os.Args, Environment: environment(), Options: o, Workload: c}
	started := time.Now()
	if o.Cycles < 1 || o.MinDelay <= 0 || o.MaxDelay < o.MinDelay || o.MaxDelay-o.MinDelay >= time.Hour || o.Settle < 0 {
		return result, fmt.Errorf("invalid fault options")
	}
	if err = os.Mkdir(o.Output, 0700); err != nil {
		return result, fmt.Errorf("output must be a new directory: %w", err)
	}
	defer func() {
		result.Seconds = time.Since(started).Seconds()
		if err != nil {
			result.Error = err.Error()
		}
		if e := saveJSON(filepath.Join(o.Output, "run.json"), result); err == nil {
			err = e
		}
	}()
	logpath := filepath.Join(o.Output, "backend.txt")
	p, err := startBackend(ctx, o.Command, o.Args, o.Health, logpath)
	if err != nil {
		return result, err
	}
	defer func() {
		if p != nil {
			p.stop()
		}
	}()
	rng := rand.New(rand.NewSource(o.Seed))
	client := newClient(w.Timeout)
	defer client.CloseIdleConnections()
	for i := 1; i <= o.Cycles; i++ {
		cycleConfig := c
		cycleConfig.Run = fmt.Sprintf("%s-c%02d", c.Run, i)
		ledger := filepath.Join(o.Output, fmt.Sprintf("cycle-%02d.ledger", i))
		cycleCtx, cancel := context.WithCancel(ctx)
		progress := &atomic.Int64{}
		type doneWrite struct {
			stats WriteStats
			err   error
		}
		done := make(chan doneWrite, 1)
		go func() {
			stats, e := writeWorkload(cycleCtx, cycleConfig, ledger, w, progress)
			done <- doneWrite{stats, e}
		}()
		// Establish an acknowledged workload, then kill at a seeded random time.
		readyDeadline := time.Now().Add(10 * time.Second)
		for progress.Load() == 0 {
			select {
			case d := <-done:
				cancel()
				return result, fmt.Errorf("writer ended before first ACK: %v", d.err)
			default:
			}
			if time.Now().After(readyDeadline) {
				cancel()
				<-done
				return result, fmt.Errorf("writer produced no ACK within startup deadline")
			}
			if err = waitContext(ctx, 5*time.Millisecond); err != nil {
				cancel()
				<-done
				return result, err
			}
		}
		delay := o.MinDelay + time.Duration(rng.Int63n(int64(o.MaxDelay-o.MinDelay)+1))
		if err = waitContext(ctx, delay); err != nil {
			cancel()
			<-done
			return result, err
		}
		select {
		case d := <-done:
			cancel()
			return result, fmt.Errorf("writer ended before SIGKILL: %v", d.err)
		default:
		}
		cycle := CycleResult{Cycle: i, Environment: environment(), PID: p.cmd.Process.Pid, DelayMS: float64(delay) / float64(time.Millisecond), Ledger: ledger}
		cycle.KilledAt = time.Now().UTC().Format(time.RFC3339Nano)
		killErr := p.kill()
		p = nil
		cancel()
		d := <-done
		cycle.Writer = d.stats
		if killErr != nil {
			return result, killErr
		}
		if d.err != nil {
			return result, d.err
		}
		p, err = startBackend(ctx, o.Command, o.Args, o.Health, logpath)
		if err != nil {
			return result, err
		}
		if err = waitContext(ctx, o.Settle); err != nil {
			return result, err
		}
		h, e := readLedger(ledger)
		if e != nil {
			return result, e
		}
		cycle.Verification, err = verify(ctx, h, r, client, v)
		if err != nil {
			return result, err
		}
		result.Cycles = append(result.Cycles, cycle)
		if err = saveJSON(filepath.Join(o.Output, fmt.Sprintf("cycle-%02d.json", i)), cycle); err != nil {
			return result, err
		}
		fmt.Fprintf(os.Stderr, "cycle %02d: acked=%d missing=%d wrong=%d extra=%d unacked=%d\n", i, cycle.Verification.AckedSamples, cycle.Verification.Missing, cycle.Verification.Wrong, cycle.Verification.Extra, cycle.Verification.UnackedSamples)
	}
	// Fresh query/storage process; recheck every historical ledger without replay.
	p.stop()
	p = nil
	p, err = startBackend(ctx, o.Command, o.Args, o.Health, logpath)
	if err != nil {
		return result, err
	}
	if err = waitContext(ctx, o.Settle); err != nil {
		return result, err
	}
	for _, cycle := range result.Cycles {
		h, e := readLedger(cycle.Ledger)
		if e != nil {
			return result, e
		}
		var vr VerifyResult
		vr, err = verify(ctx, h, r, client, v)
		if err != nil {
			return result, err
		}
		result.Final = append(result.Final, vr)
		result.Totals.add(vr)
	}
	result.Complete = true
	return result, nil
}
