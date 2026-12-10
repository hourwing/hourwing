// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"time"
)

// Every record: uint32 byte length | JSON (including sequence) | SHA256(JSON).
// No tail repair: observer loss or an unsealed ledger makes a run incomplete.
type Record struct {
	Seq     uint64  `json:"seq"`
	Kind    string  `json:"kind"`
	At      string  `json:"at"`
	Config  *Config `json:"config,omitempty"`
	Batch   *Batch  `json:"batch,omitempty"`
	ID      uint64  `json:"id,omitempty"`
	Attempt int     `json:"attempt,omitempty"`
	Status  int     `json:"status,omitempty"`
	Error   string  `json:"error,omitempty"`
}

type Ledger struct {
	mu       sync.Mutex
	f        *os.File
	seq      uint64
	poisoned error
}

func createLedger(path string, c Config) (*Ledger, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	l := &Ledger{f: f}
	d, err := os.Open(filepath.Dir(path))
	if err == nil {
		err = d.Sync()
		_ = d.Close()
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if err = l.Append(Record{Kind: "CONFIG", Config: &c}); err != nil {
		_ = f.Close()
		return nil, err
	}
	return l, nil
}

func (l *Ledger) Append(r Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.poisoned != nil {
		return l.poisoned
	}
	l.seq++
	r.Seq = l.seq
	r.At = time.Now().UTC().Format(time.RFC3339Nano)
	p, err := json.Marshal(r)
	if err == nil {
		frame := binary.LittleEndian.AppendUint32(nil, uint32(len(p)))
		frame = append(frame, p...)
		sum := sha256.Sum256(p)
		frame = append(frame, sum[:]...)
		var n int
		n, err = l.f.Write(frame)
		if err == nil && n != len(frame) {
			err = io.ErrShortWrite
		}
		if err == nil {
			err = l.f.Sync()
		}
	}
	if err != nil {
		l.poisoned = fmt.Errorf("observer ledger failed; run incomplete: %w", err)
	}
	return l.poisoned
}

func (l *Ledger) Close() error { return l.f.Close() }

type History struct {
	Config   Config
	Batches  map[uint64]Batch
	Ack      map[uint64]bool
	Attempts int
	Failures int
}

func readLedger(path string) (History, error) {
	h := History{Batches: map[uint64]Batch{}, Ack: map[uint64]bool{}}
	f, err := os.Open(path)
	if err != nil {
		return h, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	var seq uint64
	sealed := false
	seenConfig := false
	for {
		var size [4]byte
		_, err = io.ReadFull(r, size[:])
		if err == io.EOF {
			break
		}
		if err != nil {
			return h, fmt.Errorf("torn ledger length: %w", err)
		}
		n := binary.LittleEndian.Uint32(size[:])
		if n == 0 || n > 64<<20 {
			return h, fmt.Errorf("invalid ledger frame size %d", n)
		}
		p := make([]byte, int(n)+32)
		if _, err = io.ReadFull(r, p); err != nil {
			return h, fmt.Errorf("torn ledger frame: %w", err)
		}
		sum := sha256.Sum256(p[:n])
		if !bytes.Equal(sum[:], p[n:]) {
			return h, fmt.Errorf("ledger checksum mismatch")
		}
		var rec Record
		if err = json.Unmarshal(p[:n], &rec); err != nil {
			return h, err
		}
		seq++
		if sealed || rec.Seq != seq {
			return h, fmt.Errorf("ledger sequence or seal violation at %d", seq)
		}
		switch rec.Kind {
		case "CONFIG":
			if seq != 1 || rec.Config == nil {
				return h, fmt.Errorf("invalid CONFIG")
			}
			h.Config = *rec.Config
			seenConfig = true
			if err = h.Config.Validate(); err != nil {
				return h, err
			}
		case "PREPARE":
			if !seenConfig || rec.Batch == nil {
				return h, fmt.Errorf("invalid PREPARE")
			}
			b := *rec.Batch
			if _, ok := h.Batches[b.ID]; ok {
				return h, fmt.Errorf("duplicate PREPARE")
			}
			chunks := uint64((h.Config.Series + h.Config.BatchSeries - 1) / h.Config.BatchSeries)
			maxStep := (math.MaxInt64 - h.Config.StartMS) / h.Config.IntervalMS
			if b.ID/chunks > uint64(maxStep/int64(h.Config.Steps)-1) || !reflect.DeepEqual(b, h.Config.Batch(b.ID)) {
				return h, fmt.Errorf("payload/hash mapping mismatch for batch %d", b.ID)
			}
			h.Batches[b.ID] = b
		case "ACK", "FAIL":
			if _, ok := h.Batches[rec.ID]; !ok || rec.Attempt <= 0 {
				return h, fmt.Errorf("outcome without PREPARE/attempt")
			}
			if h.Ack[rec.ID] {
				return h, fmt.Errorf("outcome after ACK")
			}
			h.Attempts++
			if rec.Kind == "ACK" {
				if rec.Status < 200 || rec.Status >= 300 {
					return h, fmt.Errorf("invalid ACK status")
				}
				h.Ack[rec.ID] = true
			} else {
				h.Failures++
			}
		case "SEAL":
			sealed = true
		default:
			return h, fmt.Errorf("unknown ledger record %q", rec.Kind)
		}
	}
	if !seenConfig || !sealed {
		return h, fmt.Errorf("observer ledger not sealed; acknowledgement observation may be incomplete")
	}
	return h, nil
}
