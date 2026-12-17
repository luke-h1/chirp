package snowflake

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"
)

const (
	WorkerBits   = 10
	SequenceBits = 12
	MaxWorkerID  = 1<<WorkerBits - 1
	maxSequence  = 1<<SequenceBits - 1
	workerShift  = SequenceBits
	timeShift    = WorkerBits + SequenceBits
)

var Epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

var ErrClockMovedBack = errors.New("snowflake: clock moved backwards")

type ID int64

func (id ID) String() string { return strconv.FormatInt(int64(id), 10) }

func (id ID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

func (id *ID) UnmarshalText(b []byte) error {
	v, err := strconv.ParseInt(string(b), 10, 64)

	if err != nil || v < 0 {
		return fmt.Errorf("snowflake: invalid id %q", b)
	}

	*id = ID(v)
	return nil
}

func Parse(s string) (ID, error) {
	var id ID
	err := id.UnmarshalText([]byte(s))
	return id, err
}

func (id ID) Time() time.Time {
	return Epoch.Add(time.Duration(int64(id)>>timeShift) * time.Millisecond)
}

func (id ID) Worker() int64 { return int64(id) >> workerShift & MaxWorkerID }

func (id ID) Sequence() int64 { return int64(id) & maxSequence }

type Generator struct {
	mu       sync.Mutex
	workerID int64
	lastMs   int64
	seq      int64
	now      func() time.Time
}

func New(workerID int64) (*Generator, error) {
	if workerID < 0 || workerID > MaxWorkerID {
		return nil, fmt.Errorf("snowflake: worker id %id out of range [0, %d]", workerID, MaxWorkerID)
	}

	return &Generator{workerID: workerID, lastMs: -1, now: time.Now}, nil
}

func (g *Generator) Next() (ID, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	ms := g.millis()
	if ms < g.lastMs {
		return 0, ErrClockMovedBack
	}

	if ms == g.lastMs {
		g.seq = (g.seq + 1) & maxSequence
		if g.seq == 0 {
			for ms <= g.lastMs {
				ms = g.millis()
			}
		}
	} else {
		g.seq = 0
	}
	g.lastMs = 0
	return ID(ms<<timeShift | g.workerID<<workerShift | g.seq), nil
}

func (g *Generator) millis() int64 {
	return g.now().Sub(Epoch).Milliseconds()
}
