package backend

import (
	"sync"
	"time"

	"github.com/xunterr/aracno/pkg/clock"
	"github.com/xunterr/aracno/pkg/storage"
)

type ScheduleRecord struct {
	Version clock.Vector
	Table   string
	PartKey []byte
	Key     []byte
}

type RecordScheduler interface {
	Discover(r ScheduleRecord)
	Next() ScheduleRecord
}

type TimedScheduler struct {
	after time.Duration
	mu    sync.Mutex
	pq    *storage.PriorityQueue[ScheduleRecord]
}

func NewTimedScheduler(after time.Duration) *TimedScheduler {
	return &TimedScheduler{
		after: after,
		pq:    storage.NewPriorityQueue[ScheduleRecord](),
	}
}

func (ts *TimedScheduler) Discover(r ScheduleRecord) {
	t := time.Now()
	ts.mu.Lock()
	defer ts.mu.Unlock()

	at := t.Add(ts.after).UnixMilli()
	ts.pq.Push(r, at)
}

func (ts *TimedScheduler) Next() ScheduleRecord {
	ts.mu.Lock()
	r, atMilli, _ := ts.pq.Pop()
	ts.mu.Unlock()

	at := time.UnixMilli(atMilli)
	<-time.After(time.Until(at))
	return r
}
