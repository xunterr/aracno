package frontier

import (
	"errors"

	"github.com/xunterr/aracno/pkg/storage"
)

var (
	ErrInactive error = errors.New("frontier: queue inactive")
)

type Url struct {
	Url    string
	Weight uint32
}

type FrontierQueue struct {
	queue         storage.Queue[Url]
	isActive      bool
	sessionBudget uint64
	err           error
}

func NewFrontierQueue(from storage.Queue[Url], isActive bool, sessionBudget uint64) *FrontierQueue {
	return &FrontierQueue{
		queue:         from,
		isActive:      isActive,
		sessionBudget: sessionBudget,
	}
}

func (q *FrontierQueue) Enqueue(value Url) error {
	return q.queue.Push(value)
}

func (q *FrontierQueue) Err() error {
	return q.err
}

func (q *FrontierQueue) Dequeue() (Url, error) {
	if !q.isActive {
		return Url{}, ErrInactive
	}

	url, err := q.queue.Pop()

	if err != nil {
		q.isActive = false
		return Url{}, err
	}

	if q.sessionBudget < uint64(url.Weight) {
		q.sessionBudget = 0
	} else {
		q.sessionBudget -= uint64(url.Weight)
	}

	if q.sessionBudget == 0 {
		q.isActive = false
	}

	return url, nil
}

func (q *FrontierQueue) IsEmpty() bool {
	return q.queue.Len() == 0
}

func (q *FrontierQueue) IsActive() bool {
	return q.isActive
}

func (q *FrontierQueue) Reset(sessionBudget uint64) {
	q.isActive = true
	q.sessionBudget = sessionBudget
}
