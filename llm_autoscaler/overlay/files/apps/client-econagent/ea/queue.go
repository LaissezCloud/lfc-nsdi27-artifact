package ea

import (
	"strings"
	"sync"
	"time"
)

type queued struct {
	node      NodeSpec
	arrivedAt time.Time
}

// safeQueue is an unbounded, non-lossy queue.
type safeQueue struct {
	mu   sync.Mutex
	cond *sync.Cond
	data []queued
}

func newQueue() *safeQueue {
	q := &safeQueue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *safeQueue) push(v queued) {
	q.mu.Lock()
	q.data = append(q.data, v)
	q.cond.Signal()
	q.mu.Unlock()
}

func (q *safeQueue) checkNpush(v queued) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, e := range q.data {
		if strings.Contains(v.node.NodeType, "_") && v.node.NodeType == e.node.NodeType {
			return
		}
	}
	q.data = append(q.data, v)
	q.cond.Signal()
}

// popAll returns all currently queued items (if any), non-blocking.
func (q *safeQueue) popAll() (out []queued) {
	q.mu.Lock()
	if len(q.data) > 0 {
		out = q.data
		q.data = nil
	}
	q.mu.Unlock()
	return
}
