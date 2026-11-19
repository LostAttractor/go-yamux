package yamux

import (
	"sync"

	pool "github.com/libp2p/go-buffer-pool"
)

const sendQueueSlots = 64

type queuedFrame struct {
	frame []byte
	slot  bool
}

// FINs and RSTs share the FIFO with data but do not take its 64 slots.
// Each stream can add at most two such frames. A new stream first admits
// a SYN through the same FIFO, so it cannot grow the backlog ahead of them.
type sendQueue struct {
	mu     sync.Mutex
	frames []queuedFrame
	head   int
	closed bool
	wake   chan struct{}
	slots  chan struct{}
}

func newSendQueue() sendQueue {
	return sendQueue{wake: make(chan struct{}, 1), slots: make(chan struct{}, sendQueueSlots)}
}

func (q *sendQueue) push(hdr header, body []byte, slot bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	buf := pool.Get(headerSize + len(body))
	copy(buf, hdr[:])
	copy(buf[headerSize:], body)
	q.frames = append(q.frames, queuedFrame{frame: buf, slot: slot})
	asyncNotify(q.wake)
	return true
}

func (q *sendQueue) pop() []byte {
	q.mu.Lock()
	f := q.frames[q.head]
	q.frames[q.head] = queuedFrame{}
	q.head++
	switch {
	case q.head == len(q.frames):
		q.frames, q.head = q.frames[:0], 0
	case q.head >= sendQueueSlots && q.head >= len(q.frames)/2:
		n := copy(q.frames, q.frames[q.head:])
		clear(q.frames[n:])
		q.frames, q.head = q.frames[:n], 0
	}
	if q.head < len(q.frames) {
		asyncNotify(q.wake)
	}
	q.mu.Unlock()
	if f.slot {
		<-q.slots
	}
	return f.frame
}

func (q *sendQueue) stop() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	for _, f := range q.frames[q.head:] {
		pool.Put(f.frame)
	}
	q.frames, q.head = nil, 0
}
