// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package pulsarv5

import (
	"context"
	"sync"

	"github.com/apache/pulsar-client-go/pulsar/internal"
)

// receiveQueue is a bounded, FIFO, concurrency-safe queue of messages. push
// blocks while the queue is full, which applies backpressure to segment
// readers.
type receiveQueue[T any] struct {
	mu       sync.Mutex
	items    []*Message[T]
	capacity int
	closed   bool
	// changed is closed and replaced on every state change to wake all waiters.
	changed chan struct{}
	// lim, when set, is the client's memory limit. Each message in the queue holds its payload
	// size in it, as the consumers of the segments count a message, from its push until it is
	// taken or the queue closes. A push never waits for memory.
	lim internal.MemoryLimitController
}

func newReceiveQueue[T any](capacity int, lim internal.MemoryLimitController) *receiveQueue[T] {
	if capacity < 1 {
		capacity = 1
	}
	return &receiveQueue[T]{capacity: capacity, changed: make(chan struct{}), lim: lim}
}

// signalLocked wakes every waiter. The caller holds q.mu.
func (q *receiveQueue[T]) signalLocked() {
	close(q.changed)
	q.changed = make(chan struct{})
}

func (q *receiveQueue[T]) push(ctx context.Context, m *Message[T]) error {
	_, err := q.pushWith(ctx, func() *Message[T] { return m })
	return err
}

// pushWith waits until the queue has room, then calls build with q.mu held and enqueues the
// message that build returns, so that build sees the queue's order. It reports whether it
// enqueued a message: a nil one from build enqueues nothing. It fails with ctx's error, without
// calling build, if ctx ends while it waits, and with ErrAlreadyClosed once the queue is closed.
// build must not take q.mu.
func (q *receiveQueue[T]) pushWith(ctx context.Context, build func() *Message[T]) (bool, error) {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return false, ErrAlreadyClosed
		}
		if len(q.items) < q.capacity {
			m := build()
			if m == nil {
				q.mu.Unlock()
				return false, nil
			}
			if q.lim != nil {
				q.lim.ForceReserveMemory(int64(m.Size()))
			}
			q.items = append(q.items, m)
			q.signalLocked()
			q.mu.Unlock()
			return true, nil
		}
		wait := q.changed
		q.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (q *receiveQueue[T]) pop(ctx context.Context) (*Message[T], error) {
	b, err := q.popBatch(ctx, 1)
	if err != nil {
		return nil, err
	}
	return b[0], nil
}

// popBatch waits for at least one message, then returns up to limit messages
// that are already queued.
func (q *receiveQueue[T]) popBatch(ctx context.Context, limit int) ([]*Message[T], error) {
	if limit <= 0 {
		return nil, ErrInvalidConfiguration
	}
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return nil, ErrAlreadyClosed
		}
		if n := len(q.items); n > 0 {
			if n > limit {
				n = limit
			}
			out := make([]*Message[T], n)
			copy(out, q.items[:n])
			clear(q.items[:n])
			q.items = q.items[n:]
			q.signalLocked()
			q.mu.Unlock()
			q.release(out)
			return out, nil
		}
		wait := q.changed
		q.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// close wakes every blocked push, pop and popBatch with ErrAlreadyClosed, and drops the queued
// messages.
func (q *receiveQueue[T]) close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	dropped := q.items
	q.items = nil
	q.signalLocked()
	q.mu.Unlock()
	q.release(dropped)
}

// release releases the memory of ms, which have left the queue.
func (q *receiveQueue[T]) release(ms []*Message[T]) {
	if q.lim == nil {
		return
	}
	var size int64
	for _, m := range ms {
		size += int64(m.Size())
	}
	if size > 0 {
		q.lim.ReleaseMemory(size)
	}
}
