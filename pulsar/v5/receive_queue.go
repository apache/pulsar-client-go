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
}

func newReceiveQueue[T any](capacity int) *receiveQueue[T] {
	if capacity < 1 {
		capacity = 1
	}
	return &receiveQueue[T]{capacity: capacity, changed: make(chan struct{})}
}

// signalLocked wakes every waiter. The caller holds q.mu.
func (q *receiveQueue[T]) signalLocked() {
	close(q.changed)
	q.changed = make(chan struct{})
}

func (q *receiveQueue[T]) push(ctx context.Context, m *Message[T]) error {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return ErrAlreadyClosed
		}
		if len(q.items) < q.capacity {
			q.items = append(q.items, m)
			q.signalLocked()
			q.mu.Unlock()
			return nil
		}
		wait := q.changed
		q.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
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

// close wakes every blocked push, pop and popBatch with ErrAlreadyClosed.
func (q *receiveQueue[T]) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	q.signalLocked()
}
