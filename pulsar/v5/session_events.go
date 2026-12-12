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

import "sync"

// sessionEvents is the queue between the connection goroutines, which post the events of a
// scalable session, and the one goroutine that owns the session and handles them in order.
type sessionEvents[E any] struct {
	mu     sync.Mutex
	events []E           // guarded by mu
	wake   chan struct{} // capacity 1: signals that events are queued
}

func newSessionEvents[E any]() *sessionEvents[E] {
	return &sessionEvents[E]{wake: make(chan struct{}, 1)}
}

// post queues an event for the owning goroutine. It runs on a connection's goroutines, so it
// never blocks.
func (q *sessionEvents[E]) post(ev E) {
	q.mu.Lock()
	q.events = append(q.events, ev)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// take returns the queued events, oldest first, and empties the queue.
func (q *sessionEvents[E]) take() []E {
	q.mu.Lock()
	defer q.mu.Unlock()
	evs := q.events
	q.events = nil
	return evs
}

// isClosed reports whether ch is closed.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
