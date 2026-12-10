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
	"sync/atomic"

	"github.com/apache/pulsar-client-go/pulsar/internal"
)

// perMessageOverheadBytes is the memory reserved for a send beyond its payload, for the message's
// bookkeeping. It matches Java's per-message overhead.
const perMessageOverheadBytes = 1024

// sendMemory is the memory a send holds in the client's limiter: its payload plus the overhead,
// from its admission until it completes, by acknowledgement, failure or timeout, wherever the send
// is meanwhile. The segment producers neither reserve nor release memory (their memory is admitted
// upstream), so a send that a segment producer drops without calling back, as v4 drops the batched
// messages of a producer that closes itself, holds its memory until the dispatcher reclaims and
// completes it. Likewise, a send that completes while a segment producer has it, as when it times
// out, holds its memory until the producer answers it, or is closed and its sends are reclaimed:
// the producer may still hold the message, and retry it once it reconnects. release is safe for
// concurrent use.
type sendMemory struct {
	lim      internal.MemoryLimitController
	size     int64
	released atomic.Bool
}

// admitSend reserves memory for a send of payloadSize bytes. When the limiter is full it fails
// with ErrMemoryBufferFull, or, with block, waits until memory is released or ctx ends, in which
// case it returns the ctx error.
func admitSend(ctx context.Context, lim internal.MemoryLimitController, payloadSize int,
	block bool) (*sendMemory, error) {
	size := int64(payloadSize) + perMessageOverheadBytes
	if !lim.TryReserveMemory(size) {
		if !block {
			return nil, newError(CategoryMemoryBufferFull, "the producer memory buffer is full", nil)
		}
		if !lim.ReserveMemory(ctx, size) {
			return nil, ctx.Err()
		}
	}
	return &sendMemory{lim: lim, size: size}, nil
}

// release releases the memory of the send, when the send completes. Only the first call releases
// it.
func (m *sendMemory) release() {
	if m.released.CompareAndSwap(false, true) {
		m.lim.ReleaseMemory(m.size)
	}
}
