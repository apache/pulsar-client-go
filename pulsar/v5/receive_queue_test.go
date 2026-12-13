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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar/internal"
)

func qmsg(b byte) *Message[[]byte] {
	return newMessage[[]byte](&fakeV4Message{payload: []byte{b}}, MessageID{}, "t", BytesSchema(), nil)
}

func TestReceiveQueueFIFOAndBackpressure(t *testing.T) {
	q := newReceiveQueue[[]byte](2, nil)
	ctx := context.Background()
	require.NoError(t, q.push(ctx, qmsg(1)))
	require.NoError(t, q.push(ctx, qmsg(2)))

	pushed := make(chan error, 1)
	go func() { pushed <- q.push(ctx, qmsg(3)) }()
	select {
	case <-pushed:
		t.Fatal("push should block while the queue is full")
	case <-time.After(100 * time.Millisecond):
	}

	m, err := q.pop(ctx)
	require.NoError(t, err)
	assert.Equal(t, []byte{1}, m.Payload())
	require.NoError(t, <-pushed)
	for _, want := range []byte{2, 3} {
		m, err = q.pop(ctx)
		require.NoError(t, err)
		assert.Equal(t, []byte{want}, m.Payload())
	}
}

func TestReceiveQueuePopBatch(t *testing.T) {
	q := newReceiveQueue[[]byte](10, nil)
	ctx := context.Background()
	for i := byte(0); i < 5; i++ {
		require.NoError(t, q.push(ctx, qmsg(i)))
	}
	b, err := q.popBatch(ctx, 3)
	require.NoError(t, err)
	assert.Len(t, b, 3)
	assert.Equal(t, []byte{0}, b[0].Payload())
	b, err = q.popBatch(ctx, 10)
	require.NoError(t, err)
	assert.Len(t, b, 2)

	require.NoError(t, q.push(ctx, qmsg(9)))
	b, err = q.popBatch(ctx, 4)
	require.NoError(t, err)
	assert.Len(t, b, 1)

	got := make(chan []*Message[[]byte], 1)
	go func() {
		r, _ := q.popBatch(ctx, 4)
		got <- r
	}()
	select {
	case <-got:
		t.Fatal("popBatch should wait on an empty queue")
	case <-time.After(100 * time.Millisecond):
	}
	require.NoError(t, q.push(ctx, qmsg(7)))
	assert.Len(t, <-got, 1)

	_, err = q.popBatch(ctx, 0)
	assert.ErrorIs(t, err, ErrInvalidConfiguration)
}

// sizedMsg returns a message whose payload is n bytes.
func sizedMsg(n int) *Message[[]byte] {
	return newMessage[[]byte](&fakeV4Message{payload: make([]byte, n)}, MessageID{}, "t", BytesSchema(), nil)
}

// TestReceiveQueueChargesClientMemory covers the memory of the queued messages: each message
// that enters the queue charges its payload size to the client's memory limit, until it is taken
// or the queue closes. A push that fails charges nothing.
func TestReceiveQueueChargesClientMemory(t *testing.T) {
	for _, limit := range []int64{1 << 20, 100, -1} { // a limit, one that the messages exceed, none
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			lim := internal.NewMemoryLimitController(limit, 0.95)
			q := newReceiveQueue[[]byte](3, lim)
			ctx := context.Background()
			for _, n := range []int{100, 200, 300} {
				require.NoError(t, q.push(ctx, sizedMsg(n)), "a push never waits for memory")
			}
			assert.EqualValues(t, 600, lim.CurrentUsage())

			// A push that its ctx ends, while the queue is full, charges nothing.
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			assert.ErrorIs(t, q.push(cancelled, sizedMsg(1000)), context.Canceled)
			assert.EqualValues(t, 600, lim.CurrentUsage())

			_, err := q.pop(ctx)
			require.NoError(t, err)
			assert.EqualValues(t, 500, lim.CurrentUsage(), "a message taken releases its memory")
			require.NoError(t, q.push(ctx, sizedMsg(400)))
			b, err := q.popBatch(ctx, 2)
			require.NoError(t, err)
			require.Len(t, b, 2)
			assert.EqualValues(t, 400, lim.CurrentUsage(), "the messages taken in a batch release theirs")

			q.close()
			assert.Zero(t, lim.CurrentUsage(), "close releases the memory of the messages it drops")
			assert.ErrorIs(t, q.push(ctx, sizedMsg(50)), ErrAlreadyClosed)
			assert.Zero(t, lim.CurrentUsage(), "a push after close charges nothing")
			q.close()
			assert.Zero(t, lim.CurrentUsage(), "a second close releases nothing")
		})
	}
}

func TestReceiveQueueCloseAndContext(t *testing.T) {
	q := newReceiveQueue[[]byte](1, nil)
	errc := make(chan error, 3)
	go func() { _, err := q.pop(context.Background()); errc <- err }()
	go func() { _, err := q.popBatch(context.Background(), 2); errc <- err }()
	time.Sleep(50 * time.Millisecond)
	q.close()
	for i := 0; i < 2; i++ {
		assert.ErrorIs(t, <-errc, ErrAlreadyClosed)
	}
	assert.ErrorIs(t, q.push(context.Background(), qmsg(1)), ErrAlreadyClosed)

	// A blocked push is woken by close.
	q2 := newReceiveQueue[[]byte](1, nil)
	require.NoError(t, q2.push(context.Background(), qmsg(1)))
	go func() { errc <- q2.push(context.Background(), qmsg(2)) }()
	time.Sleep(50 * time.Millisecond)
	q2.close()
	assert.ErrorIs(t, <-errc, ErrAlreadyClosed)

	// Context cancellation keeps queued messages intact and ordered.
	q3 := newReceiveQueue[[]byte](2, nil)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	_, err := q3.pop(ctx)
	assert.ErrorIs(t, err, context.Canceled)

	require.NoError(t, q3.push(context.Background(), qmsg(1)))
	require.NoError(t, q3.push(context.Background(), qmsg(2)))
	pctx, pcancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); pcancel() }()
	assert.ErrorIs(t, q3.push(pctx, qmsg(3)), context.Canceled)
	for _, want := range []byte{1, 2} {
		m, err := q3.pop(context.Background())
		require.NoError(t, err)
		assert.Equal(t, []byte{want}, m.Payload())
	}
}

func TestReceiveQueuePushWith(t *testing.T) {
	ctx := context.Background()
	q := newReceiveQueue[[]byte](1, nil)

	ok, err := q.pushWith(ctx, func() *Message[[]byte] { return nil })
	require.NoError(t, err)
	assert.False(t, ok, "a nil message is not queued")
	ok, err = q.pushWith(ctx, func() *Message[[]byte] { return qmsg(1) })
	require.NoError(t, err)
	assert.True(t, ok)

	// The queue is full: pushWith waits for room before it builds the message.
	built := make(chan struct{})
	pushed := make(chan error, 1)
	go func() {
		_, err := q.pushWith(ctx, func() *Message[[]byte] { close(built); return qmsg(2) })
		pushed <- err
	}()
	select {
	case <-built:
		t.Fatal("pushWith built a message while the queue was full")
	case <-time.After(100 * time.Millisecond):
	}
	m, err := q.pop(ctx)
	require.NoError(t, err)
	assert.Equal(t, []byte{1}, m.Payload(), "the nil message was not queued")
	require.NoError(t, <-pushed)
	m, err = q.pop(ctx)
	require.NoError(t, err)
	assert.Equal(t, []byte{2}, m.Payload())

	// A ctx that ends while pushWith waits fails it without building the message.
	require.NoError(t, q.push(ctx, qmsg(3)))
	cctx, cancel := context.WithCancel(ctx)
	time.AfterFunc(50*time.Millisecond, cancel)
	called := false
	ok, err = q.pushWith(cctx, func() *Message[[]byte] { called = true; return qmsg(4) })
	assert.ErrorIs(t, err, context.Canceled)
	assert.False(t, ok)
	assert.False(t, called)

	// A closed queue fails pushWith, also one that waits.
	go func() {
		_, err := q.pushWith(ctx, func() *Message[[]byte] { return qmsg(5) })
		pushed <- err
	}()
	time.Sleep(50 * time.Millisecond)
	q.close()
	assert.ErrorIs(t, <-pushed, ErrAlreadyClosed)
	ok, err = q.pushWith(ctx, func() *Message[[]byte] { called = true; return qmsg(6) })
	assert.ErrorIs(t, err, ErrAlreadyClosed)
	assert.False(t, ok)
	assert.False(t, called)
}
