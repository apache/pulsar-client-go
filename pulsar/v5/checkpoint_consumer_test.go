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
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

const checkpointTestTopic = "topic://public/default/t"

func TestCheckpointOptions(t *testing.T) {
	c := newFakeQueueClient()
	valid := CheckpointConsumerOptions{Topic: checkpointTestTopic}
	tests := []struct {
		name   string
		client *Client
		schema *Schema[string]
		opts   CheckpointConsumerOptions
	}{
		{name: "nil client", schema: StringSchema(), opts: valid},
		{name: "empty topic", client: c, schema: StringSchema()},
		{name: "nil schema", client: c, opts: valid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.ErrorIs(t, validateCheckpointOptions(tt.client, tt.schema, tt.opts), ErrInvalidConfiguration)
			cc, err := NewCheckpointConsumer(testContext(t), tt.client, tt.schema, tt.opts)
			assert.Nil(t, cc)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
		})
	}
	assert.NoError(t, validateCheckpointOptions(c, StringSchema(), valid))
	o := withCheckpointDefaults(CheckpointConsumerOptions{})
	assert.Regexp(t, `^v5-checkpoint-[a-z0-9]{8}$`, o.Name)
	assert.NotEqual(t, o.Name, withCheckpointDefaults(CheckpointConsumerOptions{}).Name)
	assert.Equal(t, 1000, o.ReceiverQueueSize)
	o = withCheckpointDefaults(CheckpointConsumerOptions{Name: "c", ReceiverQueueSize: -1})
	assert.Equal(t, "c", o.Name, "a given name is kept")
	assert.Equal(t, 1000, o.ReceiverQueueSize)
	assert.Equal(t, 5, withCheckpointDefaults(CheckpointConsumerOptions{ReceiverQueueSize: 5}).ReceiverQueueSize)

	cc := newTestCheckpointConsumer(c, newFakeSegmentReaders(), CheckpointConsumerOptions{})
	assert.Equal(t, time.Second, cc.probeInterval, "a sealed segment is probed for its end every second")
	name := cc.Name()
	assert.Regexp(t, `^v5-checkpoint-[a-z0-9]{8}$`, name)
	assert.Equal(t, name, cc.Name(), "the name is generated once")
}

func TestCheckpointSeedsStartPositions(t *testing.T) {
	fr := newFakeSegmentReaders()
	start := pulsar.NewMessageID(5, 5, -1, 0)
	cc := startTestCheckpointConsumer(t, fr, newCheckpoint(map[int64]pulsar.MessageID{1: start}), 1, 2)

	assert.Equal(t, []pulsar.MessageID{start}, fr.startsOf(1))
	assert.Equal(t, []pulsar.MessageID{pulsar.EarliestMessageID()}, fr.startsOf(2))
	assert.Equal(t, map[int64]pulsar.MessageID{1: start, 2: pulsar.EarliestMessageID()},
		positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointResolvesLatest(t *testing.T) {
	fr := newFakeSegmentReaders()
	last := pulsar.NewMessageID(7, 3, -1, 0)
	fr.setLastID(1, last)
	cc := startTestCheckpointConsumer(t, fr, Checkpoint{}, 1)

	assert.Equal(t, []pulsar.MessageID{last}, fr.startsOf(1))
	for _, s := range fr.startsOf(1) {
		assert.False(t, isLatestID(s), "a reader never starts at the latest sentinel")
	}
	assert.Equal(t, map[int64]pulsar.MessageID{1: last}, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointAdvancesOnReceiveOnly(t *testing.T) {
	fr := newFakeSegmentReaders()
	start := pulsar.NewMessageID(5, 5, -1, 0)
	cc := startTestCheckpointConsumer(t, fr, newCheckpoint(map[int64]pulsar.MessageID{1: start}), 1)
	ctx := testContext(t)
	m6, m7 := pulsar.NewMessageID(5, 6, -1, 0), pulsar.NewMessageID(5, 7, -1, 0)

	fr.reader(1).deliver(m6, "a")
	fr.reader(1).deliver(m7, "b")
	require.Eventually(t, func() bool { return queuedCount(cc.queue) == 2 }, queueTestWait, time.Millisecond)
	assert.Equal(t, map[int64]pulsar.MessageID{1: start}, positionsIn(t, cc.Checkpoint()),
		"a queued message does not move the checkpoint")

	m, err := cc.Receive(ctx)
	require.NoError(t, err)
	require.Equal(t, m6, m.ID().v4ID())
	got := positionsIn(t, cc.Checkpoint())
	assert.Equal(t, map[int64]pulsar.MessageID{1: m6}, got)
	assert.NotSame(t, m.ID().v4ID(), got[1], "the checkpoint holds a copy of the position")

	ms, err := cc.ReceiveBatch(ctx, 10)
	require.NoError(t, err)
	require.Len(t, ms, 1)
	require.Equal(t, m7, ms[0].ID().v4ID())
	assert.Equal(t, map[int64]pulsar.MessageID{1: m7}, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointNeverMovesBackwards(t *testing.T) {
	t.Run("reverse advance", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1)
		m6, m7 := pulsar.NewMessageID(5, 6, -1, 0), pulsar.NewMessageID(5, 7, -1, 0)
		fr.reader(1).deliver(m6, "a")
		fr.reader(1).deliver(m7, "b")
		require.Eventually(t, func() bool { return queuedCount(cc.queue) == 2 }, queueTestWait, time.Millisecond)

		// Taken from the queue directly, so that they advance in the order chosen here.
		ms, err := cc.queue.popBatch(testContext(t), 2)
		require.NoError(t, err)
		require.Len(t, ms, 2)
		cc.advance(ms[1])
		cc.advance(ms[0])
		assert.Equal(t, map[int64]pulsar.MessageID{1: m7}, positionsIn(t, cc.Checkpoint()))
	})

	t.Run("concurrent receives", func(t *testing.T) {
		const n = 1000
		fr := newFakeSegmentReaders()
		cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1)
		ids := make([]pulsar.MessageID, n)
		for i := range ids {
			ids[i] = pulsar.NewMessageID(5, int64(i+1), -1, 0)
			fr.reader(1).deliver(ids[i], "m")
		}

		ctx := testContext(t)
		done, checked, first := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var regressions []string // written by the checker only, read once it is done
		go func() {
			defer close(checked)
			var prev pulsar.MessageID
			for i := 0; ; i++ {
				pos := cc.Checkpoint().positions[1]
				if compareV4(pos, prev) < 0 {
					regressions = append(regressions, fmt.Sprintf("%v after %v", pos, prev))
				}
				if i == 0 {
					close(first)
				}
				prev = pos
				if isDone(done) {
					return
				}
			}
		}()
		<-first // the checker runs while the messages are received

		var claimed atomic.Int64
		var receivers sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			receivers.Add(1)
			go func() {
				defer receivers.Done()
				for claimed.Add(1) <= n {
					if _, err := cc.Receive(ctx); err != nil {
						errs <- err
						return
					}
				}
			}()
		}
		receivers.Wait()
		close(done)
		<-checked
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
		assert.Empty(t, regressions, "the position of a segment never moves backwards")
		assert.Equal(t, map[int64]pulsar.MessageID{1: ids[n-1]}, positionsIn(t, cc.Checkpoint()))
	})
}

func TestCheckpointStartIgnoresUnknownSegments(t *testing.T) {
	fr := newFakeSegmentReaders()
	from := newCheckpoint(map[int64]pulsar.MessageID{
		1: pulsar.NewMessageID(5, 5, -1, 0), 99: pulsar.NewMessageID(9, 9, -1, 0),
	})
	cc := startTestCheckpointConsumer(t, fr, from, 1, 2)

	assert.Zero(t, fr.attempts(99), "a segment that is not in the target is not read")
	assert.Equal(t, map[int64]pulsar.MessageID{
		1: pulsar.NewMessageID(5, 5, -1, 0), 2: pulsar.EarliestMessageID(),
	}, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointSegmentRemoved(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1, 2)
	ctx := testContext(t)
	earliest := pulsar.EarliestMessageID()
	old := fr.reader(2)
	old.deliver(pulsar.NewMessageID(5, 6, -1, 0), "a")
	old.deliver(pulsar.NewMessageID(5, 7, -1, 0), "b")
	require.Eventually(t, func() bool { return queuedCount(cc.queue) == 2 }, queueTestWait, time.Millisecond)

	require.True(t, cc.offer(ckptTarget(2, 1)))
	require.Eventually(t, old.isClosed, queueTestWait, time.Millisecond, "the reader of a removed segment closes")
	assert.Equal(t, 1, old.closeCount())
	assert.Equal(t, map[int64]pulsar.MessageID{1: earliest}, positionsIn(t, cc.Checkpoint()))

	m, err := cc.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(2), m.ID().segment(), "a message queued before the removal is still delivered")
	assert.Equal(t, map[int64]pulsar.MessageID{1: earliest}, positionsIn(t, cc.Checkpoint()),
		"the message of a removed segment does not bring the segment back")

	require.True(t, cc.offer(ckptTarget(3, 1, 2)))
	require.Eventually(t, func() bool { return fr.attempts(2) == 2 }, queueTestWait, time.Millisecond)
	assert.Equal(t, earliest, fr.startsOf(2)[1], "the segment is read again from the start position")
	assert.Equal(t, map[int64]pulsar.MessageID{1: earliest, 2: earliest}, positionsIn(t, cc.Checkpoint()))

	m, err = cc.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, pulsar.NewMessageID(5, 7, -1, 0), m.ID().v4ID())
	assert.Equal(t, map[int64]pulsar.MessageID{1: earliest, 2: earliest}, positionsIn(t, cc.Checkpoint()),
		"a message of an earlier attachment does not move the new one")
}

func TestCheckpointSegmentReopensAfterReaderLoss(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1)
	ctx := testContext(t)
	m6, m7, m8 := pulsar.NewMessageID(5, 6, -1, 0), pulsar.NewMessageID(5, 7, -1, 0), pulsar.NewMessageID(5, 8, -1, 0)
	first := fr.reader(1)
	first.deliver(m6, "a")
	first.deliver(m7, "b")
	require.Eventually(t, func() bool { return queuedCount(cc.queue) == 2 }, queueTestWait, time.Millisecond)

	// v4 closes a reader on its own when it gives up reconnecting.
	first.closeOnItsOwn()
	require.Eventually(t, func() bool { return fr.attempts(1) == 2 }, queueTestWait, time.Millisecond)
	assert.Equal(t, []pulsar.MessageID{pulsar.EarliestMessageID(), m7}, fr.startsOf(1),
		"the reader opens again after the last message queued")
	assert.Equal(t, 1, first.closeCount(), "the lost reader is closed")

	second := fr.reader(1)
	require.NotSame(t, first, second)
	second.deliver(m8, "c")
	for _, want := range []pulsar.MessageID{m6, m7, m8} {
		m, err := cc.Receive(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, m.ID().v4ID())
	}
	assert.Zero(t, queuedCount(cc.queue), "no message is queued twice")
	assert.Equal(t, map[int64]pulsar.MessageID{1: m8}, positionsIn(t, cc.Checkpoint()))
}

// While a chunked message is incomplete, the position stays before its first chunk, and it moves on
// once the message is received. Entries: 1 m, 2 a[0], 3 m, 4 b[0], 5 m, 6 a[1], 7 m, 8 b[1].
func TestCheckpointStaysBeforeIncompleteChunk(t *testing.T) {
	entry := func(n int64) pulsar.MessageID { return pulsar.NewMessageID(5, n, -1, 0) }
	a, b := entry(2), entry(4)
	deliver := func(r *fakeSegmentReader, from int64) {
		for _, m := range []struct {
			id    int64
			first pulsar.MessageID
		}{{1, nil}, {3, a}, {5, a}, {6, b}, {7, b}, {8, nil}} {
			switch {
			case m.id < from:
			case m.first == nil:
				r.deliver(entry(m.id), "m")
			default:
				r.deliverInside(m.first, entry(m.id))
			}
		}
	}
	want := []struct {
		received, position int64
	}{{1, 1}, {3, 1}, {5, 1}, {6, 3}, {7, 3}, {8, 8}}

	t.Run("checkpoint", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1)
		deliver(fr.reader(1), 0)
		for _, w := range want {
			m, err := cc.Receive(testContext(t))
			require.NoError(t, err)
			require.Equal(t, entry(w.received), m.ID().v4ID())
			assert.Equal(t, map[int64]pulsar.MessageID{1: entry(w.position)}, positionsIn(t, cc.Checkpoint()),
				"after entry %d", w.received)
		}
	})

	t.Run("no message before the chunk", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		start := entry(1)
		cc := startTestCheckpointConsumer(t, fr, newCheckpoint(map[int64]pulsar.MessageID{1: start}), 1)
		fr.reader(1).deliverInside(a, entry(3))
		_, err := cc.Receive(testContext(t))
		require.NoError(t, err)
		assert.Equal(t, map[int64]pulsar.MessageID{1: start}, positionsIn(t, cc.Checkpoint()))
	})

	t.Run("reverse advance", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1)
		deliver(fr.reader(1), 0)
		require.Eventually(t, func() bool { return queuedCount(cc.queue) == len(want) }, queueTestWait, time.Millisecond)
		ms, err := cc.queue.popBatch(testContext(t), len(want))
		require.NoError(t, err)
		cc.advance(ms[3])
		cc.advance(ms[0])
		assert.Equal(t, map[int64]pulsar.MessageID{1: entry(3)}, positionsIn(t, cc.Checkpoint()))
	})

	t.Run("reader loss", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1)
		first := fr.reader(1)
		first.deliver(entry(1), "m")
		first.deliverInside(a, entry(3))
		require.Eventually(t, func() bool { return queuedCount(cc.queue) == 2 }, queueTestWait, time.Millisecond)
		first.closeOnItsOwn()
		require.Eventually(t, func() bool { return fr.attempts(1) == 2 }, queueTestWait, time.Millisecond)
		assert.Equal(t, entry(1), fr.startsOf(1)[1], "the reader opens again before the first chunk")
		deliver(fr.reader(1), 3)
		for _, w := range want {
			m, err := cc.Receive(testContext(t))
			require.NoError(t, err)
			assert.Equal(t, entry(w.received), m.ID().v4ID(), "each message is delivered once")
		}
		assert.Equal(t, map[int64]pulsar.MessageID{1: entry(8)}, positionsIn(t, cc.Checkpoint()))
	})

	for name, receivedFirst := range map[string]bool{"drained after the receive": true, "drained before": false} {
		t.Run(name, func(t *testing.T) {
			fr := newFakeSegmentReaders()
			cc := startLineageConsumer(t, fr, lineageTarget(1, []int64{1, 2}, map[int64][]int64{2: {1}}, 1),
				testProbeInterval)
			parent := fr.reader(1)
			parent.deliverInside(a, entry(3))
			receive := func() {
				_, err := cc.Receive(testContext(t))
				require.NoError(t, err)
			}
			if receivedFirst {
				receive()
				require.Equal(t, pulsar.EarliestMessageID(), cc.Checkpoint().startFor(1))
			}
			parent.setEnd(true)
			require.Eventually(t, func() bool { return fr.attempts(2) == 1 }, queueTestWait, time.Millisecond)
			if !receivedFirst {
				receive()
			}
			assert.Equal(t, entry(3), cc.Checkpoint().startFor(1),
				"the chunked message never completes: nothing is left to read again")
		})
	}
}

func TestCheckpointSegmentGone(t *testing.T) {
	fr := newFakeSegmentReaders()
	fr.fail(2, newError(CategoryNotFound, "no such segment", nil))
	cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1, 2)

	assert.Equal(t, map[int64]pulsar.MessageID{1: pulsar.EarliestMessageID()}, positionsIn(t, cc.Checkpoint()))
	// A newer target that keeps the segment does not open it again.
	require.True(t, cc.offer(ckptTarget(2, 1, 2)))
	require.Eventually(t, func() bool { return appliedEpoch(cc) == 2 }, queueTestWait, time.Millisecond)
	assert.Never(t, func() bool { return fr.attempts(2) > 1 }, 300*time.Millisecond, 10*time.Millisecond,
		"a segment that does not exist is not opened again while it stays in the target")
	assert.Equal(t, map[int64]pulsar.MessageID{1: pulsar.EarliestMessageID()}, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointStartFailsOnFatalError(t *testing.T) {
	fr := newFakeSegmentReaders()
	denied := newError(CategoryAuthorization, "denied", nil)
	fr.fail(1, denied)
	// The open of segment 1 fails only once segment 2 is open.
	waiting, release := fr.hold(1)
	defer release()
	c := newFakeQueueClient()
	cc := newTestCheckpointConsumer(c, fr, CheckpointConsumerOptions{StartPosition: EarliestCheckpoint()})
	started := make(chan error, 1)
	go func() { started <- cc.start(testContext(t), checkpointTestTopic, ckptTarget(1, 1, 2)) }()
	<-waiting
	require.Eventually(t, func() bool { return fr.reader(2) != nil }, queueTestWait, time.Millisecond)
	release()

	err := <-started
	assert.Same(t, denied, err)
	_, err = cc.Receive(testContext(t))
	assert.ErrorIs(t, err, ErrAlreadyClosed, "start closes the consumer")
	assert.False(t, isChild(c, cc))
	require.NotNil(t, fr.reader(2))
	assert.Equal(t, 1, fr.reader(2).closeCount(), "the readers opened are closed")
}

func TestCheckpointStartRetriesUntilOpen(t *testing.T) {
	fr := newFakeSegmentReaders()
	busy := newError(CategoryConsumerBusy, "busy", nil)
	fr.fail(1, busy, busy)
	startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1)
	assert.Equal(t, 3, fr.attempts(1))
}

func TestCheckpointStartGivesUpAtDeadline(t *testing.T) {
	fr := newFakeSegmentReaders()
	busy := newError(CategoryConsumerBusy, "busy", nil)
	fr.fail(1, slices.Repeat([]error{busy}, 100)...)
	c := newFakeQueueClient()
	c.internals.OperationTimeout = 300 * time.Millisecond
	began := time.Now()
	cc := newTestCheckpointConsumer(c, fr, CheckpointConsumerOptions{StartPosition: EarliestCheckpoint()})

	err := cc.start(testContext(t), checkpointTestTopic, ckptTarget(1, 1))
	assert.ErrorIs(t, err, ErrConsumerBusy)
	assert.GreaterOrEqual(t, time.Since(began), 300*time.Millisecond)
	assert.GreaterOrEqual(t, fr.attempts(1), 2, "the open is retried until the deadline")
	_, err = cc.Receive(testContext(t))
	assert.ErrorIs(t, err, ErrAlreadyClosed)
}

func TestCheckpointStartSkipsSegmentRemovedBeforeOpen(t *testing.T) {
	fr := newFakeSegmentReaders()
	busy := newError(CategoryConsumerBusy, "busy", nil)
	fr.fail(2, slices.Repeat([]error{busy}, 100)...)
	c := newFakeQueueClient()
	c.internals.OperationTimeout = time.Minute
	cc := newTestCheckpointConsumer(c, fr, CheckpointConsumerOptions{StartPosition: EarliestCheckpoint()})
	t.Cleanup(func() { _ = cc.Close() })
	started := make(chan error, 1)
	go func() { started <- cc.start(testContext(t), checkpointTestTopic, ckptTarget(1, 1, 2)) }()
	require.Eventually(t, func() bool { return fr.attempts(2) >= 1 }, queueTestWait, time.Millisecond)

	// Segment 2 leaves the target before its reader ever opens: start no longer waits for it.
	require.True(t, cc.offer(ckptTarget(2, 1)))
	select {
	case err := <-started:
		require.NoError(t, err)
	case <-time.After(queueTestWait):
		require.FailNow(t, "start still waits for a segment that left the target")
	}
	assert.Equal(t, map[int64]pulsar.MessageID{1: pulsar.EarliestMessageID()}, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointCloseDuringOpen(t *testing.T) {
	fr := newFakeSegmentReaders()
	waiting, release := fr.hold(1)
	defer release()
	start := pulsar.NewMessageID(5, 5, -1, 0)
	cc := newTestCheckpointConsumer(newFakeQueueClient(), fr,
		CheckpointConsumerOptions{StartPosition: newCheckpoint(map[int64]pulsar.MessageID{1: start})})
	started := make(chan error, 1)
	go func() { started <- cc.start(testContext(t), checkpointTestTopic, ckptTarget(1, 1)) }()
	<-waiting

	closed := make(chan error, 1)
	go func() { closed <- cc.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned %v while an open was in flight", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(queueTestWait):
		require.FailNow(t, "Close did not return")
	}
	assert.ErrorIs(t, <-started, ErrAlreadyClosed)
	require.NotNil(t, fr.reader(1))
	assert.Equal(t, 1, fr.reader(1).closeCount(), "the reader that the open returned is closed")
	assert.Equal(t, map[int64]pulsar.MessageID{1: start}, positionsIn(t, cc.Checkpoint()))
	_, err := cc.Receive(testContext(t))
	assert.ErrorIs(t, err, ErrAlreadyClosed)
}

func TestCheckpointAfterClose(t *testing.T) {
	fr := newFakeSegmentReaders()
	c := newFakeQueueClient()
	cc := newTestCheckpointConsumer(c, fr, CheckpointConsumerOptions{StartPosition: EarliestCheckpoint()})
	feed := &fakeCheckpointFeed{fr: fr}
	cc.feed = feed
	require.NoError(t, cc.start(testContext(t), checkpointTestTopic, ckptTarget(1, 1, 2)))
	assert.True(t, isChild(c, cc), "the client owns the consumer")
	m6 := pulsar.NewMessageID(5, 6, -1, 0)
	fr.reader(1).deliver(m6, "a")
	m, err := cc.Receive(testContext(t))
	require.NoError(t, err)
	require.Equal(t, m6, m.ID().v4ID())

	require.NoError(t, cc.Close())
	for _, r := range fr.all() {
		assert.Equal(t, 1, r.closeCount(), "each reader is closed once")
	}
	assert.Equal(t, int32(1), feed.closes.Load())
	assert.Equal(t, int32(0), feed.openAtClose.Load(), "the feed closes after the readers")
	assert.False(t, isChild(c, cc), "a closed consumer leaves the client")
	want := map[int64]pulsar.MessageID{1: m6, 2: pulsar.EarliestMessageID()}
	assert.Equal(t, want, positionsIn(t, cc.Checkpoint()), "the checkpoint survives Close")

	require.NoError(t, cc.Close(), "Close is idempotent")
	assert.Equal(t, int32(1), feed.closes.Load())
	for _, r := range fr.all() {
		assert.Equal(t, 1, r.closeCount())
	}
	assert.Equal(t, want, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointMessage(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := newTestCheckpointConsumer(newFakeQueueClient(), fr,
		CheckpointConsumerOptions{Topic: "t", StartPosition: EarliestCheckpoint()})
	t.Cleanup(func() { _ = cc.Close() })
	ctx := testContext(t)
	require.NoError(t, cc.start(ctx, checkpointTestTopic, ckptTarget(1, 3)))
	assert.Equal(t, checkpointTestTopic, cc.Topic())

	id := pulsar.NewMessageID(5, 6, -1, 0)
	fr.reader(3).deliver(id, "v")
	for m, err := range cc.Messages(ctx) {
		require.NoError(t, err)
		assert.Equal(t, checkpointTestTopic, m.Topic(), "the topic is the resolved one")
		assert.Equal(t, int64(3), m.ID().segment())
		assert.Equal(t, id, m.ID().v4ID())
		v, err := m.Value()
		require.NoError(t, err)
		assert.Equal(t, "v", v)
		break
	}
	assert.Equal(t, map[int64]pulsar.MessageID{3: id}, positionsIn(t, cc.Checkpoint()),
		"Messages moves the checkpoint as Receive does")
}

func TestTargetOfLayout(t *testing.T) {
	// A legacy partition, sealed, was split into segments 2 and 3.
	l := &segmentLayout{
		epoch: 7,
		active: []segment{
			{id: 3, hashStart: 0x0000, hashEnd: 0x7fff, attachTopic: "segment://public/default/t/0000-7fff-3",
				parents: []int64{1}},
			{id: 2, hashStart: 0x8000, hashEnd: 0xffff, attachTopic: "segment://public/default/t/8000-ffff-2",
				parents: []int64{1}},
		},
		sealed: []segment{
			{id: 1, hashStart: 0x0000, hashEnd: 0xffff, attachTopic: "persistent://public/default/t-partition-0",
				legacy: true},
		},
	}
	target := targetOfLayout(l)

	assert.Equal(t, uint64(7), target.epoch)
	assert.Equal(t, []readerSegment{
		{id: 1, attachTopic: "persistent://public/default/t-partition-0", legacy: true},
		{id: 2, attachTopic: "segment://public/default/t/8000-ffff-2"},
		{id: 3, attachTopic: "segment://public/default/t/0000-7fff-3"},
	}, target.segments)
	assert.Equal(t, map[int64][]int64{2: {1}, 3: {1}}, target.parents)
	assert.Equal(t, map[int64]bool{1: true}, target.sealed)
}

func TestStartOf(t *testing.T) {
	l := &segmentLayout{active: []segment{{id: 2}, {id: 3}}, sealed: []segment{{id: 1}}}

	latest := startOf(LatestCheckpoint(), l)
	for _, id := range []int64{1, 2, 3} {
		assert.True(t, isLatestID(latest.startFor(id)), "segment %d starts after its last message", id)
	}
	assert.Equal(t, pulsar.EarliestMessageID(), latest.startFor(4),
		"a segment created after the consumer started is read from its first message")

	assert.Equal(t, EarliestCheckpoint(), startOf(EarliestCheckpoint(), l))
	positions := newCheckpoint(map[int64]pulsar.MessageID{1: pulsar.NewMessageID(5, 5, -1, 0)})
	assert.Equal(t, positions, startOf(positions, l))
}

func TestCheckpointFollowsLayout(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := startTestCheckpointConsumer(t, fr, EarliestCheckpoint(), 1)
	l := &segmentLayout{
		epoch:  2,
		active: []segment{{id: 2, attachTopic: "segment://public/default/t/0000-ffff-2", parents: []int64{1}}},
		sealed: []segment{{id: 1, attachTopic: "segment://public/default/t/0000-ffff-1"}},
	}

	cc.onLayout(l)
	assert.Equal(t, targetOfLayout(l), cc.latest.Load(), "the watch offers the target of its layout")
	require.Eventually(t, func() bool { return appliedEpoch(cc) == 2 }, queueTestWait, time.Millisecond)
	assert.Never(t, func() bool { return fr.attempts(2) > 0 }, 100*time.Millisecond, 10*time.Millisecond,
		"the child is held while its parent is read")
}

func TestCheckpointHoldsChildUntilParentDrains(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := startLineageConsumer(t, fr, lineageTarget(1, []int64{1, 2}, map[int64][]int64{2: {1}}, 1),
		testProbeInterval)
	ctx := testContext(t)
	earliest := pulsar.EarliestMessageID()
	assert.Zero(t, fr.attempts(2), "start does not wait for the held child, whose reader is not opened")
	assert.Equal(t, map[int64]pulsar.MessageID{1: earliest, 2: earliest}, positionsIn(t, cc.Checkpoint()),
		"the held child has its start position")

	parent := fr.reader(1)
	m1, m2 := pulsar.NewMessageID(5, 1, -1, 0), pulsar.NewMessageID(5, 2, -1, 0)
	parent.deliver(m1, "p1")
	parent.deliver(m2, "p2")
	assert.Never(t, func() bool { return fr.attempts(2) > 0 }, 5*testProbeInterval, testProbeInterval,
		"the child is held until its parent reaches its end")
	parent.setEnd(true)
	parent.setHasNext(false)

	require.Eventually(t, func() bool { return fr.reader(2) != nil }, queueTestWait, time.Millisecond)
	assert.Equal(t, []pulsar.MessageID{earliest}, fr.startsOf(2))
	require.Eventually(t, parent.isClosed, queueTestWait, time.Millisecond, "the drained parent's reader closes")
	c1 := pulsar.NewMessageID(6, 1, -1, 0)
	fr.reader(2).deliver(c1, "c1")
	for _, want := range []pulsar.MessageID{m1, m2, c1} {
		m, err := cc.Receive(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, m.ID().v4ID(), "the messages of the parent come before those of the child")
	}
}

func TestCheckpointMergeWaitsForBothParents(t *testing.T) {
	fr := newFakeSegmentReaders()
	startLineageConsumer(t, fr, lineageTarget(1, []int64{1, 2, 3}, map[int64][]int64{3: {1, 2}}, 1, 2),
		testProbeInterval)

	fr.reader(1).setEnd(true)
	require.Eventually(t, fr.reader(1).isClosed, queueTestWait, time.Millisecond, "segment 1 drains")
	assert.Never(t, func() bool { return fr.attempts(3) > 0 }, 5*testProbeInterval, testProbeInterval,
		"the merged segment waits for its other parent")
	fr.reader(2).setEnd(true)
	require.Eventually(t, func() bool { return fr.attempts(3) == 1 }, queueTestWait, time.Millisecond)
}

func TestCheckpointReleasesChildWhenParentLeavesLayout(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := startLineageConsumer(t, fr, lineageTarget(1, []int64{1, 2}, map[int64][]int64{2: {1}}, 1),
		testProbeInterval)
	assert.Never(t, func() bool { return fr.attempts(2) > 0 }, 5*testProbeInterval, testProbeInterval)

	// The parent, which never reaches its end, is pruned from the layout.
	require.True(t, cc.offer(lineageTarget(2, []int64{2}, map[int64][]int64{2: {1}})))
	require.Eventually(t, func() bool { return fr.attempts(2) == 1 }, queueTestWait, time.Millisecond)
	require.Eventually(t, fr.reader(1).isClosed, queueTestWait, time.Millisecond)
	assert.Equal(t, map[int64]pulsar.MessageID{2: pulsar.EarliestMessageID()}, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointReleasesChildWhenParentGone(t *testing.T) {
	fr := newFakeSegmentReaders()
	fr.fail(1, newError(CategoryNotFound, "no such segment", nil))
	cc := startLineageConsumer(t, fr, lineageTarget(1, []int64{1, 2}, map[int64][]int64{2: {1}}, 1),
		testProbeInterval)

	require.Eventually(t, func() bool { return fr.attempts(2) == 1 }, queueTestWait, time.Millisecond)
	assert.Equal(t, 1, fr.attempts(1))
	assert.Equal(t, map[int64]pulsar.MessageID{2: pulsar.EarliestMessageID()}, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointSealedDrainNeedsEndOfTopic(t *testing.T) {
	const probe = 20 * time.Millisecond
	target := func() *checkpointTarget {
		return lineageTarget(1, []int64{1, 2}, map[int64][]int64{2: {1}}, 1)
	}

	t.Run("end of topic", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		startLineageConsumer(t, fr, target(), probe)
		parent := fr.reader(1)
		parent.setHasNext(false)
		parent.setEnd(false)
		assert.Never(t, func() bool { return parent.isClosed() || fr.attempts(2) > 0 }, 5*probe, probe/4,
			"a sealed segment with nothing to read is not drained before its end of topic")

		parent.setEnd(true)
		require.Eventually(t, func() bool { return parent.isClosed() && fr.attempts(2) == 1 },
			queueTestWait, time.Millisecond)
	})

	t.Run("remaining messages", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		cc := startLineageConsumer(t, fr, target(), probe)
		parent := fr.reader(1)
		// The end of topic has arrived, and HasNextOrErr reports a message that has not.
		parent.setHasNext(true)
		parent.setEnd(true)
		probes := parent.probes()
		assert.Never(t, func() bool { return parent.isClosed() || fr.attempts(2) > 0 }, 5*probe, probe/4,
			"a sealed segment is not drained while HasNextOrErr reports more")
		// Once HasNextOrErr has reported more, the reader waits for that message.
		require.Eventually(t, func() bool { return parent.probes() > probes }, queueTestWait, time.Millisecond)

		last := pulsar.NewMessageID(5, 9, -1, 0)
		parent.setHasNext(false)
		parent.deliver(last, "last")
		require.Eventually(t, func() bool { return parent.isClosed() && fr.attempts(2) == 1 },
			queueTestWait, time.Millisecond)
		assert.Equal(t, 1, queuedCount(cc.queue), "the remaining message is queued before the drain")
		m, err := cc.Receive(testContext(t))
		require.NoError(t, err)
		assert.Equal(t, last, m.ID().v4ID())
	})
}

func TestCheckpointSealedDrainNeedsSuccessfulProbe(t *testing.T) {
	const probe = 20 * time.Millisecond
	target := func() *checkpointTarget {
		return lineageTarget(1, []int64{1, 2}, map[int64][]int64{2: {1}}, 1)
	}

	t.Run("probe fails", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		cc := startLineageConsumer(t, fr, target(), probe)
		parent := fr.reader(1)
		// The end of topic has arrived, but the probe cannot tell whether a message is left, as when
		// the broker cannot be reached.
		probeErr := newError(CategoryTimeout, "the last message id lookup timed out", nil)
		parent.setProbeErr(probeErr)
		parent.setEnd(true)
		probes := parent.probes()
		assert.Never(t, func() bool { return parent.isClosed() || fr.attempts(2) > 0 }, 10*probe, probe/4,
			"a sealed segment is not drained while its probe fails")
		assert.Greater(t, parent.probes(), probes+1, "the probe is tried again")
		assert.Equal(t, 1, fr.attempts(1), "a reader whose probe fails is not opened again")
		cc.mu.Lock()
		lastErr := cc.segs[1].lastErr
		cc.mu.Unlock()
		assert.ErrorIs(t, lastErr, probeErr)

		parent.setProbeErr(nil)
		require.Eventually(t, func() bool { return parent.isClosed() && fr.attempts(2) == 1 },
			queueTestWait, time.Millisecond, "the segment drains once the probe reports no message left")
		assert.Equal(t, 1, fr.attempts(1))
	})

	t.Run("reader closed", func(t *testing.T) {
		fr := newFakeSegmentReaders()
		cc := startLineageConsumer(t, fr, target(), probe)
		first := fr.reader(1)
		m1 := pulsar.NewMessageID(5, 1, -1, 0)
		first.deliver(m1, "a")
		require.Eventually(t, func() bool { return queuedCount(cc.queue) == 1 }, queueTestWait, time.Millisecond)
		// The end of topic has arrived, and the reader has closed on its own: the probe fails, while
		// a Next may still wait, as v4 closes the consumer of a reader before Next fails.
		first.setProbeErr(fmt.Errorf("probe: %w", errSegmentReaderClosed))
		first.setEnd(true)
		require.Eventually(t, func() bool { return fr.attempts(1) == 2 }, queueTestWait, time.Millisecond,
			"a sealed segment whose reader closed is opened again, not drained")
		assert.Equal(t, []pulsar.MessageID{pulsar.EarliestMessageID(), m1}, fr.startsOf(1),
			"the reader opens again after the last message queued")
		assert.Equal(t, 1, first.closeCount(), "the closed reader is closed")
		assert.Zero(t, fr.attempts(2), "the child is still held")

		require.Eventually(t, func() bool { return fr.reader(1) != first }, queueTestWait, time.Millisecond)
		fr.reader(1).setEnd(true)
		require.Eventually(t, func() bool { return fr.attempts(2) == 1 }, queueTestWait, time.Millisecond,
			"the new reader reads the sealed segment to its end")
	})
}

func TestCheckpointSegmentSealedWhileReading(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := startLineageConsumer(t, fr, lineageTarget(1, []int64{1}, map[int64][]int64{}), testProbeInterval)
	r := fr.reader(1)
	m1 := pulsar.NewMessageID(5, 1, -1, 0)
	r.deliver(m1, "a")
	m, err := cc.Receive(testContext(t))
	require.NoError(t, err)
	require.Equal(t, m1, m.ID().v4ID())
	require.Eventually(t, r.waiting, queueTestWait, time.Millisecond, "a Next is in flight")

	// Segment 1 is split: it is sealed, and 2 is its child.
	require.True(t, cc.offer(lineageTarget(2, []int64{1, 2}, map[int64][]int64{2: {1}}, 1)))
	require.Eventually(t, func() bool { return appliedEpoch(cc) == 2 }, queueTestWait, time.Millisecond)
	assert.Never(t, func() bool { return fr.attempts(1) > 1 || fr.attempts(2) > 0 },
		5*testProbeInterval, testProbeInterval, "the reader is not opened again, and the child is held")

	r.setEnd(true)
	require.Eventually(t, func() bool { return r.isClosed() && fr.attempts(2) == 1 }, queueTestWait, time.Millisecond)
	assert.Equal(t, 1, fr.attempts(1), "the segment switched to sealed mode without a reopen")
}

func TestCheckpointSealedSegmentReopensAfterReaderLoss(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := startLineageConsumer(t, fr, lineageTarget(1, []int64{1, 2}, map[int64][]int64{2: {1}}, 1),
		testProbeInterval)
	first := fr.reader(1)
	m1 := pulsar.NewMessageID(5, 1, -1, 0)
	first.deliver(m1, "a")
	require.Eventually(t, func() bool { return queuedCount(cc.queue) == 1 }, queueTestWait, time.Millisecond)
	// Nothing left and no end of topic: the reader waits for a message while it probes.
	require.Eventually(t, first.waiting, queueTestWait, time.Millisecond)

	probes := first.probes()
	first.closeOnItsOwn()
	require.Eventually(t, func() bool { return fr.attempts(1) == 2 }, queueTestWait, time.Millisecond,
		"a sealed segment whose reader closed on its own is opened again")
	assert.Equal(t, []pulsar.MessageID{pulsar.EarliestMessageID(), m1}, fr.startsOf(1),
		"the reader opens again after the last message queued")
	assert.LessOrEqual(t, first.probes()-probes, 2, "the lost reader is not probed in a loop")
	assert.Equal(t, 1, first.closeCount(), "the lost reader is closed")
	assert.Zero(t, fr.attempts(2), "the child is still held")

	// The new reader reads the sealed segment to its end.
	require.Eventually(t, func() bool { return fr.reader(1) != first }, queueTestWait, time.Millisecond)
	fr.reader(1).setEnd(true)
	require.Eventually(t, func() bool { return fr.attempts(2) == 1 }, queueTestWait, time.Millisecond)
}

func TestCheckpointDrainedSegmentKeepsPosition(t *testing.T) {
	fr := newFakeSegmentReaders()
	target := func(epoch uint64) *checkpointTarget {
		return lineageTarget(epoch, []int64{1, 2}, map[int64][]int64{2: {1}}, 1)
	}
	cc := startLineageConsumer(t, fr, target(1), testProbeInterval)
	ctx := testContext(t)
	parent := fr.reader(1)
	m1, m2 := pulsar.NewMessageID(5, 1, -1, 0), pulsar.NewMessageID(5, 2, -1, 0)
	parent.deliver(m1, "a")
	parent.deliver(m2, "b")
	parent.setEnd(true)
	require.Eventually(t, func() bool { return parent.isClosed() && fr.attempts(2) == 1 },
		queueTestWait, time.Millisecond)

	for _, want := range []pulsar.MessageID{m1, m2} {
		m, err := cc.Receive(ctx)
		require.NoError(t, err)
		require.Equal(t, want, m.ID().v4ID())
	}
	want := map[int64]pulsar.MessageID{1: m2, 2: pulsar.EarliestMessageID()}
	assert.Equal(t, want, positionsIn(t, cc.Checkpoint()), "the drained segment keeps its position")

	require.True(t, cc.offer(target(2)))
	require.Eventually(t, func() bool { return appliedEpoch(cc) == 2 }, queueTestWait, time.Millisecond)
	assert.Never(t, func() bool { return fr.attempts(1) > 1 }, 5*testProbeInterval, testProbeInterval,
		"a drained segment is not read again while it stays in the layout")
	assert.Equal(t, want, positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointDrainedPositionIsDetached(t *testing.T) {
	positionOf := func(cc *CheckpointConsumer[string]) pulsar.MessageID {
		cc.mu.Lock()
		defer cc.mu.Unlock()
		return cc.segs[1].position
	}
	for name, receivedFirst := range map[string]bool{"received before the drain": true, "received after": false} {
		t.Run(name, func(t *testing.T) {
			fr := newFakeSegmentReaders()
			cc := startLineageConsumer(t, fr, lineageTarget(1, []int64{1, 2}, map[int64][]int64{2: {1}}, 1),
				testProbeInterval)
			parent := fr.reader(1)
			m1 := pulsar.NewMessageID(5, 1, -1, 0)
			parent.deliver(m1, "a")
			receive := func() {
				m, err := cc.Receive(testContext(t))
				require.NoError(t, err)
				require.Same(t, m1, m.ID().v4ID())
			}
			if receivedFirst {
				receive()
				require.Same(t, m1, positionOf(cc))
			}
			parent.setEnd(true)
			require.Eventually(t, func() bool { return fr.attempts(2) == 1 }, queueTestWait, time.Millisecond,
				"the parent drains")
			if !receivedFirst {
				receive()
			}
			position := positionOf(cc)
			assert.Equal(t, m1, position)
			assert.NotSame(t, m1, position, "the position keeps no reference to the closed reader")
		})
	}
}

func TestCheckpointAwaitReadyPrefersReadyOverDeadline(t *testing.T) {
	cc := newTestCheckpointConsumer(newFakeQueueClient(), newFakeSegmentReaders(), CheckpointConsumerOptions{})
	sc := &checkpointSegment{seg: readerSegment{id: 1}, ctx: testContext(t), ready: make(chan struct{})}
	sc.lastErr = errors.New("a failure that the segment has recovered from since")
	close(sc.ready)
	fired := make(chan struct{})
	close(fired)
	for range 100 {
		require.NoError(t, cc.awaitReady(testContext(t), sc, fired), "a segment that is ready does not fail")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	removed := &checkpointSegment{seg: readerSegment{id: 2}, ctx: ctx, ready: make(chan struct{})}
	removed.lastErr = errors.New("a failure of a segment that has left the target")
	for range 100 {
		require.NoError(t, cc.awaitReady(testContext(t), removed, fired),
			"a segment that has left the target does not fail")
	}
}

func TestCheckpointStartFailsAtDeadlineAfterReadySegment(t *testing.T) {
	// Segment 1 opens, segment 2 never does, and the operation timeout has elapsed when start waits:
	// start waits for segment 1, which is ready, then fails at the deadline on segment 2. select
	// picks at random between a ready segment and a deadline that has fired, so this runs a number
	// of times.
	busy := newError(CategoryConsumerBusy, "busy", nil)
	for i := range 50 {
		fr := newFakeSegmentReaders()
		fr.fail(2, slices.Repeat([]error{busy}, 1000)...)
		c := newFakeQueueClient()
		cc := newTestCheckpointConsumer(c, fr, CheckpointConsumerOptions{StartPosition: EarliestCheckpoint()})
		cc.created = time.Now().Add(-2 * c.internals.OperationTimeout)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)

		// addChild waits for the client's lock, so that start waits only once segment 1 is ready.
		c.mu.Lock()
		failed := make(chan error, 1)
		go func() { failed <- cc.start(ctx, checkpointTestTopic, ckptTarget(1, 1, 2)) }()
		require.Eventually(t, func() bool {
			cc.mu.Lock()
			defer cc.mu.Unlock()
			sc := cc.segs[1]
			return sc != nil && isDone(sc.ready)
		}, queueTestWait, time.Millisecond)
		c.mu.Unlock()

		err := <-failed
		assert.Error(t, err, "attempt %d", i)
		assert.NoError(t, ctx.Err(), "attempt %d: start fails at the deadline, not when ctx ends", i)
		cancel()
		_ = cc.Close()
	}
}

// ckptTarget returns a target at epoch of the segments ids.
func ckptTarget(epoch uint64, ids ...int64) *checkpointTarget {
	ids = slices.Sorted(slices.Values(ids))
	t := &checkpointTarget{epoch: epoch}
	for _, id := range ids {
		t.segments = append(t.segments, readerSegment{
			id: id, attachTopic: fmt.Sprintf("segment://public/default/t/0000-ffff-%d", id),
		})
	}
	return t
}

// testProbeInterval is how often the consumers of the tests probe a sealed segment for its end.
const testProbeInterval = 10 * time.Millisecond

// lineageTarget returns a target at epoch of the segments ids, with the lineage that the target of
// a layout has: the parents of each segment, and the sealed segments.
func lineageTarget(epoch uint64, ids []int64, parents map[int64][]int64, sealed ...int64) *checkpointTarget {
	t := ckptTarget(epoch, ids...)
	t.parents = parents
	t.sealed = make(map[int64]bool, len(sealed))
	for _, id := range sealed {
		t.sealed[id] = true
	}
	return t
}

// startLineageConsumer starts a checkpoint consumer of string values on a new fake client, which
// reads target from the earliest position and probes a sealed segment for its end every probe. It
// fails the test if the consumer does not start, and closes the consumer when the test ends.
func startLineageConsumer(t *testing.T, fr *fakeSegmentReaders, target *checkpointTarget,
	probe time.Duration) *CheckpointConsumer[string] {
	t.Helper()
	cc := newTestCheckpointConsumer(newFakeQueueClient(), fr,
		CheckpointConsumerOptions{StartPosition: EarliestCheckpoint()})
	cc.probeInterval = probe
	require.NoError(t, cc.start(testContext(t), checkpointTestTopic, target))
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

// newTestCheckpointConsumer returns a checkpoint consumer of string values on c that is not
// started, whose readers come from fr.
func newTestCheckpointConsumer(c *Client, fr *fakeSegmentReaders,
	o CheckpointConsumerOptions) *CheckpointConsumer[string] {
	if o.Topic == "" {
		o.Topic = checkpointTestTopic
	}
	return newCheckpointConsumer(c, StringSchema(), o, fr.open, fr.lastID)
}

// startTestCheckpointConsumer starts a checkpoint consumer of string values on a new fake client,
// which starts at from and reads the segments ids, and fails the test if it does not start. The
// consumer is closed when the test ends.
func startTestCheckpointConsumer(t *testing.T, fr *fakeSegmentReaders, from Checkpoint,
	ids ...int64) *CheckpointConsumer[string] {
	t.Helper()
	cc := newTestCheckpointConsumer(newFakeQueueClient(), fr, CheckpointConsumerOptions{StartPosition: from})
	require.NoError(t, cc.start(testContext(t), checkpointTestTopic, ckptTarget(1, ids...)))
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

// positionsIn returns the positions of cp, which must be a checkpoint of positions.
func positionsIn(t *testing.T, cp Checkpoint) map[int64]pulsar.MessageID {
	t.Helper()
	require.Equal(t, checkpointPositions, cp.kind)
	return cp.positions
}

// queuedCount returns the number of messages in q.
func queuedCount[T any](q *receiveQueue[T]) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// appliedEpoch returns the epoch of the target that cc applied last, 0 if none.
func appliedEpoch[T any](cc *CheckpointConsumer[T]) uint64 {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.applied == nil {
		return 0
	}
	return cc.applied.epoch
}

// fakeCheckpointFeed is a streamSession that records its closes, and how many readers of fr were
// still open at the last one.
type fakeCheckpointFeed struct {
	fr          *fakeSegmentReaders
	closes      atomic.Int32
	openAtClose atomic.Int32
}

func (f *fakeCheckpointFeed) close() {
	open := 0
	for _, r := range f.fr.all() {
		if !r.isClosed() {
			open++
		}
	}
	f.openAtClose.Store(int32(open))
	f.closes.Add(1)
}

// fakeSegmentReaders opens fakeSegmentReaders as the readers of segments, and answers lastID.
type fakeSegmentReaders struct {
	mu       sync.Mutex
	readers  map[int64][]*fakeSegmentReader // the readers opened for each segment, in order
	starts   map[int64][]pulsar.MessageID   // the start of each open attempt of each segment
	failNext map[int64][]error              // the outcomes of the next opens of a segment
	held     map[int64]chan struct{}        // the segments whose opens wait until released
	waiting  map[int64]chan struct{}        // closed once an open of a held segment waits
	lastIDs  map[int64]pulsar.MessageID     // what lastID returns for each segment
	asked    map[int64]int                  // the number of lastID calls for each segment
}

func newFakeSegmentReaders() *fakeSegmentReaders {
	return &fakeSegmentReaders{
		readers:  make(map[int64][]*fakeSegmentReader),
		starts:   make(map[int64][]pulsar.MessageID),
		failNext: make(map[int64][]error),
		held:     make(map[int64]chan struct{}),
		waiting:  make(map[int64]chan struct{}),
		lastIDs:  make(map[int64]pulsar.MessageID),
		asked:    make(map[int64]int),
	}
}

// hold makes the next open of segment id wait, as an open in flight, until release is called.
// waiting is closed once that open waits.
func (fr *fakeSegmentReaders) hold(id int64) (waiting <-chan struct{}, release func()) {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	held, w := make(chan struct{}), make(chan struct{})
	fr.held[id], fr.waiting[id] = held, w
	var once sync.Once
	return w, func() { once.Do(func() { close(held) }) }
}

// fail makes the next opens of segment id fail with errs, in order.
func (fr *fakeSegmentReaders) fail(id int64, errs ...error) {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	fr.failNext[id] = append(fr.failNext[id], errs...)
}

// setLastID makes lastID return last for segment id.
func (fr *fakeSegmentReaders) setLastID(id int64, last pulsar.MessageID) {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	fr.lastIDs[id] = last
}

// open records start, waits while the segment is held, then fails with the next error queued by
// fail, if any, or opens a reader.
func (fr *fakeSegmentReaders) open(seg readerSegment, start pulsar.MessageID) (segmentReader, error) {
	fr.mu.Lock()
	fr.starts[seg.id] = append(fr.starts[seg.id], start)
	if held, ok := fr.held[seg.id]; ok {
		w := fr.waiting[seg.id]
		delete(fr.held, seg.id)
		delete(fr.waiting, seg.id)
		fr.mu.Unlock()
		close(w)
		<-held
		fr.mu.Lock()
	}
	defer fr.mu.Unlock()
	if errs := fr.failNext[seg.id]; len(errs) > 0 {
		fr.failNext[seg.id] = errs[1:]
		return nil, errs[0]
	}
	r := &fakeSegmentReader{changed: make(chan struct{}), lost: make(chan struct{}), closed: make(chan struct{})}
	fr.readers[seg.id] = append(fr.readers[seg.id], r)
	return r, nil
}

func (fr *fakeSegmentReaders) lastID(seg readerSegment) (pulsar.MessageID, error) {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	fr.asked[seg.id]++
	if id, ok := fr.lastIDs[seg.id]; ok {
		return id, nil
	}
	return nil, newError(CategoryUnknown, fmt.Sprintf("no last id for segment %d", seg.id), nil)
}

// lastIDCalls returns the number of lastID calls for segment id.
func (fr *fakeSegmentReaders) lastIDCalls(id int64) int {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	return fr.asked[id]
}

// startsOf returns the start of each open attempt of segment id.
func (fr *fakeSegmentReaders) startsOf(id int64) []pulsar.MessageID {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	return slices.Clone(fr.starts[id])
}

// attempts returns the number of open attempts of segment id.
func (fr *fakeSegmentReaders) attempts(id int64) int {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	return len(fr.starts[id])
}

// reader returns the last reader opened for segment id, or nil.
func (fr *fakeSegmentReaders) reader(id int64) *fakeSegmentReader {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	if rs := fr.readers[id]; len(rs) > 0 {
		return rs[len(rs)-1]
	}
	return nil
}

// all returns every reader opened so far.
func (fr *fakeSegmentReaders) all() []*fakeSegmentReader {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	var out []*fakeSegmentReader
	for _, rs := range fr.readers {
		out = append(out, rs...)
	}
	return out
}

// fakeSegmentReader is a segmentReader that returns the messages passed to deliver, and records
// its closes.
type fakeSegmentReader struct {
	mu       sync.Mutex
	msgs     []pulsar.Message
	changed  chan struct{} // closed and replaced when a message is delivered
	hasNext  bool          // HasNextOrErr reports true even with no message delivered
	probeErr error         // what HasNextOrErr fails with, if set
	end      bool
	closes   int
	hasNexts int // the calls of HasNextOrErr
	waiters  int // the calls of Next waiting for a message
	// incomplete maps the id of a message to what IncompleteChunkID returns for it.
	incomplete map[pulsar.MessageID]pulsar.MessageID

	lostOnce  sync.Once
	lost      chan struct{} // closed by closeOnItsOwn
	closeOnce sync.Once
	closed    chan struct{} // closed by Close
}

var _ segmentReader = (*fakeSegmentReader)(nil)

// deliver makes Next return a message with the given id and payload, after those delivered before.
func (f *fakeSegmentReader) deliver(id pulsar.MessageID, payload string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, receivedMessage{fakeV4Message: &fakeV4Message{payload: []byte(payload)}, id: id})
	close(f.changed)
	f.changed = make(chan struct{})
}

// deliverInside is deliver for a message that arrives while the chunked message whose first chunk has
// the id first is incomplete.
func (f *fakeSegmentReader) deliverInside(first, id pulsar.MessageID) {
	f.mu.Lock()
	if f.incomplete == nil {
		f.incomplete = make(map[pulsar.MessageID]pulsar.MessageID)
	}
	f.incomplete[id] = first
	f.mu.Unlock()
	f.deliver(id, "m")
}

// closeOnItsOwn makes Next fail, as v4 does once it gives up reconnecting a reader, which it then
// closes on its own.
func (f *fakeSegmentReader) closeOnItsOwn() { f.lostOnce.Do(func() { close(f.lost) }) }

// setEnd sets what ReachedEndOfTopic reports.
func (f *fakeSegmentReader) setEnd(end bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.end = end
}

// setHasNext sets what HasNextOrErr reports while no delivered message waits to be read: true
// stands for a message that the broker has and the reader has not received yet.
func (f *fakeSegmentReader) setHasNext(hasNext bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hasNext = hasNext
}

// setProbeErr makes HasNextOrErr fail with err, as when the lookup of the last message id fails,
// until it is set to nil. A Next in flight is not affected.
func (f *fakeSegmentReader) setProbeErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.probeErr = err
}

// Next returns the next message delivered, and fails once the reader is closed or lost, or ctx
// ends.
func (f *fakeSegmentReader) Next(ctx context.Context) (pulsar.Message, error) {
	for {
		f.mu.Lock()
		if isDone(f.closed) || isDone(f.lost) {
			f.mu.Unlock()
			return nil, errors.New("reader closed")
		}
		if len(f.msgs) > 0 {
			m := f.msgs[0]
			f.msgs = f.msgs[1:]
			f.mu.Unlock()
			return m, nil
		}
		changed := f.changed
		f.waiters++
		f.mu.Unlock()
		var err error
		select {
		case <-changed:
		case <-f.lost:
		case <-f.closed:
		case <-ctx.Done():
			err = ctx.Err()
		}
		f.mu.Lock()
		f.waiters--
		f.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

// HasNextOrErr reports whether a delivered message waits to be read, or what setHasNext set. It
// fails with errSegmentReaderClosed once the reader is closed or lost, and otherwise with what
// setProbeErr set, if anything.
func (f *fakeSegmentReader) HasNextOrErr() (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hasNexts++
	switch {
	case isDone(f.closed) || isDone(f.lost):
		return false, fmt.Errorf("probe: %w", errSegmentReaderClosed)
	case f.probeErr != nil:
		return false, f.probeErr
	}
	return f.hasNext || len(f.msgs) > 0, nil
}

// probes returns the number of HasNextOrErr calls.
func (f *fakeSegmentReader) probes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hasNexts
}

// waiting reports whether a Next call waits for a message.
func (f *fakeSegmentReader) waiting() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.waiters > 0
}

func (f *fakeSegmentReader) IncompleteChunkID(m pulsar.Message) pulsar.MessageID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.incomplete[m.ID()]
}

func (f *fakeSegmentReader) ReachedEndOfTopic() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.end
}

func (f *fakeSegmentReader) Close() {
	f.mu.Lock()
	f.closes++
	f.mu.Unlock()
	f.closeOnce.Do(func() { close(f.closed) })
}

// isClosed reports whether Close was called.
func (f *fakeSegmentReader) isClosed() bool { return isDone(f.closed) }

// closeCount returns the number of Close calls.
func (f *fakeSegmentReader) closeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closes
}

func TestTargetOfAssignment(t *testing.T) {
	a := &assignment{
		epoch: 4,
		segments: []assignedSegment{
			{id: 2, attachTopic: "segment://public/default/t/8000-ffff-2", bucketRanges: []int{0, 7}},
			{id: 1, attachTopic: "persistent://public/default/t-partition-0", legacy: true,
				bucketRanges: []int{8, 15}},
		},
	}
	target := targetOfAssignment(a)

	assert.Equal(t, uint64(4), target.epoch)
	assert.Equal(t, []readerSegment{
		{id: 1, attachTopic: "persistent://public/default/t-partition-0", legacy: true},
		{id: 2, attachTopic: "segment://public/default/t/8000-ffff-2"},
	}, target.segments)
	assert.Nil(t, target.parents)
	assert.Nil(t, target.sealed)
}

// groupedAssignment returns an assignment at epoch of the segments ids.
func groupedAssignment(epoch uint64, ids ...int64) *assignment {
	a := &assignment{epoch: epoch}
	for _, id := range ids {
		a.segments = append(a.segments, assignedSegment{
			id: id, attachTopic: fmt.Sprintf("segment://public/default/t/0000-ffff-%d", id),
		})
	}
	return a
}

// groupedStart is what a checkpoint consumer of a consumer group starts on: the layout of the topic
// and the session with the controller, whose start subscribes the consumer to its group and returns
// the initial assignment. It records, in order, the calls that the start makes: "layout" for the
// lookup of the layout, "subscribe" for the start of the session, and "close" for its close.
type groupedStart struct {
	layout    []int64 // the active segments of the topic
	layoutErr error   // when set, the lookup of the layout fails with it
	assigned  []int64 // the segments of the initial assignment, at epoch 1

	mu    sync.Mutex
	calls []string
}

func (g *groupedStart) record(call string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = append(g.calls, call)
}

// made returns the calls made so far, in order.
func (g *groupedStart) made() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.calls)
}

// layoutOf looks up the layout of the topic.
func (g *groupedStart) layoutOf(context.Context) (*segmentLayout, error) {
	g.record("layout")
	if g.layoutErr != nil {
		return nil, g.layoutErr
	}
	l := &segmentLayout{topic: checkpointTestTopic, epoch: 1}
	for _, id := range g.layout {
		l.active = append(l.active, segment{id: id})
	}
	return l, nil
}

func (g *groupedStart) start(context.Context) (string, *assignment, error) {
	g.record("subscribe")
	return checkpointTestTopic, groupedAssignment(1, g.assigned...), nil
}

func (g *groupedStart) close() { g.record("close") }

// run starts, as NewCheckpointConsumer does with a ConsumerGroup, a checkpoint consumer of string
// values on a new fake client, whose readers come from fr and which starts at from. It returns the
// consumer, which is closed if the start failed, and the failure. A consumer that starts is closed
// when the test ends.
func (g *groupedStart) run(t *testing.T, fr *fakeSegmentReaders, from Checkpoint) (*CheckpointConsumer[string],
	error) {
	t.Helper()
	cc := newTestCheckpointConsumer(newFakeQueueClient(), fr,
		CheckpointConsumerOptions{StartPosition: from, ConsumerGroup: "g"})
	started, err := startGroupedCheckpointConsumer(testContext(t), cc, g, g.layoutOf)
	if err != nil {
		require.Nil(t, started)
		return cc, err
	}
	require.Same(t, cc, started)
	t.Cleanup(func() { _ = cc.Close() })
	return cc, nil
}

// startGroupedConsumer starts, as NewCheckpointConsumer does with a ConsumerGroup, a checkpoint
// consumer that starts at from, on a topic of the segments ids, which its session assigns to it at
// epoch 1. It is closed when the test ends.
func startGroupedConsumer(t *testing.T, fr *fakeSegmentReaders, from Checkpoint,
	ids ...int64) *CheckpointConsumer[string] {
	t.Helper()
	cc, err := (&groupedStart{layout: ids, assigned: ids}).run(t, fr, from)
	require.NoError(t, err)
	return cc
}

func TestCheckpointGroupedReadsSegmentsIndependently(t *testing.T) {
	fr := newFakeSegmentReaders()
	// Segment 1 is a sealed parent of 2 in the topic, but a group's assignment says nothing of that.
	cc := startGroupedConsumer(t, fr, EarliestCheckpoint(), 1, 2)

	assert.Equal(t, 1, fr.attempts(1))
	assert.Equal(t, 1, fr.attempts(2), "the child is not held for its parent")
	assert.Equal(t, map[int64]pulsar.MessageID{1: pulsar.EarliestMessageID(), 2: pulsar.EarliestMessageID()},
		positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointGroupedRebalance(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := startGroupedConsumer(t, fr, EarliestCheckpoint(), 1, 2)
	gone := fr.reader(2)

	cc.onAssignment(groupedAssignment(1, 1))
	require.Eventually(t, gone.isClosed, queueTestWait, time.Millisecond, "an equal epoch replaces the target")
	assert.Equal(t, map[int64]pulsar.MessageID{1: pulsar.EarliestMessageID()}, positionsIn(t, cc.Checkpoint()))

	cc.onAssignment(&assignment{epoch: 0, segments: groupedAssignment(0, 3).segments})
	assert.Never(t, func() bool { return fr.attempts(3) > 0 }, 5*testProbeInterval, testProbeInterval,
		"an older epoch is ignored")
}

func TestCheckpointGroupedLatestResolvesPerSegment(t *testing.T) {
	fr := newFakeSegmentReaders()
	last1 := pulsar.NewMessageID(7, 3, -1, 0)
	fr.setLastID(1, last1)
	cc := startGroupedConsumer(t, fr, Checkpoint{}, 1)
	assert.Equal(t, map[int64]pulsar.MessageID{1: last1}, positionsIn(t, cc.Checkpoint()),
		"a segment of the topic when the consumer is created resolves when it attaches")

	// Segment 3 is created after the consumer, as by a split of segment 1.
	cc.onAssignment(groupedAssignment(2, 1, 3))
	require.Eventually(t, func() bool { return fr.attempts(3) == 1 }, queueTestWait, time.Millisecond)
	assert.Equal(t, []pulsar.MessageID{pulsar.EarliestMessageID()}, fr.startsOf(3),
		"a segment created after the consumer is read from its first message")
	assert.Zero(t, fr.lastIDCalls(3), "the latest position of a segment created later is not resolved")
	assert.Equal(t, map[int64]pulsar.MessageID{1: last1, 3: pulsar.EarliestMessageID()},
		positionsIn(t, cc.Checkpoint()))
}

func TestCheckpointGroupedLatestCoversTheLayoutAtCreation(t *testing.T) {
	fr := newFakeSegmentReaders()
	last1, last2 := pulsar.NewMessageID(7, 3, -1, 0), pulsar.NewMessageID(8, 5, -1, 0)
	fr.setLastID(1, last1)
	fr.setLastID(2, last2)
	g := &groupedStart{layout: []int64{1, 2}, assigned: []int64{1}}
	cc, err := g.run(t, fr, LatestCheckpoint())
	require.NoError(t, err)
	assert.Equal(t, []string{"layout", "subscribe"}, g.made(), "the layout is looked up once, before the subscribe")
	assert.Equal(t, []pulsar.MessageID{last1}, fr.startsOf(1))
	assert.Equal(t, 1, fr.lastIDCalls(1))
	assert.Zero(t, fr.lastIDCalls(2), "a segment is resolved only once it is assigned")

	// A rebalance moves segment 2, which existed when the consumer was created, to the consumer, and
	// a split has created segment 3 since.
	cc.onAssignment(groupedAssignment(2, 1, 2, 3))
	require.Eventually(t, func() bool { return fr.attempts(2) == 1 && fr.attempts(3) == 1 },
		queueTestWait, time.Millisecond)
	assert.Equal(t, []pulsar.MessageID{last2}, fr.startsOf(2),
		"a segment of the layout at creation starts after its last message when it attaches")
	assert.Equal(t, []pulsar.MessageID{pulsar.EarliestMessageID()}, fr.startsOf(3),
		"a segment created after the consumer is read from its first message")
	assert.Equal(t, 1, fr.lastIDCalls(1))
	assert.Equal(t, 1, fr.lastIDCalls(2))
	assert.Zero(t, fr.lastIDCalls(3), "the latest position of a segment created later is not resolved")
	assert.Equal(t, map[int64]pulsar.MessageID{1: last1, 2: last2, 3: pulsar.EarliestMessageID()},
		positionsIn(t, cc.Checkpoint()))
	assert.Equal(t, []string{"layout", "subscribe"}, g.made(), "the layout is not looked up again")
}

func TestCheckpointGroupedStartLooksUpLayoutForLatestOnly(t *testing.T) {
	stored := newCheckpoint(map[int64]pulsar.MessageID{1: pulsar.NewMessageID(5, 5, -1, 0)})
	for _, tc := range []struct {
		name string
		from Checkpoint
	}{
		{name: "earliest", from: EarliestCheckpoint()},
		{name: "stored checkpoint", from: stored},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fr := newFakeSegmentReaders()
			g := &groupedStart{layout: []int64{1, 2}, assigned: []int64{1, 2}}
			cc, err := g.run(t, fr, tc.from)
			require.NoError(t, err)
			assert.Equal(t, []string{"subscribe"}, g.made(), "no layout lookup")
			assert.Equal(t, tc.from, cc.from, "the start position is kept")
			for _, id := range []int64{1, 2} {
				assert.Equal(t, []pulsar.MessageID{tc.from.startFor(id)}, fr.startsOf(id))
				assert.Zero(t, fr.lastIDCalls(id))
			}
		})
	}
}

func TestCheckpointGroupedStartFailsOnLayoutLookup(t *testing.T) {
	fr := newFakeSegmentReaders()
	lookupErr := newError(CategoryTimeout, "timed out resolving topic", nil)
	g := &groupedStart{layoutErr: lookupErr, assigned: []int64{1}}
	cc, err := g.run(t, fr, Checkpoint{})

	require.ErrorIs(t, err, lookupErr)
	assert.Equal(t, []string{"layout", "close"}, g.made(), "the session is closed without subscribing")
	assert.True(t, cc.isClosed())
	assert.False(t, isChild(cc.client, cc), "the client does not own the consumer")
	assert.Zero(t, fr.attempts(1), "no reader opens")
	_, err = cc.Receive(testContext(t))
	assert.ErrorIs(t, err, ErrAlreadyClosed)
}

func TestCheckpointCurrentLayoutClosesItsWatch(t *testing.T) {
	f := newDagWatchFakes(true)
	c := &Client{
		internals: &v5bridge.ClientInternals{
			LookupService:    f.lookup,
			CnxPool:          f.pool,
			RPCClient:        &fakeRPC{},
			Logger:           log.DefaultNopLogger(),
			OperationTimeout: dagWatchWait,
		},
		children: make(map[child]struct{}),
	}
	type result struct {
		layout *segmentLayout
		err    error
	}
	res := make(chan result, 1)
	go func() {
		l, err := currentLayout(context.Background(), c, "orders")
		res <- result{layout: l, err: err}
	}()

	cnx, lookup := f.awaitLookup(t, 0)
	assert.Equal(t, "orders", lookup.GetTopic())
	assert.True(t, lookup.GetCreateIfMissing(), "the topic is created if it does not exist")
	id := lookup.GetSessionId()
	cnx.handler(id).HandleScalableCommand(layoutUpdate(id, 4))
	var r result
	select {
	case r = <-res:
	case <-time.After(dagWatchWait):
		require.FailNow(t, "currentLayout did not return")
	}
	require.NoError(t, r.err)
	assert.Equal(t, dagWatchTestTopic, r.layout.topic)
	assert.Equal(t, uint64(4), r.layout.epoch)
	closes := cnx.closes()
	require.Len(t, closes, 1, "the DAG watch is closed")
	assert.Equal(t, id, closes[0].GetSessionId())
	assert.False(t, cnx.registered(id))
}

func TestCheckpointCloseClosesSession(t *testing.T) {
	fr := newFakeSegmentReaders()
	cc := newTestCheckpointConsumer(newFakeQueueClient(), fr,
		CheckpointConsumerOptions{StartPosition: EarliestCheckpoint()})
	session := &fakeCheckpointFeed{fr: fr}
	cc.feed = session
	require.NoError(t, cc.start(testContext(t), checkpointTestTopic, targetOfAssignment(groupedAssignment(1, 1, 2))))

	require.NoError(t, cc.Close())
	assert.Equal(t, int32(1), session.closes.Load())
	assert.Equal(t, int32(0), session.openAtClose.Load(), "every reader is closed before the session")
}
