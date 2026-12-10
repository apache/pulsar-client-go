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
}

func newFakeSegmentReaders() *fakeSegmentReaders {
	return &fakeSegmentReaders{
		readers:  make(map[int64][]*fakeSegmentReader),
		starts:   make(map[int64][]pulsar.MessageID),
		failNext: make(map[int64][]error),
		held:     make(map[int64]chan struct{}),
		waiting:  make(map[int64]chan struct{}),
		lastIDs:  make(map[int64]pulsar.MessageID),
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
	if id, ok := fr.lastIDs[seg.id]; ok {
		return id, nil
	}
	return nil, newError(CategoryUnknown, fmt.Sprintf("no last id for segment %d", seg.id), nil)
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
	mu      sync.Mutex
	msgs    []pulsar.Message
	changed chan struct{} // closed and replaced when a message is delivered
	hasNext bool
	end     bool
	closes  int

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

// closeOnItsOwn makes Next fail, as v4 does once it gives up reconnecting a reader, which it then
// closes on its own.
func (f *fakeSegmentReader) closeOnItsOwn() { f.lostOnce.Do(func() { close(f.lost) }) }

// setEnd sets what ReachedEndOfTopic reports.
func (f *fakeSegmentReader) setEnd(end bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.end = end
}

// setHasNext sets what HasNext reports.
func (f *fakeSegmentReader) setHasNext(hasNext bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hasNext = hasNext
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
		f.mu.Unlock()
		select {
		case <-changed:
		case <-f.lost:
		case <-f.closed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (f *fakeSegmentReader) HasNext() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hasNext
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
