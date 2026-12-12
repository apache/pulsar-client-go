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
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// streamQuiet is how long a test waits to see that something does not happen.
const streamQuiet = 200 * time.Millisecond

func TestStreamAssignmentIgnoresStaleEpoch(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(5, 1), StreamConsumerOptions{})

	s.onAssignment(streamAssignment(4, 2))
	assert.Never(t, func() bool { return fr.attempts(2) > 0 }, streamQuiet, 10*time.Millisecond,
		"an assignment of an older epoch is ignored")

	s.onAssignment(streamAssignment(5, 1, 2))
	requireAttached(t, s, 1, 2)
	assert.Equal(t, 1, fr.attempts(1))
}

func TestStreamAssignmentLeavesUnchangedSegments(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, exclusiveSegment(1), sharedSegment(2)),
		StreamConsumerOptions{})
	r1, r2 := fr.receiver(1), fr.receiver(2)
	undisturbed := func() bool {
		return fr.attempts(1) == 1 && fr.attempts(2) == 1 && !r1.isClosed() && !r2.isClosed() &&
			!isDraining(s, 1) && !isDraining(s, 2)
	}

	// The same assignment, as new values.
	s.onAssignment(newStreamAssignment(1, exclusiveSegment(1), sharedSegment(2)))
	assert.Never(t, func() bool { return !undisturbed() }, streamQuiet, 10*time.Millisecond)

	// A rebalance that adds a segment leaves the others alone as well.
	s.onAssignment(newStreamAssignment(1, exclusiveSegment(1), sharedSegment(2), exclusiveSegment(3)))
	requireAttached(t, s, 1, 2, 3)
	assert.True(t, undisturbed())
}

func TestStreamAssignmentDrainsRemovedSegment(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	ctx := testContext(t)
	r2 := fr.receiver(2)
	sc2 := streamSegmentOf(s, 2)
	m := streamDeliver(t, s, r2, pulsar.NewMessageID(22, 1, -1, 0))

	s.onAssignment(streamAssignment(1, 1))
	requireDraining(t, s, 2)
	r2.deliver(pulsar.NewMessageID(22, 2, -1, 0), "late")
	short, cancel := context.WithTimeout(ctx, streamQuiet)
	defer cancel()
	_, err := s.Receive(short)
	require.ErrorIs(t, err, context.DeadlineExceeded, "nothing more is delivered from a draining segment")
	assert.False(t, r2.isClosed(), "the drain waits for the acknowledgment of what was delivered")
	assert.Empty(t, r2.cumulativeAcked(), "a drain acknowledges nothing on its own")
	assert.Empty(t, r2.acked(), "a drain acknowledges nothing on its own")

	require.NoError(t, s.AckCumulative(ctx, m.ID()))
	assert.Equal(t, []pulsar.MessageID{m.ID().v4ID()}, r2.cumulativeAcked())
	require.Eventually(t, func() bool { return r2.isClosed() && !isDraining(s, 2) }, queueTestWait, time.Millisecond)
	assert.Equal(t, 1, r2.closeCount())
	assert.Zero(t, inflightAcksOf(s, sc2))
	assert.Equal(t, []int64{1}, streamAttached(s), "segment 2 is no longer attached")
	assert.False(t, fr.receiver(1).isClosed())
	assert.Equal(t, 1, fr.attempts(2), "a detached segment is not subscribed again")
}

func TestStreamDrainWaitsForQueuedMessages(t *testing.T) {
	for _, seg2 := range []assignedSegment{exclusiveSegment(2), sharedSegment(2)} {
		t.Run(segmentMode(seg2), func(t *testing.T) {
			fr := newFakeReceivers()
			s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, exclusiveSegment(1), seg2),
				StreamConsumerOptions{})
			ctx := testContext(t)
			r2 := fr.receiver(2)
			sc2 := streamSegmentOf(s, 2)
			a := pulsar.NewMessageID(22, 1, -1, 0)
			b := pulsar.NewMessageID(22, 2, -1, 0)
			r2.deliver(a, "a")
			r2.deliver(b, "b")
			require.Eventually(t, func() bool { return queuedMessages(s) == 2 }, queueTestWait, time.Millisecond)

			s.onAssignment(newStreamAssignment(2, exclusiveSegment(1)))
			requireDraining(t, s, 2)
			ma, err := s.Receive(ctx)
			require.NoError(t, err)
			mb, err := s.Receive(ctx)
			require.NoError(t, err)
			assert.Equal(t, a, ma.ID().v4ID(), "the messages queued before the drain are still received")
			assert.Equal(t, b, mb.ID().v4ID(), "the messages queued before the drain are still received")

			require.NoError(t, s.AckCumulative(ctx, ma.ID()))
			assert.Never(t, r2.isClosed, streamQuiet, 10*time.Millisecond,
				"the drain waits for the acknowledgment of every queued message")
			require.NoError(t, s.AckCumulative(ctx, mb.ID()))
			require.Eventually(t, r2.isClosed, queueTestWait, time.Millisecond)
			assert.Equal(t, 1, r2.closeCount())
			if seg2.shared() {
				assert.Equal(t, []pulsar.MessageID{a, b}, r2.acked())
			} else {
				assert.Equal(t, []pulsar.MessageID{a, b}, r2.cumulativeAcked())
			}
			assert.Zero(t, inflightAcksOf(s, sc2))
		})
	}
}

// TestStreamDrainCompletesAfterSharedRedelivery drains a shared segment whose last message is a
// redelivery, with a lower position than the messages delivered before it, as when the broker
// replays the messages of a consumer that left the segment and the controller then gives the
// segment to this consumer alone. Acknowledging that message, or a message received after it from
// another segment, whose vector holds that lower position, acknowledges them all.
func TestStreamDrainCompletesAfterSharedRedelivery(t *testing.T) {
	d0 := pulsar.NewMessageID(11, 0, -1, 0)
	d1 := pulsar.NewMessageID(11, 1, -1, 0)
	d2 := pulsar.NewMessageID(11, 2, -1, 0)
	for _, tt := range []struct {
		name    string
		through bool // acknowledge a message received from segment 2 during the drain
	}{
		{name: "acknowledged before the drain"},
		{name: "acknowledged through another segment", through: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fr := newFakeReceivers()
			s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1), exclusiveSegment(2)),
				StreamConsumerOptions{})
			ctx := testContext(t)
			r1 := fr.receiver(1)
			streamDeliver(t, s, r1, d1)
			streamDeliver(t, s, r1, d2)
			m0 := streamDeliver(t, s, r1, d0)
			if !tt.through {
				require.NoError(t, s.AckCumulative(ctx, m0.ID()))
			}

			s.onAssignment(newStreamAssignment(2, exclusiveSegment(2)))
			if tt.through {
				requireDraining(t, s, 1)
				e := streamDeliver(t, s, fr.receiver(2), pulsar.NewMessageID(22, 1, -1, 0))
				require.Equal(t, d0, e.ID().positions[1], "the vector holds the latest message delivered from segment 1")
				require.NoError(t, s.AckCumulative(ctx, e.ID()))
			}
			require.Eventually(t, func() bool { return r1.isClosed() && !isDraining(s, 1) }, queueTestWait,
				time.Millisecond, "the drain completes")
			assert.Equal(t, []pulsar.MessageID{d1, d2, d0}, r1.acked())
		})
	}
}

// TestStreamDrainCompletesAfterExclusiveReplay drains a segment owned alone while the broker replays
// it: messages 3 to 6 are queued, then 3 and 4 again, as after a reconnect of its v4 consumer. The
// drain waits for an acknowledgment that covers message 6, and acknowledging the replayed message 4
// covers it, since 5 and 6 were received before it.
func TestStreamDrainCompletesAfterExclusiveReplay(t *testing.T) {
	d := func(entry int64) pulsar.MessageID { return pulsar.NewMessageID(11, entry, -1, 0) }
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	ctx := testContext(t)
	r1 := fr.receiver(1)
	streamDeliver(t, s, r1, d(3))
	m4 := streamDeliver(t, s, r1, d(4)).ID()
	streamDeliver(t, s, r1, d(5))
	streamDeliver(t, s, r1, d(6))
	streamDeliver(t, s, r1, d(3))
	replayed := streamDeliver(t, s, r1, d(4))

	s.onAssignment(streamAssignment(2, 2))
	requireDraining(t, s, 1)
	require.NoError(t, s.AckCumulative(ctx, m4))
	assert.Never(t, func() bool { return r1.isClosed() || !isDraining(s, 1) }, streamQuiet,
		10*time.Millisecond, "messages 5 and 6 are still queued, so the drain goes on")

	require.NoError(t, s.AckCumulative(ctx, replayed.ID()))
	require.Eventually(t, func() bool { return r1.isClosed() && !isDraining(s, 1) }, queueTestWait,
		time.Millisecond, "the drain completes")
	assert.Equal(t, []pulsar.MessageID{d(4), d(6)}, r1.cumulativeAcked(),
		"acknowledging the replayed message covers the messages received before it")
}

func TestStreamModeFlipResubscribesAfterDrain(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
	ctx := testContext(t)
	exclusive := fr.receiver(1)
	m := streamDeliver(t, s, exclusive, pulsar.NewMessageID(11, 1, -1, 0))

	// Exclusive -> shared.
	s.onAssignment(newStreamAssignment(1, sharedSegment(1)))
	requireDraining(t, s, 1)
	assert.Never(t, func() bool { return fr.attempts(1) != 1 || exclusive.isClosed() }, streamQuiet,
		10*time.Millisecond, "the segment is subscribed again only once its drain is done")
	require.NoError(t, s.AckCumulative(ctx, m.ID()))
	assert.Equal(t, []pulsar.MessageID{m.ID().v4ID()}, exclusive.cumulativeAcked())
	requireReattached(t, s, fr, 1, exclusive)
	assert.Equal(t, 2, fr.attempts(1))
	assert.True(t, fr.streamSegment(1).shared(), "the segment is subscribed again in the new mode")
	assert.Equal(t, 1, exclusive.closeCount())

	// Shared -> Exclusive.
	shared := fr.receiver(1)
	m2 := streamDeliver(t, s, shared, pulsar.NewMessageID(11, 2, -1, 0))
	s.onAssignment(streamAssignment(1, 1))
	requireDraining(t, s, 1)
	assert.Never(t, func() bool { return fr.attempts(1) != 2 || shared.isClosed() }, streamQuiet,
		10*time.Millisecond, "the segment is subscribed again only once its drain is done")
	require.NoError(t, s.AckCumulative(ctx, m2.ID()))
	assert.Equal(t, []pulsar.MessageID{m2.ID().v4ID()}, shared.acked())
	assert.Empty(t, shared.cumulativeAcked())
	requireReattached(t, s, fr, 1, shared)
	assert.Equal(t, 3, fr.attempts(1))
	assert.False(t, fr.streamSegment(1).shared(), "the segment is subscribed again in the new mode")
	assert.Equal(t, 1, shared.closeCount())
}

func TestStreamModeFlipSkipsSupersededSuccessor(t *testing.T) {
	for _, tt := range []struct {
		name       string
		superseded *assignment // arrives while the flip of segment 1 to shared drains
		attached   []int64     // once the next round has applied it
		attempts   int         // the subscribes of segment 1 in all
	}{
		{name: "kept exclusive", superseded: streamAssignment(2, 1), attached: []int64{1}, attempts: 2},
		{name: "dropped", superseded: streamAssignment(2, 2), attached: []int64{2}, attempts: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fr := newFakeReceivers()
			s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
			exclusive := fr.receiver(1)
			m := streamDeliver(t, s, exclusive, pulsar.NewMessageID(11, 1, -1, 0))

			s.onAssignment(newStreamAssignment(1, sharedSegment(1)))
			requireDraining(t, s, 1)
			s.onAssignment(tt.superseded)
			require.NoError(t, s.AckCumulative(testContext(t), m.ID()))
			require.Eventually(t, exclusive.isClosed, queueTestWait, time.Millisecond)
			requireAttached(t, s, tt.attached...)
			assert.Never(t, func() bool { return fr.attempts(1) != tt.attempts }, streamQuiet, 10*time.Millisecond,
				"the successor of a flip that a newer assignment superseded is never subscribed")
			assert.False(t, fr.streamSegment(1).shared(), "segment 1 is never subscribed as shared")
			assert.False(t, isDraining(s, 1))
		})
	}
}

func TestStreamReconcileAttachesWithoutWaitingForOtherDrains(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	r2 := fr.receiver(2)
	m := streamDeliver(t, s, r2, pulsar.NewMessageID(22, 1, -1, 0))

	s.onAssignment(streamAssignment(2, 1, 3))
	requireAttached(t, s, 1, 3)
	assert.True(t, isDraining(s, 2), "segment 3 is attached while segment 2 still drains")
	assert.False(t, r2.isClosed())

	require.NoError(t, s.AckCumulative(testContext(t), m.ID()))
	require.Eventually(t, r2.isClosed, queueTestWait, time.Millisecond)
}

func TestStreamReconcileCoalescesDuringDrain(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	r2 := fr.receiver(2)
	m := streamDeliver(t, s, r2, pulsar.NewMessageID(22, 1, -1, 0))

	s.onAssignment(streamAssignment(2, 1))
	requireDraining(t, s, 2)
	s.onAssignment(streamAssignment(3, 1, 3))
	s.onAssignment(streamAssignment(4, 1, 4))
	assert.Never(t, func() bool { return fr.attempts(3) > 0 || fr.attempts(4) > 0 }, streamQuiet,
		10*time.Millisecond, "the next reconcile waits until the drains of the current one are done")

	require.NoError(t, s.AckCumulative(testContext(t), m.ID()))
	requireAttached(t, s, 1, 4)
	assert.True(t, r2.isClosed())
	assert.Zero(t, fr.attempts(3), "an assignment replaced while a reconcile waits is never applied")
}

func TestStreamReconcileRetriesFailedSubscribe(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
	fr.fail(3, newError(CategoryNotConnected, "connection lost", nil))

	s.onAssignment(streamAssignment(2, 1, 3))
	requireAttached(t, s, 1, 3)
	assert.Equal(t, 2, fr.attempts(3), "the failed subscribe is retried")
	assert.Equal(t, 1, fr.attempts(1))
}

func TestStreamSegmentLostResubscribes(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	lost := fr.receiver(1)

	lost.Close() // Receive fails, as v4 does when it gives up reconnecting
	requireReattached(t, s, fr, 1, lost)
	assert.Equal(t, 2, fr.attempts(1))
	assert.Equal(t, 1, fr.attempts(2))
	assert.False(t, fr.receiver(2).isClosed())

	id := pulsar.NewMessageID(11, 1, -1, 0)
	m := streamDeliver(t, s, fr.receiver(1), id)
	assert.Equal(t, map[int64]pulsar.MessageID{1: id}, m.ID().positions)
}

func TestStreamStartUsesLatestAssignment(t *testing.T) {
	busy := newError(CategoryConsumerBusy, "rebalancing", nil)
	alwaysBusy := slices.Repeat([]error{busy}, 100)

	t.Run("failing segment removed", func(t *testing.T) {
		fr := newFakeReceivers()
		fr.fail(1, alwaysBusy...)
		s := newFakeStreamConsumer(newFakeQueueClient(), fr, StreamConsumerOptions{})
		t.Cleanup(func() { _ = s.Close() })
		initial := streamAssignment(1, 1)
		s.onAssignment(initial)
		started := make(chan error, 1)
		go func() { started <- s.start(testContext(t), streamTestTopic, initial) }()

		require.Eventually(t, func() bool { return fr.attempts(1) > 0 }, queueTestWait, time.Millisecond)
		s.onAssignment(streamAssignment(1, 2))
		require.NoError(t, <-started)
		assert.Equal(t, []int64{2}, streamAttached(s))
		assert.Nil(t, streamSegmentOf(s, 1), "a segment that left the assignment is no longer tracked")
		attempts := fr.attempts(1)
		assert.Never(t, func() bool { return fr.attempts(1) != attempts }, streamQuiet, 10*time.Millisecond,
			"a segment that left the assignment is not subscribed again")
	})
	t.Run("attached segment removed", func(t *testing.T) {
		fr := newFakeReceivers()
		fr.fail(2, alwaysBusy...)
		s := newFakeStreamConsumer(newFakeQueueClient(), fr, StreamConsumerOptions{})
		t.Cleanup(func() { _ = s.Close() })
		initial := streamAssignment(1, 1, 2)
		s.onAssignment(initial)
		started := make(chan error, 1)
		go func() { started <- s.start(testContext(t), streamTestTopic, initial) }()

		require.Eventually(t, func() bool { return fr.receiver(1) != nil && fr.attempts(2) > 0 }, queueTestWait,
			time.Millisecond)
		s.onAssignment(streamAssignment(1, 3))
		require.NoError(t, <-started)
		assert.Equal(t, []int64{3}, streamAttached(s))
		assert.True(t, fr.receiver(1).isClosed(), "nothing was delivered, so the drain completes at once")
		assert.Equal(t, 1, fr.receiver(1).closeCount())
		assert.False(t, isDraining(s, 1))
	})
	t.Run("mode flip", func(t *testing.T) {
		fr := newFakeReceivers()
		waiting, release := fr.hold(2)
		defer release()
		s := newFakeStreamConsumer(newFakeQueueClient(), fr, StreamConsumerOptions{})
		t.Cleanup(func() { _ = s.Close() })
		initial := streamAssignment(1, 1, 2)
		s.onAssignment(initial)
		started := make(chan error, 1)
		go func() { started <- s.start(testContext(t), streamTestTopic, initial) }()

		<-waiting
		require.Eventually(t, func() bool { return fr.receiver(1) != nil }, queueTestWait, time.Millisecond)
		exclusive := fr.receiver(1)
		s.onAssignment(newStreamAssignment(1, sharedSegment(1), exclusiveSegment(2)))
		release()
		require.NoError(t, <-started)
		assert.Equal(t, []int64{1, 2}, streamAttached(s))
		assert.Equal(t, 2, fr.attempts(1))
		assert.True(t, fr.streamSegment(1).shared(), "start attaches the segment in the mode of the newest assignment")
		assert.True(t, exclusive.isClosed())
		assert.Equal(t, 1, exclusive.closeCount())
	})
}

func TestStreamCloseDuringDrain(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, exclusiveSegment(1), sharedSegment(2)),
		StreamConsumerOptions{})
	r2 := fr.receiver(2)
	streamDeliver(t, s, r2, pulsar.NewMessageID(22, 1, -1, 0))
	s.onAssignment(newStreamAssignment(2, exclusiveSegment(1)))
	requireDraining(t, s, 2)

	began := time.Now()
	require.NoError(t, s.Close())
	assert.Less(t, time.Since(began), time.Second, "Close does not wait for a drain")
	assert.Equal(t, 1, r2.closeCount())
	assert.Empty(t, r2.acked(), "Close acknowledges nothing")
	assert.Empty(t, r2.cumulativeAcked(), "Close acknowledges nothing")
	assert.Equal(t, 1, fr.receiver(1).closeCount())
	assert.Equal(t, 0, streamSessionOf(s).openAtClose(), "the session closes after the segment consumers")
}

func TestStreamStalledDrainWarns(t *testing.T) {
	fr := newFakeReceivers()
	logs := &countingLogs{}
	c := newFakeQueueClient()
	c.internals.Logger = log.NewLoggerWithSlog(slog.New(logs.handler()))
	s := newFakeStreamConsumer(c, fr, StreamConsumerOptions{})
	s.drainWarnInterval = 20 * time.Millisecond
	require.NoError(t, s.start(testContext(t), streamTestTopic, streamAssignment(1, 1, 2)))
	t.Cleanup(func() { _ = s.Close() })
	streamDeliver(t, s, fr.receiver(2), pulsar.NewMessageID(22, 1, -1, 0))

	s.onAssignment(streamAssignment(2, 1))
	requireDraining(t, s, 2)
	assert.Eventually(t, func() bool { return logs.count(slog.LevelWarn, "drain", "segmentID", int64(2)) >= 2 },
		time.Second, 5*time.Millisecond, "a stalled drain warns repeatedly")
	assert.False(t, fr.receiver(2).isClosed(), "a drain has no time limit")
}

func TestStreamDrainedSegmentLeavesVector(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	ctx := testContext(t)
	r1, r2 := fr.receiver(1), fr.receiver(2)
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	streamDeliver(t, s, r1, a1)
	mb := streamDeliver(t, s, r2, b)

	s.onAssignment(streamAssignment(2, 1))
	requireDraining(t, s, 2)
	a2 := pulsar.NewMessageID(11, 2, -1, 0)
	m2 := streamDeliver(t, s, r1, a2)
	assert.Equal(t, map[int64]pulsar.MessageID{1: a2, 2: b}, m2.ID().positions, "the vector covers a draining segment")

	require.NoError(t, s.AckCumulative(ctx, mb.ID()))
	require.Eventually(t, func() bool { return r2.isClosed() && !isDraining(s, 2) }, queueTestWait, time.Millisecond)
	a3 := pulsar.NewMessageID(11, 3, -1, 0)
	m3 := streamDeliver(t, s, r1, a3)
	assert.Equal(t, map[int64]pulsar.MessageID{1: a3}, m3.ID().positions, "a drained segment leaves the vector")
}

func TestStreamAckCumulativeIgnoresPositionsFromBeforeModeFlip(t *testing.T) {
	d1 := pulsar.NewMessageID(11, 1, -1, 0)
	d2 := pulsar.NewMessageID(11, 2, -1, 0)

	t.Run("mode flip", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
		ctx := testContext(t)
		shared := fr.receiver(1)
		m1 := streamDeliver(t, s, shared, d1)
		m2 := streamDeliver(t, s, shared, d2)

		s.onAssignment(streamAssignment(1, 1))
		requireDraining(t, s, 1)
		require.NoError(t, s.AckCumulative(ctx, m2.ID()))
		assert.Equal(t, []pulsar.MessageID{d1, d2}, shared.acked(), "the draining consumer acknowledges its messages")
		requireReattached(t, s, fr, 1, shared)
		exclusive := fr.receiver(1)
		require.False(t, fr.streamSegment(1).shared())

		require.NoError(t, s.AckCumulative(ctx, m1.ID()))
		require.NoError(t, s.AckCumulative(ctx, m2.ID()))
		assert.Empty(t, exclusive.cumulativeAcked(), "a position from before the flip is not sent to the new consumer")
		assert.Empty(t, exclusive.acked(), "a position from before the flip is not sent to the new consumer")
		assert.Equal(t, []pulsar.MessageID{d1, d2}, shared.acked())
		assert.Empty(t, shared.cumulativeAcked())
	})
	t.Run("lost segment", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
		ctx := testContext(t)
		lost := fr.receiver(1)
		m1 := streamDeliver(t, s, lost, d1)

		lost.Close()
		requireReattached(t, s, fr, 1, lost)
		next := fr.receiver(1)
		require.NoError(t, s.AckCumulative(ctx, m1.ID()))
		assert.Empty(t, next.cumulativeAcked(), "a position from the lost consumer is not sent to the new one")
		assert.Empty(t, next.acked(), "a position from the lost consumer is not sent to the new one")
		assert.Empty(t, lost.cumulativeAcked())

		// The new consumer redelivers the message, which is acknowledged on it.
		redelivered := streamDeliver(t, s, next, d1)
		require.NoError(t, s.AckCumulative(ctx, redelivered.ID()))
		assert.Equal(t, []pulsar.MessageID{d1}, next.cumulativeAcked())
	})
}

func TestStreamDrainWaitsForInflightAck(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{name: "ack succeeds"},
		{name: "ack fails", err: errors.New("consumer state is closed")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fr := newFakeReceivers()
			s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
			r2 := fr.receiver(2)
			sc2 := streamSegmentOf(s, 2)
			m := streamDeliver(t, s, r2, pulsar.NewMessageID(22, 1, -1, 0))
			entered, release := make(chan struct{}), make(chan struct{})
			r2.setAckHook(func() error {
				close(entered)
				<-release
				return tt.err
			})
			acked := make(chan error, 1)
			go func() { acked <- s.AckCumulative(context.Background(), m.ID()) }()

			<-entered
			s.onAssignment(streamAssignment(2, 1))
			requireDraining(t, s, 2)
			assert.Never(t, r2.isClosed, streamQuiet, 10*time.Millisecond,
				"the drain waits for the acknowledgments in flight")
			close(release)
			err := <-acked
			if tt.err != nil {
				assert.ErrorIs(t, err, tt.err, "the failure on a draining segment is returned")
			} else {
				assert.NoError(t, err)
			}
			require.Eventually(t, r2.isClosed, queueTestWait, time.Millisecond)
			assert.Equal(t, 1, r2.closeCount())
			assert.Zero(t, inflightAcksOf(s, sc2))
		})
	}
}

// TestStreamTxnAckCompletesDrain drains a segment owned alone whose messages are acknowledged only
// in a transaction: the transactional acknowledgment counts for the drain, as a plain one does.
func TestStreamTxnAckCompletesDrain(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	ctx := testContext(t)
	txn := &Transaction{v4: &fakeV4Transaction{}}
	r2 := fr.receiver(2)
	sc2 := streamSegmentOf(s, 2)
	first := streamDeliver(t, s, r2, pulsar.NewMessageID(22, 1, -1, 0))
	highest := streamDeliver(t, s, r2, pulsar.NewMessageID(22, 2, -1, 0))

	s.onAssignment(streamAssignment(2, 1))
	requireDraining(t, s, 2)
	require.NoError(t, s.AckCumulativeWithTxn(ctx, first.ID(), txn))
	assert.Never(t, r2.isClosed, streamQuiet, 10*time.Millisecond,
		"the drain waits for the acknowledgment of the highest message")

	require.NoError(t, s.AckCumulativeWithTxn(ctx, highest.ID(), txn))
	require.Eventually(t, func() bool { return r2.isClosed() && !isDraining(s, 2) }, queueTestWait,
		time.Millisecond, "the drain completes")
	assert.Len(t, r2.cumulativeTxnAcked(), 2)
	assert.Empty(t, r2.cumulativeAcked(), "no plain ack was sent")
	assert.Zero(t, inflightAcksOf(s, sc2))
}

// exclusiveSegment returns segment id, which the consumer owns alone.
func exclusiveSegment(id int64) assignedSegment { return streamAssignment(0, id).segments[0] }

// newStreamAssignment returns an assignment at epoch of segs.
func newStreamAssignment(epoch uint64, segs ...assignedSegment) *assignment {
	return &assignment{epoch: epoch, segments: segs}
}

// streamAttached returns the ids of the segments of s with a working consumer, sorted.
func streamAttached[T any](s *StreamConsumer[T]) []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]int64, 0, len(s.segs))
	for id := range s.segs {
		if s.segmentLocked(id) != nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// requireAttached waits until the segments of s with a working consumer are ids.
func requireAttached[T any](t *testing.T, s *StreamConsumer[T], ids ...int64) {
	t.Helper()
	require.Eventually(t, func() bool { return slices.Equal(streamAttached(s), ids) }, queueTestWait,
		time.Millisecond, "attached %v", ids)
}

// requireReattached waits until segment id of s is attached with a consumer other than old.
func requireReattached[T any](t *testing.T, s *StreamConsumer[T], fr *fakeReceivers, id int64, old *fakeReceiver) {
	t.Helper()
	require.Eventually(t, func() bool {
		r := fr.receiver(id)
		s.mu.Lock()
		defer s.mu.Unlock()
		sc := s.segmentLocked(id)
		return r != old && sc != nil && sc.recv == r
	}, queueTestWait, time.Millisecond, "segment %d attached again", id)
	assert.True(t, old.isClosed())
}

// isDraining reports whether segment id of s drains.
func isDraining[T any](s *StreamConsumer[T], id int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining[id] != nil
}

// requireDraining waits until segment id of s drains.
func requireDraining[T any](t *testing.T, s *StreamConsumer[T], id int64) {
	t.Helper()
	require.Eventually(t, func() bool { return isDraining(s, id) }, queueTestWait, time.Millisecond,
		"segment %d drains", id)
}

// streamSegmentOf returns the attach of segment id of s, attached or draining, or nil.
func streamSegmentOf[T any](s *StreamConsumer[T], id int64) *streamSegment {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sc := s.draining[id]; sc != nil {
		return sc
	}
	return s.segs[id]
}

// inflightAcksOf returns the number of acknowledgments in flight for sc, a segment of s.
func inflightAcksOf[T any](s *StreamConsumer[T], sc *streamSegment) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return sc.inflightAcks
}

// queuedMessages returns the number of messages in the queue of s.
func queuedMessages[T any](s *StreamConsumer[T]) int {
	s.queue.mu.Lock()
	defer s.queue.mu.Unlock()
	return len(s.queue.items)
}

// countingLogs records the logs written through its handlers, for tests to count.
type countingLogs struct {
	mu      sync.Mutex
	records []loggedRecord
}

type loggedRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

func (l *countingLogs) handler() slog.Handler { return countingHandler{logs: l} }

// count returns the number of records at level whose message contains msg, case-insensitively, and
// whose attribute key has value.
func (l *countingLogs) count(level slog.Level, msg, key string, value any) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, r := range l.records {
		if r.level == level && strings.Contains(strings.ToLower(r.msg), msg) && r.attrs[key] == value {
			n++
		}
	}
	return n
}

// countingHandler is a slog.Handler that records into logs.
type countingHandler struct {
	logs  *countingLogs
	attrs []slog.Attr
}

func (h countingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h countingHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any, len(h.attrs)+r.NumAttrs())
	for _, a := range h.attrs {
		attrs[a.Key] = a.Value.Any()
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.logs.mu.Lock()
	defer h.logs.mu.Unlock()
	h.logs.records = append(h.logs.records, loggedRecord{level: r.Level, msg: r.Message, attrs: attrs})
	return nil
}

func (h countingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return countingHandler{logs: h.logs, attrs: append(slices.Clone(h.attrs), attrs...)}
}

func (h countingHandler) WithGroup(string) slog.Handler { return h }
