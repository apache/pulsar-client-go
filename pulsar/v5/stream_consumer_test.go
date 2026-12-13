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
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

const streamTestTopic = "topic://public/default/stream"

func TestSubscribeStreamValidatesOptions(t *testing.T) {
	// Nothing listens on this address, so a check made after network I/O fails differently.
	c, err := NewClient(ClientOptions{URL: "pulsar://127.0.0.1:1", Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	valid := StreamConsumerOptions{Topic: streamTestTopic, Subscription: "sub"}
	tests := []struct {
		name   string
		client *Client
		schema *Schema[string]
		opts   StreamConsumerOptions
	}{
		{name: "nil client", schema: StringSchema(), opts: valid},
		{name: "empty topic", client: c, schema: StringSchema(), opts: StreamConsumerOptions{Subscription: "sub"}},
		{name: "empty subscription", client: c, schema: StringSchema(), opts: StreamConsumerOptions{Topic: streamTestTopic}},
		{name: "nil schema", client: c, opts: valid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := SubscribeStream(ctx, tt.client, tt.schema, tt.opts)
			assert.Nil(t, s)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
		})
	}
}

func TestStreamSegmentOptions(t *testing.T) {
	dec := &MessageDecryptionInfo{ConsumerCryptoFailureAction: 1}
	o := StreamConsumerOptions{
		Topic:                      streamTestTopic,
		Subscription:               "sub",
		Name:                       "c",
		InitialPosition:            SubscriptionPositionEarliest,
		SubscriptionProperties:     map[string]string{"k": "v"},
		ReceiverQueueSize:          50,
		AckGroupTime:               20 * time.Millisecond,
		ReadCompacted:              true,
		ReplicateSubscriptionState: true,
		Decryption:                 dec,
	}
	exclusive := streamAssignment(1, 3).segments[0]
	shared := sharedSegment(4)
	legacy := assignedSegment{id: 5, attachTopic: "persistent://public/default/old-partition-0", legacy: true}

	t.Run("exclusive", func(t *testing.T) {
		v, b := streamSegmentOptions(o, nil, exclusive)
		assert.Equal(t, exclusive.attachTopic, v.Topic)
		assert.Equal(t, "c-seg-3", v.Name)
		assert.Equal(t, pulsar.Exclusive, v.Type)
		assert.Nil(t, v.KeySharedPolicy)
		assert.True(t, v.ReadCompacted)
		assert.False(t, b.EntryBucketDispatch)
		assert.Nil(t, v.Properties)
	})
	t.Run("shared", func(t *testing.T) {
		v, b := streamSegmentOptions(o, nil, shared)
		assert.Equal(t, shared.attachTopic, v.Topic)
		assert.Equal(t, "c-seg-4", v.Name)
		assert.Equal(t, pulsar.KeyShared, v.Type)
		assert.Equal(t, &pulsar.KeySharedPolicy{
			Mode:       pulsar.KeySharedPolicyModeSticky,
			HashRanges: []int{0, 0x7fff, 0x8000, 0xffff},
		}, v.KeySharedPolicy)
		assert.True(t, b.EntryBucketDispatch)
		assert.False(t, v.ReadCompacted, "the broker rejects read-compacted Key_Shared subscriptions")
	})
	t.Run("legacy", func(t *testing.T) {
		v, _ := streamSegmentOptions(o, nil, legacy)
		assert.Equal(t, legacy.attachTopic, v.Topic)
		assert.Equal(t, map[string]string{v5ManagedPropertyKey: v5ManagedPropertyValue}, v.Properties)
	})
	for _, seg := range []assignedSegment{exclusive, shared, legacy} {
		t.Run(fmt.Sprintf("common %d", seg.id), func(t *testing.T) {
			v, _ := streamSegmentOptions(o, nil, seg)
			assert.Equal(t, "sub", v.SubscriptionName)
			assert.Equal(t, pulsar.SubscriptionPositionEarliest, v.SubscriptionInitialPosition)
			assert.Equal(t, o.SubscriptionProperties, v.SubscriptionProperties)
			v.SubscriptionProperties["k"] = "changed"
			assert.Equal(t, "v", o.SubscriptionProperties["k"], "each segment gets a copy of the properties")
			assert.Equal(t, 50, v.ReceiverQueueSize)
			assert.True(t, v.EnableAutoScaledReceiverQueueSize)
			assert.Equal(t, &pulsar.AckGroupingOptions{MaxTime: 20 * time.Millisecond, MaxSize: 1000}, v.AckGroupingOptions)
			assert.True(t, v.EnableBatchIndexAcknowledgment)
			assert.True(t, v.ReplicateSubscriptionState)
			require.NotNil(t, v.Decryption)
			assert.Equal(t, *dec, *v.Decryption)
			assert.NotSame(t, dec, v.Decryption, "each segment gets its own copy of the decryption settings")
			assert.Nil(t, v.DLQ)
			assert.False(t, v.RetryEnable)
		})
	}
}

func TestStreamConsumerName(t *testing.T) {
	c := newFakeQueueClient()
	fr := newFakeReceivers()
	o := StreamConsumerOptions{Topic: streamTestTopic, Subscription: "sub"}
	a := newStreamConsumer(c, StringSchema(), o, fr.subscribeStream, nil)
	b := newStreamConsumer(c, StringSchema(), o, fr.subscribeStream, nil)
	assert.Regexp(t, `^v5-stream-[a-z2-7]{8}$`, a.Name())
	assert.Regexp(t, `^v5-stream-[a-z2-7]{8}$`, b.Name())
	assert.NotEqual(t, a.Name(), b.Name())
	// newStreamConsumer resolves the name once, so the session, which SubscribeStream creates with
	// Name(), and the segment consumers, named from the options, share it.
	name := a.Name()
	assert.Equal(t, name, a.Name(), "the name is not generated again")
	assert.Equal(t, name, a.opts.Name)
	v, _ := streamSegmentOptions(a.opts, nil, streamAssignment(1, 7).segments[0])
	assert.Equal(t, name+"-seg-7", v.Name)

	o.Name = "c"
	assert.Equal(t, "c", newStreamConsumer(c, StringSchema(), o, fr.subscribeStream, nil).Name())
}

func TestStreamConsumerPositionVector(t *testing.T) {
	fr := newFakeReceivers()
	// Segment 1 is the consumer's alone, segment 2 is shared.
	initial := streamAssignment(1, 1)
	initial.segments = append(initial.segments, sharedSegment(2))
	s := startFakeStreamConsumer(t, fr, initial, StreamConsumerOptions{})
	assert.False(t, fr.streamSegment(1).shared())
	assert.Equal(t, sharedSegment(2), fr.streamSegment(2), "the segment is subscribed as assigned")
	ctx := testContext(t)

	steps := []struct {
		seg  int64
		id   pulsar.MessageID
		want map[int64]pulsar.MessageID
	}{
		{seg: 1, id: pulsar.NewMessageID(11, 1, -1, 0), want: map[int64]pulsar.MessageID{
			1: pulsar.NewMessageID(11, 1, -1, 0),
		}},
		{seg: 2, id: pulsar.NewMessageID(22, 1, -1, 0), want: map[int64]pulsar.MessageID{
			1: pulsar.NewMessageID(11, 1, -1, 0), 2: pulsar.NewMessageID(22, 1, -1, 0),
		}},
		{seg: 1, id: pulsar.NewMessageID(11, 2, -1, 0), want: map[int64]pulsar.MessageID{
			1: pulsar.NewMessageID(11, 2, -1, 0), 2: pulsar.NewMessageID(22, 1, -1, 0),
		}},
	}
	for i, step := range steps {
		fr.receiver(step.seg).deliver(step.id, fmt.Sprintf("m%d", i))
		m, err := s.Receive(ctx)
		require.NoError(t, err)
		v, err := m.Value()
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("m%d", i), v)
		assert.Equal(t, step.seg, m.ID().segment())
		assert.Equal(t, step.id, m.ID().v4ID())
		assert.Equal(t, step.want, m.ID().positions, "message %d", i)
		assert.Equal(t, uint64(i+1), m.ID().sequence, "the messages are numbered in queue order")
		assert.Equal(t, streamTestTopic, m.Topic())
	}
	assert.Equal(t, streamTestTopic, s.Topic())
	assert.Equal(t, "sub", s.Subscription())

	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Nil(t, s.segs[1].unacked, "only a shared segment tracks its unacknowledged messages")
	assert.Equal(t, map[positionKey]unackedMessage{
		{ledger: 22, entry: 1, batch: -1}: {id: pulsar.NewMessageID(22, 1, -1, 0), sequence: 2},
	}, s.segs[2].unacked)
}

func TestStreamConsumerStartAppliesNewestOfferedAssignment(t *testing.T) {
	fr := newFakeReceivers()
	s := newFakeStreamConsumer(newFakeQueueClient(), fr, StreamConsumerOptions{})
	t.Cleanup(func() { _ = s.Close() })
	// A session passes the initial assignment to onAssignment before its start returns, and may
	// pass a rebalance of the same epoch after it; a stale epoch is ignored.
	initial := streamAssignment(5, 1)
	s.onAssignment(initial)
	s.onAssignment(streamAssignment(5, 1, 2))
	s.onAssignment(streamAssignment(4, 3))

	require.NoError(t, s.start(testContext(t), streamTestTopic, initial))
	assert.Equal(t, 1, fr.attempts(1))
	assert.Equal(t, 1, fr.attempts(2), "the initial assignment does not replace a newer one")
	assert.Zero(t, fr.attempts(3), "an assignment of an older epoch is ignored")
}

func TestStreamConsumerDeliversOnlyAfterStart(t *testing.T) {
	fr := newFakeReceivers()
	waiting, release := fr.hold(2)
	defer release()
	s := newFakeStreamConsumer(newFakeQueueClient(), fr, StreamConsumerOptions{})
	t.Cleanup(func() { _ = s.Close() })
	started := make(chan error, 1)
	go func() { started <- s.start(testContext(t), streamTestTopic, streamAssignment(1, 1, 2)) }()

	<-waiting
	require.Eventually(t, func() bool { return fr.receiver(1) != nil }, queueTestWait, time.Millisecond)
	fr.receiver(1).deliver(pulsar.NewMessageID(11, 1, -1, 0), "m")
	select {
	case err := <-started:
		t.Fatalf("start returned %v while a subscribe was held", err)
	case <-time.After(100 * time.Millisecond):
	}
	assert.Equal(t, 1, fr.receiver(1).undelivered(), "nothing is received before start succeeds")

	release()
	require.NoError(t, <-started)
	m, err := s.Receive(testContext(t))
	require.NoError(t, err)
	v, _ := m.Value()
	assert.Equal(t, "m", v)
}

func TestStreamConsumerStartFailsOnFatalError(t *testing.T) {
	fr := newFakeReceivers()
	notFound := newError(CategoryNotFound, "no such segment", nil)
	fr.fail(2, notFound)
	s := newFakeStreamConsumer(newFakeQueueClient(), fr, StreamConsumerOptions{})

	err := s.start(testContext(t), streamTestTopic, streamAssignment(1, 1, 2))
	assert.Same(t, notFound, err)
	require.NotNil(t, fr.receiver(1))
	assert.True(t, fr.receiver(1).isClosed(), "start closes the segment consumers it attached")
	assert.Equal(t, 1, fr.receiver(1).closeCount())
	assert.Equal(t, 1, fr.attempts(2), "a fatal error is not retried")
	assert.Equal(t, 1, streamSessionOf(s).closeCalls())

	_ = s.Close()
	assert.Equal(t, 1, fr.receiver(1).closeCount(), "a later Close closes nothing more")
}

func TestStreamConsumerStartRetriesUntilAttached(t *testing.T) {
	fr := newFakeReceivers()
	busy := newError(CategoryConsumerBusy, "rebalancing", nil)
	fr.fail(1, busy, busy)
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})

	assert.Equal(t, 3, fr.attempts(1))
	assert.Equal(t, 1, fr.attempts(2), "an attached segment is not subscribed again")
	fr.receiver(1).deliver(pulsar.NewMessageID(11, 1, -1, 0), "m")
	m, err := s.Receive(testContext(t))
	require.NoError(t, err)
	assert.Equal(t, int64(1), m.ID().segment())
}

func TestStreamConsumerStartGivesUpAtDeadline(t *testing.T) {
	busy := newError(CategoryConsumerBusy, "rebalancing", nil)
	alwaysBusy := slices.Repeat([]error{busy}, 100)

	t.Run("operation timeout", func(t *testing.T) {
		fr := newFakeReceivers()
		fr.fail(1, alwaysBusy...)
		c := newFakeQueueClient()
		c.internals.OperationTimeout = 300 * time.Millisecond
		began := time.Now()
		s := newFakeStreamConsumer(c, fr, StreamConsumerOptions{})
		err := s.start(testContext(t), streamTestTopic, streamAssignment(1, 1))
		assert.ErrorIs(t, err, ErrConsumerBusy)
		assert.GreaterOrEqual(t, time.Since(began), 300*time.Millisecond)
		assert.GreaterOrEqual(t, fr.attempts(1), 2, "the subscribe is retried until the deadline")
	})
	t.Run("ctx", func(t *testing.T) {
		fr := newFakeReceivers()
		fr.fail(1, alwaysBusy...)
		s := newFakeStreamConsumer(newFakeQueueClient(), fr, StreamConsumerOptions{})
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(100*time.Millisecond, cancel)
		err := s.start(ctx, streamTestTopic, streamAssignment(1, 1))
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestStreamConsumerClose(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2, 3), StreamConsumerOptions{ReceiverQueueSize: 1})
	session := streamSessionOf(s)
	// One message fills the queue and the next one holds the receive loop of segment 1 in
	// pushWith; Close drops both.
	fr.receiver(1).deliver(pulsar.NewMessageID(11, 1, -1, 0), "m1")
	fr.receiver(1).deliver(pulsar.NewMessageID(11, 2, -1, 0), "m2")
	require.Eventually(t, func() bool { return fr.receiver(1).undelivered() == 0 }, queueTestWait, time.Millisecond)

	require.NoError(t, s.Close())
	receivers := fr.all()
	require.Len(t, receivers, 3)
	for _, r := range receivers {
		assert.Equal(t, 1, r.closeCount(), "each segment consumer is closed exactly once")
		assert.Empty(t, r.acked(), "Close acknowledges nothing")
		assert.Empty(t, r.cumulativeAcked(), "Close acknowledges nothing")
	}
	assert.Equal(t, 1, session.closeCalls())
	assert.Equal(t, 0, session.openAtClose(), "the session closes after the segment consumers")
	_, err := s.Receive(testContext(t))
	assert.ErrorIs(t, err, ErrAlreadyClosed)

	require.NoError(t, s.Close())
	for _, r := range receivers {
		assert.Equal(t, 1, r.closeCount(), "a second Close is a no-op")
	}
	assert.Equal(t, 1, session.closeCalls())

	t.Run("by client", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
		assert.Contains(t, s.client.children, child(s))
		s.closeByClient()
		for _, r := range fr.all() {
			assert.Equal(t, 1, r.closeCount())
		}
		assert.Equal(t, 1, streamSessionOf(s).closeCalls())
		assert.Equal(t, 0, streamSessionOf(s).openAtClose())
		assert.NotContains(t, s.client.children, child(s))
	})
}

// TestStreamChildSharesQueueAndStamps covers a stream consumer that runs as the child of a
// namespace consumer: stamp sees each message it puts into the namespace consumer's queue, in the
// queue's order and with its position vector set, and the child's Close leaves that queue open.
// The child is not registered with the client.
func TestStreamChildSharesQueueAndStamps(t *testing.T) {
	const perSegment = 5
	fr := newFakeReceivers()
	c := newFakeQueueClient()
	shared := newReceiveQueue[string](2*perSegment, nil)
	// stamped records each message that stamp saw, with its position vector at that time.
	type stampedMessage struct {
		m         *Message[string]
		positions map[int64]pulsar.MessageID
	}
	var mu sync.Mutex
	var stamped []stampedMessage
	s := newFakeStreamConsumer(c, fr, StreamConsumerOptions{})
	s.asChild(&nsChildSpec[string]{queue: shared, stamp: func(m *Message[string]) *Message[string] {
		mu.Lock()
		defer mu.Unlock()
		stamped = append(stamped, stampedMessage{m: m, positions: m.id.positions})
		topic := "topic://t/ns/a"
		m.id.parentTopic = &topic
		return m
	}})
	require.NoError(t, s.start(testContext(t), streamTestTopic, streamAssignment(1, 1, 2)))
	t.Cleanup(func() { _ = s.Close() })
	assert.Zero(t, childCount(c), "a child is not registered with the client")

	// The receive loops of both segments push concurrently.
	for i := range perSegment {
		fr.receiver(1).deliver(pulsar.NewMessageID(11, int64(i), -1, 0), fmt.Sprintf("a%d", i))
		fr.receiver(2).deliver(pulsar.NewMessageID(22, int64(i), -1, 0), fmt.Sprintf("b%d", i))
	}
	ctx := testContext(t)
	var popped []*Message[string]
	for len(popped) < 2*perSegment {
		b, err := shared.popBatch(ctx, 2*perSegment)
		require.NoError(t, err)
		popped = append(popped, b...)
	}
	mu.Lock()
	got := slices.Clone(stamped)
	mu.Unlock()
	require.Len(t, got, len(popped), "every message is stamped")
	for i, m := range popped {
		assert.Same(t, got[i].m, m, "stamp sees the messages in queue order")
		assert.Equal(t, uint64(i+1), m.ID().sequence, "the messages are numbered in queue order")
		assert.Equal(t, m.ID().v4ID(), got[i].positions[m.ID().segment()], "stamp sees the position vector")
		require.NotNil(t, m.ID().parentTopic, "the message is the one stamp returned")
		assert.Equal(t, "topic://t/ns/a", *m.ID().parentTopic)
		assert.Equal(t, streamTestTopic, m.Topic(), "the message keeps its own topic")
	}

	require.NoError(t, s.Close())
	for _, r := range fr.all() {
		assert.Equal(t, 1, r.closeCount())
	}
	assert.Equal(t, 1, streamSessionOf(s).closeCalls())
	require.NoError(t, shared.push(ctx, &Message[string]{}), "the child's Close leaves the shared queue open")
	assert.Zero(t, childCount(c))
}

// TestStreamChildCloseWithFullSharedQueue covers the Close of a child whose receive loop is
// blocked pushing into the namespace consumer's queue, which is full: Close does not close that
// queue, so the receive loop ends through its segment's context.
func TestStreamChildCloseWithFullSharedQueue(t *testing.T) {
	fr := newFakeReceivers()
	shared := newReceiveQueue[string](1, nil)
	ctx := testContext(t)
	other := &Message[string]{} // a message of another child
	require.NoError(t, shared.push(ctx, other))
	s := newFakeStreamConsumer(newFakeQueueClient(), fr, StreamConsumerOptions{})
	s.asChild(&nsChildSpec[string]{queue: shared, stamp: func(m *Message[string]) *Message[string] { return m }})
	require.NoError(t, s.start(ctx, streamTestTopic, streamAssignment(1, 1)))
	t.Cleanup(func() { _ = s.Close() })

	fr.receiver(1).deliver(pulsar.NewMessageID(11, 1, -1, 0), "m1")
	fr.receiver(1).deliver(pulsar.NewMessageID(11, 2, -1, 0), "m2")
	// The receive loop holds m1, waiting for room in the shared queue.
	require.Eventually(t, func() bool { return fr.receiver(1).undelivered() == 1 }, queueTestWait, time.Millisecond)

	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "Close hangs on the receive loop blocked in the full shared queue")
	}
	assert.Equal(t, 1, fr.receiver(1).closeCount())
	m, err := shared.pop(ctx)
	require.NoError(t, err, "the shared queue stays open")
	assert.Same(t, other, m)
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = shared.pop(short)
	assert.ErrorIs(t, err, context.DeadlineExceeded, "the closed child put nothing more into the queue")
}

func TestStreamAckCumulativeExclusive(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	ctx := testContext(t)
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	b2 := pulsar.NewMessageID(22, 2, -1, 0)
	streamDeliver(t, s, fr.receiver(1), a)
	mb := streamDeliver(t, s, fr.receiver(2), b)
	mb2 := streamDeliver(t, s, fr.receiver(2), b2)
	require.Equal(t, map[int64]pulsar.MessageID{1: a, 2: b}, mb.ID().positions)
	require.Equal(t, map[int64]pulsar.MessageID{1: a, 2: b2}, mb2.ID().positions)

	require.NoError(t, s.AckCumulative(ctx, mb.ID()))
	assert.Equal(t, []pulsar.MessageID{a}, fr.receiver(1).cumulativeAcked())
	assert.Equal(t, []pulsar.MessageID{b}, fr.receiver(2).cumulativeAcked())

	require.NoError(t, s.AckCumulative(ctx, mb2.ID()))
	assert.Equal(t, []pulsar.MessageID{a}, fr.receiver(1).cumulativeAcked(),
		"a position at or below the last one acknowledged is skipped")
	assert.Equal(t, []pulsar.MessageID{b, b2}, fr.receiver(2).cumulativeAcked())
	for _, r := range fr.all() {
		assert.Empty(t, r.acked(), "a segment owned alone is acknowledged cumulatively")
	}
}

func TestStreamAckCumulativeShared(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, &assignment{epoch: 1, segments: []assignedSegment{sharedSegment(1)}},
		StreamConsumerOptions{})
	ctx := testContext(t)
	r := fr.receiver(1)
	d0 := pulsar.NewMessageID(11, 0, -1, 0)
	d1 := pulsar.NewMessageID(11, 1, -1, 0)
	d2 := pulsar.NewMessageID(11, 2, -1, 0)
	d3 := pulsar.NewMessageID(11, 3, -1, 0)
	streamDeliver(t, s, r, d1)
	m2 := streamDeliver(t, s, r, d2)
	m3 := streamDeliver(t, s, r, d3)
	m0 := streamDeliver(t, s, r, d0) // a redelivery, with a lower position than the messages before it

	require.NoError(t, s.AckCumulative(ctx, m2.ID()))
	assert.Equal(t, []pulsar.MessageID{d1, d2}, r.acked(),
		"the messages received up to the acknowledged one are acknowledged, in the order received")
	require.NoError(t, s.AckCumulative(ctx, m3.ID()))
	assert.Equal(t, []pulsar.MessageID{d1, d2, d3}, r.acked(),
		"a redelivery received after the acknowledged message is not acknowledged, whatever its position")
	require.NoError(t, s.AckCumulative(ctx, m0.ID()))
	assert.Equal(t, []pulsar.MessageID{d1, d2, d3, d0}, r.acked())
	require.NoError(t, s.AckCumulative(ctx, m0.ID()))
	require.NoError(t, s.AckCumulative(ctx, m3.ID()))
	assert.Equal(t, []pulsar.MessageID{d1, d2, d3, d0}, r.acked(), "each id is acknowledged once")
	assert.Empty(t, r.cumulativeAcked(), "a shared segment is acknowledged message by message")
}

// TestStreamAckCumulativeSharedRedelivery acknowledges, on a shared segment, a redelivery with a
// lower position than the messages delivered before it, as when the broker replays the messages
// of a consumer that left the segment.
func TestStreamAckCumulativeSharedRedelivery(t *testing.T) {
	d0 := pulsar.NewMessageID(11, 0, -1, 0)
	d1 := pulsar.NewMessageID(11, 1, -1, 0)
	d2 := pulsar.NewMessageID(11, 2, -1, 0)

	t.Run("received last", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
		r := fr.receiver(1)
		streamDeliver(t, s, r, d1)
		streamDeliver(t, s, r, d2)
		m0 := streamDeliver(t, s, r, d0)

		require.NoError(t, s.AckCumulative(testContext(t), m0.ID()))
		assert.Equal(t, []pulsar.MessageID{d1, d2, d0}, r.acked(),
			"every message received up to the acknowledged one is acknowledged, whatever its position")
		assert.Zero(t, unackedCount(s, streamSegmentOf(s, 1)))
	})
	t.Run("not received yet", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
		ctx := testContext(t)
		r := fr.receiver(1)
		streamDeliver(t, s, r, d1)
		m2 := streamDeliver(t, s, r, d2)
		r.deliver(d0, "d0")
		require.Eventually(t, func() bool { return queuedMessages(s) == 1 }, queueTestWait, time.Millisecond)

		require.NoError(t, s.AckCumulative(ctx, m2.ID()))
		assert.Equal(t, []pulsar.MessageID{d1, d2}, r.acked(),
			"a redelivery queued behind the acknowledged message is not acknowledged: the application has not received it")
		m0, err := s.Receive(ctx)
		require.NoError(t, err)
		require.NoError(t, s.AckCumulative(ctx, m0.ID()))
		assert.Equal(t, []pulsar.MessageID{d1, d2, d0}, r.acked())
	})
	t.Run("of an unacknowledged message", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
		ctx := testContext(t)
		r := fr.receiver(1)
		streamDeliver(t, s, r, d1)
		m2 := streamDeliver(t, s, r, d2)
		r.deliver(d1, "d1 again")
		require.Eventually(t, func() bool { return queuedMessages(s) == 1 }, queueTestWait, time.Millisecond)
		assert.Equal(t, 2, unackedCount(s, streamSegmentOf(s, 1)), "a message delivered again is tracked once")

		require.NoError(t, s.AckCumulative(ctx, m2.ID()))
		assert.Equal(t, []pulsar.MessageID{d2}, r.acked(),
			"a message delivered again counts from its latest delivery, which the application has not received")
		again, err := s.Receive(ctx)
		require.NoError(t, err)
		require.NoError(t, s.AckCumulative(ctx, again.ID()))
		assert.Equal(t, []pulsar.MessageID{d2, d1}, r.acked(), "each message is acknowledged once")
	})
	t.Run("restored id", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
		r := fr.receiver(1)
		streamDeliver(t, s, r, d1)
		m2 := streamDeliver(t, s, r, d2)
		streamDeliver(t, s, r, d0)
		restored, err := ParseMessageID(m2.ID().Bytes())
		require.NoError(t, err)

		require.NoError(t, s.AckCumulative(testContext(t), restored))
		assert.Equal(t, []pulsar.MessageID{d1, d2, d0}, r.acked(),
			"an id restored from its bytes acknowledges the messages received at or below its position")
	})
}

func TestStreamAckCumulativeIDWithoutVector(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
	ctx := testContext(t)
	a := pulsar.NewMessageID(11, 1, -1, 0)

	require.NoError(t, s.AckCumulative(ctx, newMessageID(1, a)))
	assert.Equal(t, []pulsar.MessageID{a}, fr.receiver(1).cumulativeAcked(),
		"an id without a vector acknowledges its own position")
	// ParseMessageID restores an id without a vector with an empty one.
	restored, err := ParseMessageID(newMessageID(1, pulsar.NewMessageID(11, 2, -1, 0)).Bytes())
	require.NoError(t, err)
	require.NoError(t, s.AckCumulative(ctx, restored))
	got := fr.receiver(1).cumulativeAcked()
	require.Len(t, got, 2, "a restored id without a vector acknowledges its own position")
	assert.Equal(t, int64(11), got[1].LedgerID())
	assert.Equal(t, int64(2), got[1].EntryID())

	for _, id := range []MessageID{{}, EarliestMessageID(), LatestMessageID()} {
		assert.NoError(t, s.AckCumulative(ctx, id), id.String())
	}
	assert.Len(t, fr.receiver(1).cumulativeAcked(), 2, "the zero id and the sentinels send nothing")
	assert.Empty(t, fr.receiver(1).acked())
}

func TestStreamAckCumulativeSkipsUnattached(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
	a := pulsar.NewMessageID(11, 1, -1, 0)
	x := pulsar.NewMessageID(99, 1, -1, 0)

	id := newStreamMessageID(1, a, map[int64]pulsar.MessageID{1: a, 9: x})
	require.NoError(t, s.AckCumulative(testContext(t), id))
	assert.Equal(t, []pulsar.MessageID{a}, fr.receiver(1).cumulativeAcked())
	assert.Nil(t, fr.receiver(9), "segment 9 was never attached")
}

// TestStreamAckCumulativeIDOfAnotherConsumer acknowledges, on a consumer, an id that another
// consumer delivered, whose incarnation and sequence match the numbers of the first one: it
// counts as an id restored from its bytes, so it acknowledges by position and not by sequence.
func TestStreamAckCumulativeIDOfAnotherConsumer(t *testing.T) {
	d1 := pulsar.NewMessageID(11, 1, -1, 0)
	d2 := pulsar.NewMessageID(11, 2, -1, 0)
	d5 := pulsar.NewMessageID(11, 5, -1, 0)
	d9 := pulsar.NewMessageID(11, 9, -1, 0)

	// The consumer that the id comes from, as when the application recreates its consumer.
	frA := newFakeReceivers()
	a := startFakeStreamConsumer(t, frA, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
	streamDeliver(t, a, frA.receiver(1), d1)
	foreign := streamDeliver(t, a, frA.receiver(1), d5).ID()

	frB := newFakeReceivers()
	b := startFakeStreamConsumer(t, frB, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
	r := frB.receiver(1)
	streamDeliver(t, b, r, d9)
	own := streamDeliver(t, b, r, d2).ID()
	require.Equal(t, foreign.sequence, own.sequence, "the numbers of the two consumers collide")
	require.Equal(t, foreign.incarnations, own.incarnations, "the numbers of the two consumers collide")

	require.NoError(t, b.AckCumulative(testContext(t), foreign))
	assert.Equal(t, []pulsar.MessageID{d2}, r.acked(),
		"an id of another consumer acknowledges by position, whatever its sequence")
	require.NoError(t, b.AckCumulative(testContext(t), own))
	assert.Equal(t, []pulsar.MessageID{d2, d9}, r.acked(), "an id of the consumer keeps acknowledging by sequence")
}

// TestStreamAckCumulativeParsedID acknowledges an id that Java V5 could have encoded: its positions
// have partition index -1, as Java sets for a message of a segment topic, and name one message of
// a batch without a batch tracker, as an id restored from its bytes.
func TestStreamAckCumulativeParsedID(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
	raw, err := proto.Marshal(&pb.MessageIdData{LedgerId: proto.Uint64(11), EntryId: proto.Uint64(7),
		BatchIndex: proto.Int32(2), Partition: proto.Int32(-1), BatchSize: proto.Int32(4)})
	require.NoError(t, err)
	java, err := pulsar.DeserializeMessageID(raw)
	require.NoError(t, err)
	id, err := ParseMessageID(newStreamMessageID(1, java, map[int64]pulsar.MessageID{1: java}).Bytes())
	require.NoError(t, err)

	require.NoError(t, s.AckCumulative(testContext(t), id))
	got := fr.receiver(1).cumulativeAcked()
	require.Len(t, got, 1)
	assert.Equal(t, int32(0), got[0].PartitionIdx(), "the consumer of the segment has partition index 0")
	assert.Equal(t, int64(11), got[0].LedgerID())
	assert.Equal(t, int64(7), got[0].EntryID())
	assert.Equal(t, int32(2), got[0].BatchIdx())
	assert.Equal(t, int32(4), got[0].BatchSize())
	assert.Equal(t, "*pulsar.trackingMessageID", fmt.Sprintf("%T", got[0]),
		"the restored id of a message of a batch is acknowledged with a batch tracker")
}

func TestStreamAckCumulativeResetsAfterRedelivery(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
	ctx := testContext(t)
	r := fr.receiver(1)
	id5 := pulsar.NewMessageID(11, 5, -1, 0)
	m5 := streamDeliver(t, s, r, id5)

	require.NoError(t, s.AckCumulative(ctx, m5.ID()))
	require.NoError(t, s.AckCumulative(ctx, m5.ID()))
	require.Equal(t, []pulsar.MessageID{id5}, r.cumulativeAcked(), "a position already acknowledged is skipped")

	// Delivery goes backwards, as after the segment's messages are redelivered.
	streamDeliver(t, s, r, pulsar.NewMessageID(11, 3, -1, 0))
	require.NoError(t, s.AckCumulative(ctx, m5.ID()))
	assert.Equal(t, []pulsar.MessageID{id5, id5}, r.cumulativeAcked(),
		"a redelivery resets the last position acknowledged")
}

func TestStreamAckCumulativeErrors(t *testing.T) {
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	id := newStreamMessageID(1, a, map[int64]pulsar.MessageID{1: a, 2: b})
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	assertNothingSent := func(t *testing.T, fr *fakeReceivers) {
		t.Helper()
		for _, r := range fr.all() {
			assert.Empty(t, r.cumulativeAcked())
			assert.Empty(t, r.acked())
		}
	}

	t.Run("ctx ended", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
		assert.ErrorIs(t, s.AckCumulative(cancelled, id), context.Canceled)
		assertNothingSent(t, fr)
	})
	t.Run("closed", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
		require.NoError(t, s.Close())
		assert.ErrorIs(t, s.AckCumulative(testContext(t), id), ErrAlreadyClosed)
		assert.ErrorIs(t, s.AckCumulative(testContext(t), MessageID{}), ErrAlreadyClosed)
		assert.ErrorIs(t, s.AckCumulative(cancelled, id), context.Canceled, "ctx is checked first")
		assertNothingSent(t, fr)
	})
	t.Run("v4 error", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
		v4err := errors.New("consumer state is closed")
		fr.receiver(2).setAckHook(func() error { return v4err })

		err := s.AckCumulative(testContext(t), id)
		var v5err *Error
		require.ErrorAs(t, err, &v5err)
		assert.ErrorIs(t, err, v4err)
		assert.Equal(t, []pulsar.MessageID{a}, fr.receiver(1).cumulativeAcked(),
			"the other segments are still acknowledged")
		assert.Zero(t, inflightAcksOf(s, streamSegmentOf(s, 2)), "a failed acknowledgment is no longer in flight")
	})
	t.Run("segment detached meanwhile", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
		entered, release := make(chan struct{}), make(chan struct{})
		fr.receiver(1).setAckHook(func() error {
			close(entered)
			<-release
			return errors.New("consumer state is closed")
		})
		sc := streamSegmentOf(s, 1)
		acked := make(chan error, 1)
		go func() { acked <- s.AckCumulative(context.Background(), newMessageID(1, a)) }()

		<-entered
		require.NoError(t, s.Close())
		close(release)
		assert.NoError(t, <-acked, "the failure of an ack for a segment detached meanwhile is ignored")
		assert.Zero(t, inflightAcksOf(s, sc), "the acknowledgment is no longer in flight")
	})
}

func TestStreamAckCumulativeConcurrentShared(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, &assignment{epoch: 1, segments: []assignedSegment{sharedSegment(1)}},
		StreamConsumerOptions{})
	ctx := testContext(t)
	r := fr.receiver(1)
	const n = 200
	delivered := make([]pulsar.MessageID, n)
	ids := make([]MessageID, n)
	for i := range n {
		delivered[i] = pulsar.NewMessageID(11, int64(i), -1, 0)
		ids[i] = streamDeliver(t, s, r, delivered[i]).ID()
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				assert.NoError(t, s.AckCumulative(ctx, ids[rand.IntN(n)]))
			}
			assert.NoError(t, s.AckCumulative(ctx, ids[n-1]))
		})
	}
	wg.Wait()
	acked := r.acked()
	assert.Len(t, acked, n, "no id is acknowledged twice")
	assert.ElementsMatch(t, delivered, acked)
}

func TestStreamAckCumulativeWithTxnOwnedSegments(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	ctx := testContext(t)
	v4txn := &fakeV4Transaction{}
	txn := &Transaction{v4: v4txn}
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	streamDeliver(t, s, fr.receiver(1), a)
	last := streamDeliver(t, s, fr.receiver(2), b).ID()
	want := map[int64]pulsar.MessageID{1: a, 2: b}
	require.Equal(t, want, last.positions)

	require.NoError(t, s.AckCumulativeWithTxn(ctx, last, txn))
	for seg, pos := range want {
		r := fr.receiver(seg)
		got := r.cumulativeTxnAcked()
		require.Len(t, got, 1, "segment %d is acknowledged cumulatively in the transaction", seg)
		assert.Equal(t, pos, got[0].id, "segment %d is acknowledged up to its position in the vector", seg)
		assert.Same(t, v4txn, got[0].txn)
		assert.Empty(t, r.cumulativeAcked(), "no plain ack is sent")
		assert.Empty(t, r.acked())
		assert.Empty(t, r.txnAcked(), "a segment owned alone is acknowledged cumulatively")
	}

	require.NoError(t, s.AckCumulative(ctx, last))
	for seg, pos := range want {
		assert.Equal(t, []pulsar.MessageID{pos}, fr.receiver(seg).cumulativeAcked(),
			"the transactional ack leaves the mark of the plain acks alone, so the plain ack is still sent")
	}

	require.NoError(t, s.AckCumulativeWithTxn(ctx, last, txn))
	for seg := range want {
		assert.Len(t, fr.receiver(seg).cumulativeTxnAcked(), 1,
			"a position already acknowledged in a transaction is skipped")
	}
}

// TestStreamAckCumulativeWithTxnRetriesAfterAbort acknowledges again, in another transaction, the
// positions of segments owned alone that a transaction acknowledged cumulatively and did not commit:
// it aborted, timed out or failed, or it is still committing or open, in which case the broker
// answers the acknowledgment in the other transaction.
func TestStreamAckCumulativeWithTxnRetriesAfterAbort(t *testing.T) {
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	a2 := pulsar.NewMessageID(11, 2, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	// lastAcks returns the last cumulative ack in a transaction of each receiver of fr, by segment.
	lastAcks := func(t *testing.T, fr *fakeReceivers, n int) map[int64]txnAck {
		t.Helper()
		last := make(map[int64]txnAck)
		for _, seg := range []int64{1, 2} {
			got := fr.receiver(seg).cumulativeTxnAcked()
			require.Len(t, got, n, "segment %d", seg)
			last[seg] = got[n-1]
		}
		return last
	}
	for _, tt := range []struct {
		name  string
		state pulsar.TxnState
	}{
		{name: "aborted", state: pulsar.TxnAborted},
		{name: "timed out", state: pulsar.TxnTimeout},
		{name: "failed", state: pulsar.TxnError},
		{name: "committing", state: pulsar.TxnCommitting},
		{name: "open", state: pulsar.TxnOpen},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fr := newFakeReceivers()
			s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
			ctx := testContext(t)
			streamDeliver(t, s, fr.receiver(1), a1)
			before := streamDeliver(t, s, fr.receiver(2), b).ID()
			last := streamDeliver(t, s, fr.receiver(1), a2).ID()
			require.Equal(t, map[int64]pulsar.MessageID{1: a2, 2: b}, last.positions)
			txn1, txn2, txn3 := &fakeV4Transaction{}, &fakeV4Transaction{}, &fakeV4Transaction{}

			require.NoError(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: txn1}))
			lastAcks(t, fr, 1)
			txn1.setState(tt.state)

			require.NoError(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: txn2}))
			for seg, ack := range lastAcks(t, fr, 2) {
				assert.Equal(t, last.positions[seg], ack.id, "segment %d is acknowledged again", seg)
				assert.Same(t, txn2, ack.txn, "segment %d is acknowledged again in the other transaction", seg)
			}
			require.NoError(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: txn2}))
			lastAcks(t, fr, 2) // a position already acknowledged in the same transaction is skipped

			// A transaction that did not commit takes the mark down to a lower position.
			txn2.setState(tt.state)
			require.NoError(t, s.AckCumulativeWithTxn(ctx, before, &Transaction{v4: txn3}))
			acks := lastAcks(t, fr, 3)
			assert.Equal(t, a1, acks[1].id,
				"segment 1 is acknowledged below the position of the transaction that did not commit")
			assert.Equal(t, b, acks[2].id)
			require.NoError(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: txn3}))
			assert.Len(t, fr.receiver(2).cumulativeTxnAcked(), 3, "segment 2 is at its position in the same transaction")
			got := fr.receiver(1).cumulativeTxnAcked()
			require.Len(t, got, 4, "segment 1 is above the lower position")
			assert.Equal(t, a2, got[3].id)
			assert.Same(t, txn3, got[3].txn)
		})
	}
}

// TestStreamAckCumulativeWithTxnSkipsAfterCommit skips, in another transaction, the positions of
// segments owned alone that a committed transaction acknowledged cumulatively: the broker has
// recorded them.
func TestStreamAckCumulativeWithTxnSkipsAfterCommit(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	ctx := testContext(t)
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	streamDeliver(t, s, fr.receiver(1), a)
	last := streamDeliver(t, s, fr.receiver(2), b).ID()
	txn1, txn2 := &fakeV4Transaction{}, &fakeV4Transaction{}

	require.NoError(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: txn1}))
	txn1.setState(pulsar.TxnCommitted)
	require.NoError(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: txn2}))
	for _, seg := range []int64{1, 2} {
		got := fr.receiver(seg).cumulativeTxnAcked()
		require.Len(t, got, 1, "segment %d: a position that a committed transaction acknowledged is skipped", seg)
		assert.Same(t, txn1, got[0].txn)
	}

	a2 := pulsar.NewMessageID(11, 2, -1, 0)
	next := streamDeliver(t, s, fr.receiver(1), a2).ID()
	require.NoError(t, s.AckCumulativeWithTxn(ctx, next, &Transaction{v4: txn2}))
	got := fr.receiver(1).cumulativeTxnAcked()
	require.Len(t, got, 2, "a higher position is acknowledged in the other transaction")
	assert.Equal(t, a2, got[1].id)
	assert.Same(t, txn2, got[1].txn)
	assert.Len(t, fr.receiver(2).cumulativeTxnAcked(), 1)
}

// TestStreamAckCumulativeWithTxnSharedSegment acknowledges in a transaction, on a shared segment,
// the messages received up to the third one. They were delivered out of position order, as
// redeliveries are, so the third one has a lower position than the second.
func TestStreamAckCumulativeWithTxnSharedSegment(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
	ctx := testContext(t)
	r := fr.receiver(1)
	v4txn := &fakeV4Transaction{}
	d1 := pulsar.NewMessageID(11, 1, -1, 0)
	d2 := pulsar.NewMessageID(11, 3, -1, 0)
	d3 := pulsar.NewMessageID(11, 2, -1, 0)
	d4 := pulsar.NewMessageID(11, 4, -1, 0)
	streamDeliver(t, s, r, d1)
	streamDeliver(t, s, r, d2)
	m3 := streamDeliver(t, s, r, d3)
	m4 := streamDeliver(t, s, r, d4)

	require.NoError(t, s.AckCumulativeWithTxn(ctx, m3.ID(), &Transaction{v4: v4txn}))
	got := r.txnAcked()
	ids := make([]pulsar.MessageID, len(got))
	for i, a := range got {
		ids[i] = a.id
		assert.Same(t, v4txn, a.txn)
	}
	assert.Equal(t, []pulsar.MessageID{d1, d2, d3}, ids,
		"the messages received up to the acknowledged one are acknowledged in the transaction, in the order received")
	assert.Empty(t, r.acked(), "no plain ack is sent")
	assert.Empty(t, r.cumulativeAcked())
	assert.Empty(t, r.cumulativeTxnAcked(), "a shared segment is acknowledged message by message")
	assert.Equal(t, 1, unackedCount(s, streamSegmentOf(s, 1)), "the fourth message stays unacknowledged")

	require.NoError(t, s.AckCumulative(ctx, m4.ID()))
	assert.Equal(t, []pulsar.MessageID{d4}, r.acked(), "only the fourth message was left to acknowledge")
}

// TestStreamAckCumulativeWithTxnSharedSegmentRetriesFailedAck fails, on a shared segment, the
// acknowledgment in a transaction of the second of three messages: the message entered no
// transaction, so it stays unacknowledged, for a later AckCumulativeWithTxn to acknowledge.
func TestStreamAckCumulativeWithTxnSharedSegmentRetriesFailedAck(t *testing.T) {
	d1 := pulsar.NewMessageID(11, 1, -1, 0)
	d2 := pulsar.NewMessageID(11, 2, -1, 0)
	d3 := pulsar.NewMessageID(11, 3, -1, 0)
	v4err := errors.New("TransactionConflict")
	// failSecond makes the second ack of r fail, after calling during, if not nil. The acks of a
	// shared segment are sent one by one in the order received, on the caller's goroutine.
	failSecond := func(r *fakeReceiver, during func()) {
		calls := 0
		r.setAckHook(func() error {
			if calls++; calls != 2 {
				return nil
			}
			if during != nil {
				during()
			}
			return v4err
		})
	}
	// txnAckedIDs returns the ids acknowledged in txn on r, in order.
	txnAckedIDs := func(r *fakeReceiver, txn pulsar.Transaction) []pulsar.MessageID {
		var ids []pulsar.MessageID
		for _, a := range r.txnAcked() {
			if a.txn == txn {
				ids = append(ids, a.id)
			}
		}
		return ids
	}
	// unackedSequence returns the sequence of the unacknowledged message of sc at id, 0 if none.
	unackedSequence := func(s *StreamConsumer[string], sc *streamSegment, id pulsar.MessageID) uint64 {
		s.mu.Lock()
		defer s.mu.Unlock()
		return sc.unacked[positionOf(id)].sequence
	}

	t.Run("retried in another transaction", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
		ctx := testContext(t)
		r := fr.receiver(1)
		sc := streamSegmentOf(s, 1)
		streamDeliver(t, s, r, d1)
		m2 := streamDeliver(t, s, r, d2)
		m3 := streamDeliver(t, s, r, d3)
		txn1, txn2 := &fakeV4Transaction{}, &fakeV4Transaction{}

		failSecond(r, nil)
		err := s.AckCumulativeWithTxn(ctx, m3.ID(), &Transaction{v4: txn1})
		assert.ErrorIs(t, err, v4err)
		require.Equal(t, []pulsar.MessageID{d1, d3}, txnAckedIDs(r, txn1), "the ack of message 2 failed")
		assert.Equal(t, 1, unackedCount(s, sc), "message 2 stays unacknowledged")
		assert.Equal(t, m2.ID().sequence, unackedSequence(s, sc, d2), "message 2 keeps its place in the order received")

		r.setAckHook(nil)
		require.NoError(t, s.AckCumulativeWithTxn(ctx, m3.ID(), &Transaction{v4: txn2}))
		assert.Equal(t, []pulsar.MessageID{d2}, txnAckedIDs(r, txn2), "only message 2 is acknowledged again")
		assert.Zero(t, unackedCount(s, sc))
		assert.Empty(t, r.acked(), "no plain ack is sent")
	})
	t.Run("redelivered meanwhile", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, sharedSegment(1)), StreamConsumerOptions{})
		ctx := testContext(t)
		r := fr.receiver(1)
		sc := streamSegmentOf(s, 1)
		streamDeliver(t, s, r, d1)
		streamDeliver(t, s, r, d2)
		m3 := streamDeliver(t, s, r, d3)
		txn1, txn2 := &fakeV4Transaction{}, &fakeV4Transaction{}

		// The broker redelivers message 2 while its ack is in flight, before the ack fails.
		failSecond(r, func() {
			r.deliver(d2, "d2 again")
			require.Eventually(t, func() bool { return queuedMessages(s) == 1 }, queueTestWait, time.Millisecond)
		})
		assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, m3.ID(), &Transaction{v4: txn1}), v4err)
		again, err := s.Receive(ctx)
		require.NoError(t, err)
		require.Equal(t, d2, again.ID().v4ID())
		assert.Equal(t, again.ID().sequence, unackedSequence(s, sc, d2),
			"the entry of the redelivery is kept, not replaced by the failed one")

		r.setAckHook(nil)
		require.NoError(t, s.AckCumulativeWithTxn(ctx, m3.ID(), &Transaction{v4: txn2}))
		assert.Empty(t, txnAckedIDs(r, txn2), "the redelivery of message 2 was received after message 3")
		require.NoError(t, s.AckCumulativeWithTxn(ctx, again.ID(), &Transaction{v4: txn2}))
		assert.Equal(t, []pulsar.MessageID{d2}, txnAckedIDs(r, txn2))
		assert.Zero(t, unackedCount(s, sc))
	})
}

// TestStreamAckCumulativeWithTxnOwnedSegmentRetriesFailedAck fails, on a segment owned alone, a
// cumulative acknowledgment in a transaction that stays open, as when v4 fails it before
// registering it with the transaction: it does not count as made, so a retry in the same
// transaction sends it again, unless another call has moved the mark meanwhile.
func TestStreamAckCumulativeWithTxnOwnedSegmentRetriesFailedAck(t *testing.T) {
	d1 := pulsar.NewMessageID(11, 1, -1, 0)
	d2 := pulsar.NewMessageID(11, 2, -1, 0)
	d3 := pulsar.NewMessageID(11, 3, -1, 0)
	v4err := errors.New("consumer state is closed")
	// txnMark returns the mark of sc, a segment of s owned alone, and the transaction that set it.
	txnMark := func(s *StreamConsumer[string], sc *streamSegment) (pulsar.MessageID, pulsar.Transaction) {
		s.mu.Lock()
		defer s.mu.Unlock()
		return sc.txnAcked, sc.txnAckedBy
	}
	// ackedIDs returns the ids acknowledged cumulatively in a transaction on r, in order.
	ackedIDs := func(r *fakeReceiver) []pulsar.MessageID {
		acks := r.cumulativeTxnAcked()
		ids := make([]pulsar.MessageID, 0, len(acks))
		for _, a := range acks {
			ids = append(ids, a.id)
		}
		return ids
	}

	t.Run("retried in the same transaction", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
		ctx := testContext(t)
		r := fr.receiver(1)
		sc := streamSegmentOf(s, 1)
		m1 := streamDeliver(t, s, r, d1)
		m2 := streamDeliver(t, s, r, d2)
		txn1 := &fakeV4Transaction{}
		require.NoError(t, s.AckCumulativeWithTxn(ctx, m1.ID(), &Transaction{v4: txn1}))

		r.setAckHook(func() error { return v4err })
		assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, m2.ID(), &Transaction{v4: txn1}), v4err)
		require.Equal(t, pulsar.TxnOpen, txn1.GetState(), "the transaction stays open")
		mark, by := txnMark(s, sc)
		assert.Equal(t, d1, mark, "the mark is back where it was before the failed acknowledgment")
		assert.Same(t, txn1, by)

		r.setAckHook(nil)
		require.NoError(t, s.AckCumulativeWithTxn(ctx, m2.ID(), &Transaction{v4: txn1}))
		assert.Equal(t, []pulsar.MessageID{d1, d2}, ackedIDs(r), "the retry sends the acknowledgment again")
		mark, by = txnMark(s, sc)
		assert.Equal(t, d2, mark)
		assert.Same(t, txn1, by)
	})
	t.Run("mark moved meanwhile", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
		ctx := testContext(t)
		r := fr.receiver(1)
		sc := streamSegmentOf(s, 1)
		streamDeliver(t, s, r, d1)
		m2 := streamDeliver(t, s, r, d2)
		m3 := streamDeliver(t, s, r, d3)
		txn1 := &fakeV4Transaction{}

		// While the acknowledgment of message 2 is in flight, another call acknowledges message 3,
		// which succeeds; then the acknowledgment of message 2 fails. The hook runs on the caller's
		// goroutine, without the consumer's lock.
		calls := 0
		r.setAckHook(func() error {
			if calls++; calls == 1 {
				require.NoError(t, s.AckCumulativeWithTxn(ctx, m3.ID(), &Transaction{v4: txn1}))
				return v4err
			}
			return nil
		})
		assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, m2.ID(), &Transaction{v4: txn1}), v4err)
		require.Equal(t, 2, calls)
		mark, by := txnMark(s, sc)
		assert.Equal(t, d3, mark, "the mark that the other call moved is kept")
		assert.Same(t, txn1, by)

		r.setAckHook(nil)
		require.NoError(t, s.AckCumulativeWithTxn(ctx, m2.ID(), &Transaction{v4: txn1}))
		assert.Equal(t, []pulsar.MessageID{d3}, ackedIDs(r), "message 2 is covered by the acknowledgment of message 3")
	})
}

func TestStreamAckCumulativeWithTxnResetsAfterRedelivery(t *testing.T) {
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
	ctx := testContext(t)
	r := fr.receiver(1)
	txn := &Transaction{v4: &fakeV4Transaction{}}
	id5 := pulsar.NewMessageID(11, 5, -1, 0)
	m5 := streamDeliver(t, s, r, id5)

	require.NoError(t, s.AckCumulativeWithTxn(ctx, m5.ID(), txn))
	require.NoError(t, s.AckCumulativeWithTxn(ctx, m5.ID(), txn))
	require.Len(t, r.cumulativeTxnAcked(), 1, "a position already acknowledged is skipped")

	// Delivery goes backwards, as after the segment's messages are redelivered.
	streamDeliver(t, s, r, pulsar.NewMessageID(11, 3, -1, 0))
	require.NoError(t, s.AckCumulativeWithTxn(ctx, m5.ID(), txn))
	assert.Len(t, r.cumulativeTxnAcked(), 2, "a redelivery resets the last position acknowledged in a transaction")
}

func TestStreamAckCumulativeWithTxnErrors(t *testing.T) {
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	id := newStreamMessageID(1, a, map[int64]pulsar.MessageID{1: a, 2: b})
	txn := &Transaction{v4: &fakeV4Transaction{}}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	assertNothingSent := func(t *testing.T, fr *fakeReceivers) {
		t.Helper()
		for _, r := range fr.all() {
			assert.Empty(t, r.cumulativeTxnAcked())
			assert.Empty(t, r.txnAcked())
			assert.Empty(t, r.cumulativeAcked())
			assert.Empty(t, r.acked())
		}
	}

	t.Run("invalid arguments", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
		ctx := testContext(t)
		assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, id, nil), ErrInvalidConfiguration)
		assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, id, &Transaction{}), ErrInvalidConfiguration)
		assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, MessageID{}, txn), ErrInvalidConfiguration)
		assertNothingSent(t, fr)
	})
	t.Run("ctx ended", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
		assert.ErrorIs(t, s.AckCumulativeWithTxn(cancelled, id, txn), context.Canceled)
		assertNothingSent(t, fr)
	})
	t.Run("closed", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
		require.NoError(t, s.Close())
		assert.ErrorIs(t, s.AckCumulativeWithTxn(testContext(t), id, txn), ErrAlreadyClosed)
		assert.ErrorIs(t, s.AckCumulativeWithTxn(cancelled, id, txn), context.Canceled, "ctx is checked first")
		assert.ErrorIs(t, s.AckCumulativeWithTxn(testContext(t), id, nil), ErrInvalidConfiguration,
			"the arguments are checked first")
		assertNothingSent(t, fr)
	})
	t.Run("v4 error", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, exclusiveSegment(1), sharedSegment(2)),
			StreamConsumerOptions{})
		streamDeliver(t, s, fr.receiver(1), a)
		last := streamDeliver(t, s, fr.receiver(2), b).ID()
		v4err := errors.New("consumer state is closed")
		fr.receiver(2).setAckHook(func() error { return v4err })

		err := s.AckCumulativeWithTxn(testContext(t), last, txn)
		var v5err *Error
		require.ErrorAs(t, err, &v5err)
		assert.ErrorIs(t, err, v4err)
		got := fr.receiver(1).cumulativeTxnAcked()
		require.Len(t, got, 1, "the other segments are still acknowledged")
		assert.Equal(t, a, got[0].id)
		assert.Zero(t, inflightAcksOf(s, streamSegmentOf(s, 2)), "a failed acknowledgment is no longer in flight")
	})
	t.Run("transaction not open", func(t *testing.T) {
		fr := newFakeReceivers()
		s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
		ctx := testContext(t)
		for _, state := range []pulsar.TxnState{pulsar.TxnCommitting, pulsar.TxnAborting, pulsar.TxnCommitted,
			pulsar.TxnAborted, pulsar.TxnError, pulsar.TxnTimeout} {
			v4txn := &fakeV4Transaction{}
			v4txn.setState(state)
			ended := &Transaction{v4: v4txn}
			assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, id, ended), ErrTransactionConflict,
				"a transaction that is %s", state)
			assert.ErrorIs(t, s.AckCumulativeWithTxn(cancelled, id, ended), context.Canceled,
				"ctx is checked before the state")
		}
		assertNothingSent(t, fr)

		// A position that the transaction acknowledged before it committed is no longer skipped.
		v4txn := &fakeV4Transaction{}
		last := streamDeliver(t, s, fr.receiver(1), a).ID()
		require.NoError(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: v4txn}))
		v4txn.setState(pulsar.TxnCommitted)
		assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: v4txn}), ErrTransactionConflict)
		assert.Len(t, fr.receiver(1).cumulativeTxnAcked(), 1)

		require.NoError(t, s.Close())
		assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: v4txn}), ErrTransactionConflict,
			"the state of the transaction is checked before the consumer")
	})
}

// TestStreamAckCumulativeWithTxnLostSegment acknowledges in a transaction an id whose vector holds a
// position of a segment whose consumer was lost: the messages that this consumer delivered are
// redelivered to the next one, so the call fails with ErrNotConnected and sends nothing, on any
// segment, instead of skipping the segment as AckCumulative does. It keeps failing once the segment
// is attached again, since the position comes from the lost consumer.
func TestStreamAckCumulativeWithTxnLostSegment(t *testing.T) {
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	fr := newFakeReceivers()
	s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
	ctx := testContext(t)
	txn := &Transaction{v4: &fakeV4Transaction{}}
	r1, lost := fr.receiver(1), fr.receiver(2)
	streamDeliver(t, s, r1, a)
	last := streamDeliver(t, s, lost, b).ID()
	restored, err := ParseMessageID(last.Bytes())
	require.NoError(t, err)
	waiting, release := fr.hold(2)
	defer release()
	assertNothingSent := func(t *testing.T) {
		t.Helper()
		assert.Empty(t, r1.cumulativeTxnAcked(), "nothing is sent on the other segments")
		assert.Empty(t, lost.cumulativeTxnAcked())
		mark := txnMarkOf(s, streamSegmentOf(s, 1))
		assert.Nil(t, mark, "nothing is recorded on the other segments")
	}

	lost.Close() // v4 gave up reconnecting
	require.Eventually(t, func() bool { return !slices.Contains(streamAttached(s), 2) }, queueTestWait,
		time.Millisecond)
	assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, last, txn), ErrNotConnected, "the consumer of segment 2 is lost")
	<-waiting
	assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, last, txn), ErrNotConnected, "segment 2 is being subscribed again")
	assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, restored, txn), ErrNotConnected,
		"segment 2 has no working consumer for the position of a restored id")
	assertNothingSent(t)

	release()
	requireReattached(t, s, fr, 2, lost)
	next := fr.receiver(2)
	assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, last, txn), ErrNotConnected,
		"the position comes from the lost consumer of segment 2")
	assertNothingSent(t)
	assert.Empty(t, next.cumulativeTxnAcked())

	// The new consumer redelivers the message, which is acknowledged on it.
	redelivered := streamDeliver(t, s, next, b).ID()
	require.NoError(t, s.AckCumulativeWithTxn(ctx, redelivered, txn))
	assert.Len(t, r1.cumulativeTxnAcked(), 1)
	assert.Len(t, next.cumulativeTxnAcked(), 1)
}

// TestStreamAckCumulativeWithTxnSkipsReleasedSegment skips without an error the position of a
// segment that the consumer released once its drain completed, which required every message that
// it delivered to be acknowledged: it left the assignment, or it was subscribed again in the other
// mode. A restored id skips the positions of a segment that the consumer does not hold, as
// AckCumulative does.
func TestStreamAckCumulativeWithTxnSkipsReleasedSegment(t *testing.T) {
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	for _, tt := range []struct {
		name   string
		next   *assignment
		attach []int64
	}{
		{name: "left the assignment", next: streamAssignment(2, 1), attach: []int64{1}},
		{name: "mode flip", next: newStreamAssignment(2, exclusiveSegment(1), sharedSegment(2)), attach: []int64{1, 2}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fr := newFakeReceivers()
			s := startFakeStreamConsumer(t, fr, streamAssignment(1, 1, 2), StreamConsumerOptions{})
			ctx := testContext(t)
			r1, r2 := fr.receiver(1), fr.receiver(2)
			streamDeliver(t, s, r1, a)
			last := streamDeliver(t, s, r2, b).ID()
			restored, err := ParseMessageID(last.Bytes())
			require.NoError(t, err)

			s.onAssignment(tt.next)
			requireDraining(t, s, 2)
			require.NoError(t, s.AckCumulative(ctx, last))
			require.Eventually(t, func() bool { return r2.isClosed() && !isDraining(s, 2) }, queueTestWait,
				time.Millisecond, "the drain completes")
			requireAttached(t, s, tt.attach...)

			txn := &Transaction{v4: &fakeV4Transaction{}}
			require.NoError(t, s.AckCumulativeWithTxn(ctx, last, txn))
			assert.Equal(t, []txnAck{{id: a, txn: txn.v4}}, r1.cumulativeTxnAcked())
			assert.Empty(t, r2.cumulativeTxnAcked(), "the released segment is skipped")
			if r := fr.receiver(2); r != r2 {
				assert.Empty(t, r.txnAcked(), "the position is not sent to the next consumer of the segment")
			}
			if tt.name == "left the assignment" {
				require.NoError(t, s.AckCumulativeWithTxn(ctx, restored, &Transaction{v4: &fakeV4Transaction{}}))
				assert.Empty(t, r2.cumulativeTxnAcked())
			}
		})
	}
}

// TestStreamAckCumulativeWithTxnFailureAfterDetach fails a transactional acknowledgment after the
// consumer stopped holding its segment: the consumer of the segment was lost, or the consumer
// closed, while the acknowledgment was in flight. The failure is returned, unlike the failure of a
// plain acknowledgment there, since the messages are redelivered.
func TestStreamAckCumulativeWithTxnFailureAfterDetach(t *testing.T) {
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	v4err := errors.New("consumer state is closed")
	for _, tt := range []struct {
		name   string
		detach func(t *testing.T, s *StreamConsumer[string], r *fakeReceiver)
		want   *Error
	}{
		{
			name: "consumer lost", want: ErrNotConnected,
			detach: func(t *testing.T, s *StreamConsumer[string], r *fakeReceiver) {
				r.Close()
				require.Eventually(t, func() bool { return !slices.Contains(streamAttached(s), 2) }, queueTestWait,
					time.Millisecond)
			},
		},
		{
			name: "consumer closed", want: ErrAlreadyClosed,
			detach: func(t *testing.T, s *StreamConsumer[string], _ *fakeReceiver) { require.NoError(t, s.Close()) },
		},
	} {
		for _, shared := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/shared=%v", tt.name, shared), func(t *testing.T) {
				fr := newFakeReceivers()
				seg2 := exclusiveSegment(2)
				if shared {
					seg2 = sharedSegment(2)
				}
				s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, exclusiveSegment(1), seg2),
					StreamConsumerOptions{})
				_, release := fr.hold(2)
				defer release()
				streamDeliver(t, s, fr.receiver(1), a)
				r2 := fr.receiver(2)
				last := streamDeliver(t, s, r2, b).ID()
				r2.setAckHook(func() error {
					tt.detach(t, s, r2)
					return v4err
				})

				err := s.AckCumulativeWithTxn(testContext(t), last, &Transaction{v4: &fakeV4Transaction{}})
				assert.ErrorIs(t, err, tt.want)
				assert.ErrorIs(t, err, v4err)
			})
		}
	}
}

// TestStreamAckCumulativeWithTxnFailureWhileDraining fails a transactional acknowledgment on a
// segment that starts draining while the acknowledgment is in flight: the consumer still holds the
// segment, so the failure is returned and undone, as on an attached segment (R14 on a shared
// segment, R15 on one owned alone), and the drain waits until a retry acknowledges the messages.
func TestStreamAckCumulativeWithTxnFailureWhileDraining(t *testing.T) {
	a := pulsar.NewMessageID(11, 1, -1, 0)
	b := pulsar.NewMessageID(22, 1, -1, 0)
	v4err := errors.New("TransactionConflict")
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared=%v", shared), func(t *testing.T) {
			fr := newFakeReceivers()
			seg2 := exclusiveSegment(2)
			if shared {
				seg2 = sharedSegment(2)
			}
			s := startFakeStreamConsumer(t, fr, newStreamAssignment(1, exclusiveSegment(1), seg2),
				StreamConsumerOptions{})
			ctx := testContext(t)
			streamDeliver(t, s, fr.receiver(1), a)
			r2 := fr.receiver(2)
			sc2 := streamSegmentOf(s, 2)
			last := streamDeliver(t, s, r2, b).ID()
			r2.setAckHook(func() error {
				s.onAssignment(newStreamAssignment(2, exclusiveSegment(1)))
				requireDraining(t, s, 2)
				return v4err
			})

			txn1 := &fakeV4Transaction{}
			assert.ErrorIs(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: txn1}), v4err)
			if shared {
				assert.Equal(t, 1, unackedCount(s, sc2), "the message goes back among the unacknowledged ones")
			} else {
				mark := txnMarkOf(s, sc2)
				assert.Nil(t, mark, "the mark goes back to where it was")
			}
			assert.Never(t, r2.isClosed, streamQuiet, 10*time.Millisecond, "the drain waits for the message")

			r2.setAckHook(nil)
			txn2 := &fakeV4Transaction{}
			require.NoError(t, s.AckCumulativeWithTxn(ctx, last, &Transaction{v4: txn2}))
			require.Eventually(t, func() bool { return r2.isClosed() && !isDraining(s, 2) }, queueTestWait,
				time.Millisecond, "the drain completes")
		})
	}
}

// txnMarkOf returns the mark of sc, a segment of s owned alone.
func txnMarkOf(s *StreamConsumer[string], sc *streamSegment) pulsar.MessageID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return sc.txnAcked
}

// streamDeliver delivers a message with id from r, the consumer of a segment of s, and returns it
// as s receives it.
func streamDeliver(t *testing.T, s *StreamConsumer[string], r *fakeReceiver, id pulsar.MessageID) *Message[string] {
	t.Helper()
	r.deliver(id, id.String())
	m, err := s.Receive(testContext(t))
	require.NoError(t, err)
	require.Equal(t, id, m.ID().v4ID())
	return m
}

// unackedCount returns the number of messages put into the queue from sc, a shared segment of s,
// that are not acknowledged.
func unackedCount[T any](s *StreamConsumer[T], sc *streamSegment) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(sc.unacked)
}

// streamAssignment returns an assignment at epoch whose segments ids the consumer owns alone.
func streamAssignment(epoch uint64, ids ...int64) *assignment {
	a := &assignment{epoch: epoch}
	for _, id := range ids {
		a.segments = append(a.segments, assignedSegment{
			id: id, attachTopic: fmt.Sprintf("segment://public/default/stream/0000-ffff-%d", id),
		})
	}
	return a
}

// sharedSegment returns segment id, shared with other consumers by entry bucket.
func sharedSegment(id int64) assignedSegment {
	return assignedSegment{
		id:           id,
		attachTopic:  fmt.Sprintf("segment://public/default/stream/0000-ffff-%d", id),
		bucketRanges: []int{0, 0x7fff, 0x8000, 0xffff},
	}
}

// newFakeStreamConsumer returns a stream consumer of string values on c that is not started,
// whose segment consumers come from fr and whose session is a fakeStreamSession.
func newFakeStreamConsumer(c *Client, fr *fakeReceivers, o StreamConsumerOptions) *StreamConsumer[string] {
	if o.Topic == "" {
		o.Topic = streamTestTopic
	}
	if o.Subscription == "" {
		o.Subscription = "sub"
	}
	return newStreamConsumer(c, StringSchema(), o, fr.subscribeStream, &fakeStreamSession{fr: fr})
}

// startFakeStreamConsumer starts a stream consumer of string values on a new fake client and the
// initial assignment, and fails the test if it does not start. The consumer is closed when the
// test ends.
func startFakeStreamConsumer(t *testing.T, fr *fakeReceivers, initial *assignment,
	o StreamConsumerOptions) *StreamConsumer[string] {
	t.Helper()
	s := newFakeStreamConsumer(newFakeQueueClient(), fr, o)
	require.NoError(t, s.start(testContext(t), streamTestTopic, initial))
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// fakeStreamSession is a streamSession that records its closes and how many receivers of fr were
// still open at the last one.
type fakeStreamSession struct {
	fr *fakeReceivers

	mu     sync.Mutex
	closes int
	open   int
}

func (f *fakeStreamSession) close() {
	open := f.fr.open()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	f.open = open
}

func (f *fakeStreamSession) closeCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closes
}

func (f *fakeStreamSession) openAtClose() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.open
}

func streamSessionOf[T any](s *StreamConsumer[T]) *fakeStreamSession {
	return s.session.(*fakeStreamSession)
}
