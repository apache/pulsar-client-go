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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

// The namespace and the topics of the namespace queue tests.
const (
	nsQueueNamespace = "public/ns"
	nsQueueTopicA    = "topic://public/ns/a"
	nsQueueTopicB    = "topic://public/ns/b"
)

// nsQueueHarness runs a namespace queue consumer on the fakes of dag_watch_test.go. Its children
// are fake queue consumers: each topic has its own fakeReceivers, and each child of a topic has
// one segment, 1.
type nsQueueHarness struct {
	nsWatchFake
	client *Client
	parent *QueueConsumer[string] // set by start

	mu        sync.Mutex
	receivers map[string]*fakeReceivers
	children  map[string][]*QueueConsumer[string] // the children attached for each topic, in order
	gates     map[string]chan struct{}            // the topics whose attaches wait until their context ends
}

func newNSQueueHarness() *nsQueueHarness {
	return &nsQueueHarness{
		nsWatchFake: newNSWatchFake(),
		client:      newFakeQueueClient(),
		receivers:   make(map[string]*fakeReceivers),
		children:    make(map[string][]*QueueConsumer[string]),
		gates:       make(map[string]chan struct{}),
	}
}

// startNSQueue returns a harness whose namespace consumer started with topics as the first
// snapshot. The consumer is closed when the test ends.
func startNSQueue(t *testing.T, topics ...string) *nsQueueHarness {
	t.Helper()
	h := newNSQueueHarness()
	res := h.startAsync(testContext(t))
	h.answerWatch(t, func(id uint64) *pb.BaseCommand { return topicsSnapshot(id, topics...) })
	r := awaitNSQueueStart(t, res)
	require.NoError(t, r.err)
	h.parent = r.q
	t.Cleanup(func() { _ = h.parent.Close() })
	return h
}

type nsQueueStartResult struct {
	q   *QueueConsumer[string]
	err error
}

// startAsync calls startNamespaceQueue on another goroutine, since it blocks until the first
// snapshot.
func (h *nsQueueHarness) startAsync(ctx context.Context) <-chan nsQueueStartResult {
	o := QueueConsumerOptions{Subscription: "sub", Name: "ns-consumer",
		Namespace: &NamespaceSelector{Name: nsQueueNamespace}}
	ch := make(chan nsQueueStartResult, 1)
	go func() {
		q, err := startNamespaceQueue(ctx, h.client, StringSchema(), o, h.deps(), h.attach)
		ch <- nsQueueStartResult{q: q, err: err}
	}()
	return ch
}

func awaitNSQueueStart(t *testing.T, ch <-chan nsQueueStartResult) nsQueueStartResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(dagWatchWait):
		require.FailNow(t, "startNamespaceQueue did not return")
		return nsQueueStartResult{}
	}
}

// attach is the attach of the namespace consumer: it makes a fake child of topic, after waiting
// for the topic's gate, if any, or for ctx to end.
func (h *nsQueueHarness) attach(ctx context.Context, topic string,
	spec *nsChildSpec[string]) (*QueueConsumer[string], error) {
	h.mu.Lock()
	gate, fr := h.gates[topic], h.receiversLocked(topic)
	h.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	q := newQueueConsumer(h.client, StringSchema(), QueueConsumerOptions{Topic: topic, Subscription: "sub"},
		fr.subscribe)
	q.asChild(spec)
	if err := q.start(ctx, &segmentLayout{epoch: 1, topic: topic, active: []segment{queueSegment(1)}}); err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.children[topic] = append(h.children[topic], q)
	h.mu.Unlock()
	return q, nil
}

// hold makes the attaches of topic wait until their context ends.
func (h *nsQueueHarness) hold(topic string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.gates[topic] = make(chan struct{})
}

func (h *nsQueueHarness) receiversLocked(topic string) *fakeReceivers {
	fr := h.receivers[topic]
	if fr == nil {
		fr = newFakeReceivers()
		h.receivers[topic] = fr
	}
	return fr
}

// receiver returns the consumer of segment 1 of the latest child of topic.
func (h *nsQueueHarness) receiver(topic string) *fakeReceiver {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.receiversLocked(topic).receiver(1)
}

// childrenOf returns the children attached for topic, in order.
func (h *nsQueueHarness) childrenOf(topic string) []*QueueConsumer[string] {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*QueueConsumer[string](nil), h.children[topic]...)
}

// remove removes topic from the set and waits until its child is closed.
func (h *nsQueueHarness) remove(t *testing.T, topic string) {
	t.Helper()
	children := h.childrenOf(topic)
	require.NotEmpty(t, children)
	old := children[len(children)-1]
	h.diff([]string{topic}, nil)
	require.Eventually(t, func() bool {
		_, attached := h.parent.ns.topics.attached(topic)
		return !attached && !h.parent.ns.topics.inSet(topic) && old.isClosed()
	}, dagWatchWait, time.Millisecond)
}

// readdHeld adds topic to the set again, with its attach held, and waits until it is in the set.
func (h *nsQueueHarness) readdHeld(t *testing.T, topic string) {
	t.Helper()
	h.hold(topic)
	h.diff(nil, []string{topic})
	require.Eventually(t, func() bool { return h.parent.ns.topics.inSet(topic) }, dagWatchWait, time.Millisecond)
	_, attached := h.parent.ns.topics.attached(topic)
	require.False(t, attached)
}

// deliver delivers a message with id from the latest child of topic, and returns it as the
// namespace consumer receives it.
func (h *nsQueueHarness) deliver(t *testing.T, topic string, id pulsar.MessageID) *Message[string] {
	t.Helper()
	r := h.receiver(topic)
	require.NotNil(t, r)
	r.deliver(id, id.String())
	m, err := h.parent.Receive(testContext(t))
	require.NoError(t, err)
	require.Equal(t, topic, m.Topic())
	require.NotNil(t, m.ID().parentTopic)
	require.Equal(t, topic, *m.ID().parentTopic)
	require.Equal(t, id, m.ID().v4ID())
	return m
}

func TestSubscribeQueueChecksTarget(t *testing.T) {
	// Nothing listens on this address, so a check made after network I/O fails differently.
	c, err := NewClient(ClientOptions{URL: "pulsar://127.0.0.1:1", Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, tt := range invalidTargets() {
		t.Run(tt.name, func(t *testing.T) {
			q, err := SubscribeQueue(ctx, c, StringSchema(),
				QueueConsumerOptions{Topic: tt.topic, Namespace: tt.ns, Subscription: "sub"})
			assert.Nil(t, q)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
		})
	}
	t.Run("namespace and dead letter", func(t *testing.T) {
		q, err := SubscribeQueue(ctx, c, StringSchema(), QueueConsumerOptions{
			Namespace: &NamespaceSelector{Name: nsQueueNamespace}, Subscription: "sub",
			DeadLetter: &DeadLetterPolicy{MaxRedeliveries: 3},
		})
		assert.Nil(t, q)
		assert.ErrorIs(t, err, ErrInvalidConfiguration)
	})
}

func TestNamespaceQueueChildOptions(t *testing.T) {
	parent := QueueConsumerOptions{
		Subscription: "sub", Name: "app", ReceiverQueueSize: 7,
		Namespace: &NamespaceSelector{Name: nsQueueNamespace}, SubscriptionProperties: map[string]string{"k": "v"},
	}
	got := queueChildOptions(parent, "topic://public/ns/orders")
	assert.Equal(t, "topic://public/ns/orders", got.Topic)
	assert.Nil(t, got.Namespace)
	assert.Equal(t, "app-orders", got.Name)
	assert.Equal(t, "sub", got.Subscription)
	assert.Equal(t, 7, got.ReceiverQueueSize)
	assert.Equal(t, map[string]string{"k": "v"}, got.SubscriptionProperties)

	parent.Name = ""
	assert.Empty(t, queueChildOptions(parent, "topic://public/ns/orders").Name,
		"the child of an unnamed consumer is unnamed")
}

func TestNamespaceQueueRoutesAcks(t *testing.T) {
	h := startNSQueue(t, nsQueueTopicA, nsQueueTopicB)
	assert.Equal(t, "namespace://public/ns", h.parent.Topic())
	assert.Equal(t, "sub", h.parent.Subscription())
	assert.Equal(t, "ns-consumer", h.parent.Name())
	assert.Equal(t, 1, childCount(h.client), "only the namespace consumer is registered with the client")
	ctx := testContext(t)
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	a2 := pulsar.NewMessageID(11, 2, -1, 0)
	ra, rb := h.receiver(nsQueueTopicA), h.receiver(nsQueueTopicB)

	m := h.deliver(t, nsQueueTopicA, a1)
	require.NoError(t, h.parent.Ack(ctx, m.ID()))
	h.parent.Nack(m.ID())
	assert.Equal(t, []pulsar.MessageID{a1}, ra.acked())
	assert.Equal(t, []pulsar.MessageID{a1}, ra.nacked())

	parsed, err := ParseMessageID(m.ID().Bytes())
	require.NoError(t, err)
	require.NoError(t, h.parent.Ack(ctx, parsed))
	assert.Equal(t, []positionKey{positionOf(a1), positionOf(a1)}, positionsOf(ra.acked()),
		"a restored id names its topic too")

	// An id that does not name its topic.
	fr := newFakeReceivers()
	single := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
	fr.receiver(1).deliver(a1, "single")
	foreign, err := single.Receive(ctx)
	require.NoError(t, err)
	for _, id := range []MessageID{foreign.ID(), {}, EarliestMessageID()} {
		assert.ErrorIs(t, h.parent.Ack(ctx, id), ErrInvalidConfiguration, id.String())
		h.parent.Nack(id) // ignored
	}
	assert.Empty(t, fr.receiver(1).acked())
	assert.Empty(t, fr.receiver(1).nacked())
	assert.Len(t, ra.acked(), 2)
	assert.Len(t, ra.nacked(), 1)
	assert.Empty(t, rb.acked(), "b's receiver gets nothing")
	assert.Empty(t, rb.nacked(), "b's receiver gets nothing")

	// a2 is in the queue when a leaves the set: it is still received, and acknowledges nothing.
	ra.deliver(a2, "a2")
	require.Eventually(t, func() bool { return queuedCount(h.parent.queue) == 1 }, dagWatchWait, time.Millisecond)
	h.remove(t, nsQueueTopicA)
	m2, err := h.parent.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, nsQueueTopicA, m2.Topic())
	require.NoError(t, h.parent.Ack(ctx, m2.ID()))
	require.NoError(t, h.parent.Ack(ctx, m.ID()))
	h.parent.Nack(m2.ID())
	assert.Len(t, ra.acked(), 2, "nothing is sent for a topic that left the set")
	assert.Len(t, ra.nacked(), 1, "nothing is sent for a topic that left the set")

	// b's messages still go to b.
	b1 := pulsar.NewMessageID(21, 1, -1, 0)
	require.NoError(t, h.parent.Ack(ctx, h.deliver(t, nsQueueTopicB, b1).ID()))
	assert.Equal(t, []pulsar.MessageID{b1}, rb.acked())
}

func TestNamespaceQueueAckWithTxnRouting(t *testing.T) {
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	newTxn := func() *Transaction { return &Transaction{v4: &fakeV4Transaction{}} }

	t.Run("attached", func(t *testing.T) {
		h := startNSQueue(t, nsQueueTopicA, nsQueueTopicB)
		m := h.deliver(t, nsQueueTopicA, a1)
		v4txn := &fakeV4Transaction{}
		require.NoError(t, h.parent.AckWithTxn(testContext(t), m.ID(), &Transaction{v4: v4txn}))
		ra := h.receiver(nsQueueTopicA)
		got := ra.txnAcked()
		require.Len(t, got, 1)
		assert.Equal(t, batchIndexAckID(segmentAckID(a1)), got[0].id)
		assert.Same(t, v4txn, got[0].txn)
		assert.Empty(t, ra.acked(), "the plain ack is not used")
		assert.Empty(t, h.receiver(nsQueueTopicB).txnAcked())
	})

	t.Run("checks", func(t *testing.T) {
		h := startNSQueue(t, nsQueueTopicA)
		m := h.deliver(t, nsQueueTopicA, a1)
		ctx := testContext(t)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		assert.ErrorIs(t, h.parent.AckWithTxn(ctx, m.ID(), nil), ErrInvalidConfiguration)
		assert.ErrorIs(t, h.parent.AckWithTxn(ctx, MessageID{}, newTxn()), ErrInvalidConfiguration)
		assert.ErrorIs(t, h.parent.AckWithTxn(cancelled, m.ID(), newTxn()), context.Canceled)
		assert.ErrorIs(t, h.parent.AckWithTxn(ctx, newMessageID(1, a1), newTxn()), ErrInvalidConfiguration,
			"an id that does not name its topic")
		assert.Empty(t, h.receiver(nsQueueTopicA).txnAcked())
	})

	t.Run("in the set but not attached", func(t *testing.T) {
		h := startNSQueue(t, nsQueueTopicA)
		m := h.deliver(t, nsQueueTopicA, a1)
		old := h.receiver(nsQueueTopicA)
		h.remove(t, nsQueueTopicA)
		h.readdHeld(t, nsQueueTopicA)
		assert.ErrorIs(t, h.parent.AckWithTxn(testContext(t), m.ID(), newTxn()), ErrNotConnected)
		require.NoError(t, h.parent.Ack(testContext(t), m.ID()), "a plain ack drops the id")
		assert.Empty(t, old.txnAcked())
		assert.Empty(t, old.acked())
	})

	t.Run("removed", func(t *testing.T) {
		h := startNSQueue(t, nsQueueTopicA, nsQueueTopicB)
		mb := h.deliver(t, nsQueueTopicB, pulsar.NewMessageID(21, 1, -1, 0))
		rb := h.receiver(nsQueueTopicB)
		h.remove(t, nsQueueTopicB)
		require.NoError(t, h.parent.AckWithTxn(testContext(t), mb.ID(), newTxn()))
		assert.Empty(t, rb.txnAcked())

		ma := h.deliver(t, nsQueueTopicA, a1)
		require.NoError(t, h.parent.AckWithTxn(testContext(t), ma.ID(), newTxn()))
		assert.Len(t, h.receiver(nsQueueTopicA).txnAcked(), 1, "a is still acknowledged")
	})

	// The topic's child closes during the acknowledgment, as its topic leaves the set: the
	// acknowledgment is dropped, unless the topic is in the set again, whose new child will
	// redeliver the message.
	for _, rejoin := range []bool{false, true} {
		name := "removed during the ack"
		if rejoin {
			name = "removed and added again during the ack"
		}
		t.Run(name, func(t *testing.T) {
			h := startNSQueue(t, nsQueueTopicA)
			m := h.deliver(t, nsQueueTopicA, a1)
			r := h.receiver(nsQueueTopicA)
			r.setAckHook(func() error {
				h.remove(t, nsQueueTopicA)
				if rejoin {
					h.readdHeld(t, nsQueueTopicA)
				}
				return errors.New("consumer state is closed")
			})
			err := h.parent.AckWithTxn(testContext(t), m.ID(), newTxn())
			if rejoin {
				assert.ErrorIs(t, err, ErrNotConnected)
				assert.NotErrorIs(t, err, ErrAlreadyClosed, "the consumer itself is open")
			} else {
				assert.NoError(t, err)
			}
			assert.Empty(t, r.txnAcked())
		})
	}
}

func TestNamespaceQueueClose(t *testing.T) {
	h := startNSQueue(t, nsQueueTopicA, nsQueueTopicB)
	m := h.deliver(t, nsQueueTopicA, pulsar.NewMessageID(11, 1, -1, 0))

	require.NoError(t, h.parent.Close())
	closes := tcCommands(h.cnx, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE)
	require.Len(t, closes, 1)
	assert.Equal(t, h.id, closes[0].(*pb.CommandWatchScalableTopicsClose).GetWatchId())
	for _, topic := range []string{nsQueueTopicA, nsQueueTopicB} {
		children := h.childrenOf(topic)
		require.Len(t, children, 1, topic)
		assert.True(t, children[0].isClosed(), topic)
		assert.Equal(t, 1, h.receiver(topic).closeCount(), topic)
		assert.Empty(t, h.receiver(topic).acked(), "Close acknowledges nothing")
	}
	ctx := testContext(t)
	_, err := h.parent.Receive(ctx)
	assert.ErrorIs(t, err, ErrAlreadyClosed)
	_, err = h.parent.ReceiveBatch(ctx, 10)
	assert.ErrorIs(t, err, ErrAlreadyClosed)
	assert.ErrorIs(t, h.parent.Ack(ctx, m.ID()), ErrAlreadyClosed)
	assert.ErrorIs(t, h.parent.AckWithTxn(ctx, m.ID(), &Transaction{v4: &fakeV4Transaction{}}), ErrAlreadyClosed)
	h.parent.Nack(m.ID())
	assert.Empty(t, h.receiver(nsQueueTopicA).nacked())
	assert.Zero(t, childCount(h.client))

	require.NoError(t, h.parent.Close())
	assert.Len(t, tcCommands(h.cnx, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE), 1, "Close is idempotent")
	for _, topic := range []string{nsQueueTopicA, nsQueueTopicB} {
		assert.Equal(t, 1, h.receiver(topic).closeCount(), topic)
	}
}

func TestNamespaceQueueStartFailure(t *testing.T) {
	t.Run("watch", func(t *testing.T) {
		h := newNSQueueHarness()
		res := h.startAsync(testContext(t))
		h.answerWatch(t, func(id uint64) *pb.BaseCommand {
			return topicsErrorUpdate(id, pb.ServerError_AuthorizationError)
		})
		r := awaitNSQueueStart(t, res)
		assert.Nil(t, r.q)
		assert.ErrorIs(t, r.err, ErrAuthorization)
		assert.Zero(t, childCount(h.client))
	})

	t.Run("context ends while a topic attaches", func(t *testing.T) {
		h := newNSQueueHarness()
		h.hold(nsQueueTopicB)
		ctx, cancel := context.WithCancel(testContext(t))
		res := h.startAsync(ctx)
		h.answerWatch(t, func(id uint64) *pb.BaseCommand { return topicsSnapshot(id, nsQueueTopicA, nsQueueTopicB) })
		require.Eventually(t, func() bool { return len(h.childrenOf(nsQueueTopicA)) == 1 }, dagWatchWait,
			time.Millisecond)
		cancel()
		r := awaitNSQueueStart(t, res)
		assert.Nil(t, r.q)
		assert.ErrorIs(t, r.err, context.Canceled)
		assert.True(t, h.childrenOf(nsQueueTopicA)[0].isClosed(), "the attached child is closed")
		assert.Len(t, tcCommands(h.cnx, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE), 1, "the watch is closed")
		assert.Zero(t, childCount(h.client))
	})
}
