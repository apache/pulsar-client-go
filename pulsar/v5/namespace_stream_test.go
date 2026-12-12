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
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// The namespace and the topics of the namespace stream tests.
const (
	nsStreamNamespace = "public/ns"
	nsStreamTopicA    = "topic://public/ns/a"
	nsStreamTopicB    = "topic://public/ns/b"
)

// nsWatchFake is the watch of a namespace consumer under test, on the fakes of dag_watch_test.go.
type nsWatchFake struct {
	pool *fakePool
	cnx  *fakeConn // the connection of the watch, set by answerWatch
	id   uint64    // the watch id, set by answerWatch
}

func newNSWatchFake() nsWatchFake { return nsWatchFake{pool: &fakePool{scalable: true}} }

func (w *nsWatchFake) deps() topicsWatchDeps {
	return topicsWatchDeps{
		pool:        w.pool,
		rpc:         &fakeRPC{},
		serviceHost: func() (*url.URL, error) { return topicsWatchServiceURL, nil },
		logger:      log.DefaultNopLogger(),
	}
}

// answerWatch waits for the watch request and answers it with cmd, which build makes for the
// watch id.
func (w *nsWatchFake) answerWatch(t *testing.T, build func(id uint64) *pb.BaseCommand) {
	t.Helper()
	require.Eventually(t, func() bool {
		c := w.pool.connAt(0)
		return c != nil && len(tcCommands(c, pb.BaseCommand_WATCH_SCALABLE_TOPICS)) > 0
	}, dagWatchWait, time.Millisecond)
	w.cnx = w.pool.connAt(0)
	w.id = tcCommands(w.cnx, pb.BaseCommand_WATCH_SCALABLE_TOPICS)[0].(*pb.CommandWatchScalableTopics).GetWatchId()
	w.cnx.handler(w.id).HandleScalableCommand(build(w.id))
}

// diff sends a diff of the topic set on the watch.
func (w *nsWatchFake) diff(removed, added []string) {
	w.cnx.handler(w.id).HandleScalableCommand(topicsDiff(w.id, removed, added))
}

// nsStreamHarness runs a namespace stream consumer on the fakes of dag_watch_test.go. Its children
// are fake stream consumers: each topic has its own fakeReceivers, and each child of a topic owns
// segment 1 alone, unless the topic is in shared.
type nsStreamHarness struct {
	nsWatchFake
	client *Client
	parent *StreamConsumer[string] // set by start

	mu        sync.Mutex
	receivers map[string]*fakeReceivers
	children  map[string][]*StreamConsumer[string] // the children attached for each topic, in order
	gates     map[string]chan struct{}             // the topics whose attaches wait until their context ends
	shared    map[string]bool                      // the topics whose children share segment 1
}

func newNSStreamHarness() *nsStreamHarness {
	return &nsStreamHarness{
		nsWatchFake: newNSWatchFake(),
		client:      newFakeQueueClient(),
		receivers:   make(map[string]*fakeReceivers),
		children:    make(map[string][]*StreamConsumer[string]),
		gates:       make(map[string]chan struct{}),
		shared:      make(map[string]bool),
	}
}

// startNSStream returns a harness whose namespace consumer started with topics as the first
// snapshot. The consumer is closed when the test ends.
func startNSStream(t *testing.T, topics ...string) *nsStreamHarness {
	t.Helper()
	h := newNSStreamHarness()
	h.start(t, topics...)
	return h
}

type nsStreamStartResult struct {
	s   *StreamConsumer[string]
	err error
}

// startAsync calls startNamespaceStream on another goroutine, since it blocks until the first
// snapshot.
func (h *nsStreamHarness) startAsync(ctx context.Context) <-chan nsStreamStartResult {
	o := StreamConsumerOptions{Subscription: "sub", Name: "ns-consumer",
		Namespace: &NamespaceSelector{Name: nsStreamNamespace}}
	ch := make(chan nsStreamStartResult, 1)
	go func() {
		s, err := startNamespaceStream(ctx, h.client, StringSchema(), o, h.deps(), h.attach)
		ch <- nsStreamStartResult{s: s, err: err}
	}()
	return ch
}

func awaitNSStreamStart(t *testing.T, ch <-chan nsStreamStartResult) nsStreamStartResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(dagWatchWait):
		require.FailNow(t, "startNamespaceStream did not return")
		return nsStreamStartResult{}
	}
}

// start starts the namespace consumer with topics as the first snapshot.
func (h *nsStreamHarness) start(t *testing.T, topics ...string) {
	t.Helper()
	res := h.startAsync(testContext(t))
	h.answerWatch(t, func(id uint64) *pb.BaseCommand { return topicsSnapshot(id, topics...) })
	r := awaitNSStreamStart(t, res)
	require.NoError(t, r.err)
	h.parent = r.s
	t.Cleanup(func() { _ = h.parent.Close() })
}

// attach is the attach of the namespace consumer: it makes a fake child of topic, after waiting
// for the topic's gate, if any, or for ctx to end.
func (h *nsStreamHarness) attach(ctx context.Context, topic string,
	spec *nsChildSpec[string]) (*StreamConsumer[string], error) {
	h.mu.Lock()
	gate, fr, shared := h.gates[topic], h.receiversLocked(topic), h.shared[topic]
	h.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	initial := streamAssignment(1, 1)
	if shared {
		initial = newStreamAssignment(1, sharedSegment(1))
	}
	s := newFakeStreamConsumer(h.client, fr, StreamConsumerOptions{Topic: topic})
	s.asChild(spec)
	if err := s.start(ctx, topic, initial); err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.children[topic] = append(h.children[topic], s)
	h.mu.Unlock()
	return s, nil
}

// hold makes the attaches of topic wait until their context ends.
func (h *nsStreamHarness) hold(topic string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.gates[topic] = make(chan struct{})
}

func (h *nsStreamHarness) receiversLocked(topic string) *fakeReceivers {
	fr := h.receivers[topic]
	if fr == nil {
		fr = newFakeReceivers()
		h.receivers[topic] = fr
	}
	return fr
}

// receiver returns the consumer of segment 1 of the latest child of topic.
func (h *nsStreamHarness) receiver(topic string) *fakeReceiver {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.receiversLocked(topic).receiver(1)
}

// childrenOf returns the children attached for topic, in order.
func (h *nsStreamHarness) childrenOf(topic string) []*StreamConsumer[string] {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*StreamConsumer[string](nil), h.children[topic]...)
}

// remove removes topic from the set and waits until its child is closed and forgotten.
func (h *nsStreamHarness) remove(t *testing.T, topic string) {
	t.Helper()
	children := h.childrenOf(topic)
	require.NotEmpty(t, children)
	old := children[len(children)-1]
	h.diff([]string{topic}, nil)
	require.Eventually(t, func() bool {
		_, attached := h.parent.ns.topics.attached(topic)
		return !attached && !h.parent.ns.topics.inSet(topic) && isClosedChild(old) && !h.stamped(topic, old)
	}, dagWatchWait, time.Millisecond)
}

// readd adds topic to the set again and waits until a new child is attached.
func (h *nsStreamHarness) readd(t *testing.T, topic string) *StreamConsumer[string] {
	t.Helper()
	before := len(h.childrenOf(topic))
	h.diff(nil, []string{topic})
	require.Eventually(t, func() bool {
		child, ok := h.parent.ns.topics.attached(topic)
		children := h.childrenOf(topic)
		return ok && len(children) == before+1 && child == children[before]
	}, dagWatchWait, time.Millisecond)
	children := h.childrenOf(topic)
	return children[len(children)-1]
}

// readdHeld adds topic to the set again with its attach held, and waits until it is in the set.
func (h *nsStreamHarness) readdHeld(t *testing.T, topic string) {
	t.Helper()
	h.hold(topic)
	h.diff(nil, []string{topic})
	require.Eventually(t, func() bool { return h.parent.ns.topics.inSet(topic) }, dagWatchWait, time.Millisecond)
	_, attached := h.parent.ns.topics.attached(topic)
	require.False(t, attached)
}

// stamped reports whether the latest entry of topic comes from child.
func (h *nsStreamHarness) stamped(topic string, child *StreamConsumer[string]) bool {
	n := h.parent.ns
	n.mu.Lock()
	defer n.mu.Unlock()
	id, ok := n.latest[topic]
	return ok && id.consumer == child.uid
}

func isClosedChild(s *StreamConsumer[string]) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// deliver delivers a message with id from the latest child of topic, and returns it as the
// namespace consumer receives it.
func (h *nsStreamHarness) deliver(t *testing.T, topic string, id pulsar.MessageID) *Message[string] {
	t.Helper()
	r := h.receiver(topic)
	require.NotNil(t, r)
	r.deliver(id, id.String())
	m, err := h.parent.Receive(testContext(t))
	require.NoError(t, err)
	require.Equal(t, topic, m.Topic())
	require.Equal(t, id, m.ID().v4ID())
	return m
}

// positionsOf returns the positions of ids, in order.
func positionsOf(ids []pulsar.MessageID) []positionKey {
	out := make([]positionKey, 0, len(ids))
	for _, id := range ids {
		out = append(out, positionOf(id))
	}
	return out
}

func TestSubscribeStreamChecksTarget(t *testing.T) {
	// Nothing listens on this address, so a check made after network I/O fails differently.
	c, err := NewClient(ClientOptions{URL: "pulsar://127.0.0.1:1", Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, tt := range invalidTargets() {
		t.Run(tt.name, func(t *testing.T) {
			s, err := SubscribeStream(ctx, c, StringSchema(),
				StreamConsumerOptions{Topic: tt.topic, Namespace: tt.ns, Subscription: "sub"})
			assert.Nil(t, s)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
		})
	}

	for _, name := range []string{"public/default", "my-tenant/ns.1=a:b_c"} {
		assert.NoError(t, checkTarget("", &NamespaceSelector{Name: name}), name)
	}
	assert.NoError(t, checkTarget(streamTestTopic, nil))
}

// invalidTarget is a topic and a namespace selector that checkTarget rejects together.
type invalidTarget struct {
	name  string
	topic string
	ns    *NamespaceSelector
}

// invalidTargets returns the targets that a consumer of a topic or a namespace rejects: both or
// neither set, and the invalid namespace names.
func invalidTargets() []invalidTarget {
	ns := func(name string) *NamespaceSelector { return &NamespaceSelector{Name: name} }
	return []invalidTarget{
		{name: "topic and namespace", topic: "topic://public/ns/a", ns: ns("public/ns")},
		{name: "neither"},
		{name: "one part", ns: ns("public")},
		{name: "three parts", ns: ns("a/b/c")},
		{name: "empty namespace", ns: ns("a/")},
		{name: "empty tenant", ns: ns("/b")},
		{name: "invalid character", ns: ns("a b/c")},
	}
}

func TestNamespaceStreamChildOptions(t *testing.T) {
	assert.Equal(t, "orders", localTopicName("topic://public/ns/orders"))
	parent := StreamConsumerOptions{
		Subscription: "sub", Name: "app", ReceiverQueueSize: 7,
		Namespace: &NamespaceSelector{Name: "public/ns"}, SubscriptionProperties: map[string]string{"k": "v"},
	}
	got := streamChildOptions(parent, "topic://public/ns/orders")
	assert.Equal(t, "topic://public/ns/orders", got.Topic)
	assert.Nil(t, got.Namespace)
	assert.Equal(t, "app-orders", got.Name)
	assert.Equal(t, "sub", got.Subscription)
	assert.Equal(t, 7, got.ReceiverQueueSize)
	assert.Equal(t, map[string]string{"k": "v"}, got.SubscriptionProperties)
}

func TestNamespaceStreamStampsCrossTopicVector(t *testing.T) {
	n := &streamNamespace[string]{latest: make(map[string]*MessageID)}
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	b1 := pulsar.NewMessageID(21, 1, -1, 0)
	b2 := pulsar.NewMessageID(22, 4, -1, 0)
	// The ids as the children of a and b built them.
	id1 := newStreamMessageID(1, a1, map[int64]pulsar.MessageID{1: a1})
	id1.incarnations, id1.sequence, id1.consumer = map[int64]uint64{1: 1}, 1, 101
	id2 := newStreamMessageID(2, b2, map[int64]pulsar.MessageID{1: b1, 2: b2})
	id2.incarnations, id2.sequence, id2.consumer = map[int64]uint64{1: 1, 2: 2}, 3, 102

	m1 := n.stamp(nsStreamTopicA, &Message[string]{id: id1, topic: nsStreamTopicA})
	require.NotNil(t, m1.ID().parentTopic)
	assert.Equal(t, nsStreamTopicA, *m1.ID().parentTopic)
	assert.Equal(t, map[string]map[int64]pulsar.MessageID{nsStreamTopicA: {1: a1}}, m1.ID().crossTopicVector())
	assert.Equal(t, map[string]*MessageID{nsStreamTopicA: &id1}, m1.ID().topicIDs)
	assert.Nil(t, m1.ID().multiTopic, "the vector of an id in the process is derived from topicIDs")

	m2 := n.stamp(nsStreamTopicB, &Message[string]{id: id2, topic: nsStreamTopicB})
	require.NotNil(t, m2.ID().parentTopic)
	assert.Equal(t, nsStreamTopicB, *m2.ID().parentTopic)
	assert.Equal(t, map[string]map[int64]pulsar.MessageID{
		nsStreamTopicA: {1: a1},
		nsStreamTopicB: {1: b1, 2: b2},
	}, m2.ID().crossTopicVector())
	assert.Equal(t, map[string]*MessageID{nsStreamTopicA: &id1, nsStreamTopicB: &id2}, m2.ID().topicIDs,
		"the ids as the children built them, which do not nest")
	assert.Same(t, m1.ID().topicIDs[nsStreamTopicA], m2.ID().topicIDs[nsStreamTopicA],
		"the ids of the messages share the id of a topic's message")
	assert.Equal(t, id1, *m2.ID().topicIDs[nsStreamTopicA], "a stamp leaves the shared ids alone")
	assert.Len(t, m1.ID().crossTopicVector(), 1, "a later stamp leaves the earlier ids alone")
	assert.Len(t, m1.ID().topicIDs, 1, "a later stamp leaves the earlier ids alone")

	// The bytes of an id in the process are those of the same id restored from its bytes, which
	// holds multiTopic instead of topicIDs. Their topic and segment count of 1 fixes the order.
	restored := newStreamMessageID(1, a1, map[int64]pulsar.MessageID{1: a1})
	restored.parentTopic = m1.ID().parentTopic
	restored.multiTopic = map[string]map[int64]pulsar.MessageID{nsStreamTopicA: {1: a1}}
	assert.Equal(t, restored.Bytes(), m1.ID().Bytes())

	got, err := ParseMessageID(m2.ID().Bytes())
	require.NoError(t, err)
	require.NotNil(t, got.parentTopic)
	assert.Equal(t, nsStreamTopicB, *got.parentTopic)
	require.Len(t, got.multiTopic, 2)
	for topic, want := range m2.ID().crossTopicVector() {
		vec := got.multiTopic[topic]
		require.Len(t, vec, len(want), topic)
		for seg, pos := range want {
			require.NotNil(t, vec[seg], "%s segment %d", topic, seg)
			assert.Equal(t, positionOf(pos), positionOf(vec[seg]), "%s segment %d", topic, seg)
		}
	}
	assert.Nil(t, got.topicIDs, "topicIDs are not serialized")
	assert.Zero(t, got.consumer)
	assert.Equal(t, got.multiTopic, got.crossTopicVector())
	again, err := ParseMessageID(got.Bytes())
	require.NoError(t, err)
	assert.Equal(t, got, again, "a restored id serializes its vector as it was read")
}

func TestNamespaceStreamReceivesFromChildren(t *testing.T) {
	h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
	assert.Equal(t, "namespace://public/ns", h.parent.Topic())
	assert.Equal(t, "sub", h.parent.Subscription())
	assert.Equal(t, "ns-consumer", h.parent.Name())
	assert.Equal(t, 1, childCount(h.client), "only the namespace consumer is registered with the client")

	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	b1 := pulsar.NewMessageID(21, 1, -1, 0)
	h.receiver(nsStreamTopicA).deliver(a1, "a1")
	h.receiver(nsStreamTopicB).deliver(b1, "b1")
	ctx := testContext(t)
	got := map[string]string{}
	for range 2 {
		m, err := h.parent.Receive(ctx)
		require.NoError(t, err)
		v, err := m.Value()
		require.NoError(t, err)
		got[m.Topic()] = v
		require.NotNil(t, m.ID().parentTopic)
		assert.Equal(t, m.Topic(), *m.ID().parentTopic)
	}
	assert.Equal(t, map[string]string{nsStreamTopicA: "a1", nsStreamTopicB: "b1"}, got)
}

func TestNamespaceStreamAckCumulativeFansOut(t *testing.T) {
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	a2 := pulsar.NewMessageID(11, 2, -1, 0)
	b1 := pulsar.NewMessageID(21, 1, -1, 0)
	// deliverAll delivers a1, b1 and a2, and returns the id of a2, the last message.
	deliverAll := func(t *testing.T, h *nsStreamHarness) MessageID {
		h.deliver(t, nsStreamTopicA, a1)
		h.deliver(t, nsStreamTopicB, b1)
		last := h.deliver(t, nsStreamTopicA, a2).ID()
		require.Equal(t, map[string]map[int64]pulsar.MessageID{
			nsStreamTopicA: {1: a2},
			nsStreamTopicB: {1: b1},
		}, last.crossTopicVector())
		return last
	}

	t.Run("id", func(t *testing.T) {
		h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
		last := deliverAll(t, h)
		require.NoError(t, h.parent.AckCumulative(testContext(t), last))
		assert.Equal(t, []pulsar.MessageID{a2}, h.receiver(nsStreamTopicA).cumulativeAcked())
		assert.Equal(t, []pulsar.MessageID{b1}, h.receiver(nsStreamTopicB).cumulativeAcked())
	})

	t.Run("parsed id", func(t *testing.T) {
		h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
		parsed, err := ParseMessageID(deliverAll(t, h).Bytes())
		require.NoError(t, err)
		require.NoError(t, h.parent.AckCumulative(testContext(t), parsed))
		assert.Equal(t, []positionKey{positionOf(a2)}, positionsOf(h.receiver(nsStreamTopicA).cumulativeAcked()))
		assert.Equal(t, []positionKey{positionOf(b1)}, positionsOf(h.receiver(nsStreamTopicB).cumulativeAcked()))
	})

	t.Run("removed topic", func(t *testing.T) {
		h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
		last := deliverAll(t, h)
		h.remove(t, nsStreamTopicB)
		require.NoError(t, h.parent.AckCumulative(testContext(t), last))
		assert.Equal(t, []pulsar.MessageID{a2}, h.receiver(nsStreamTopicA).cumulativeAcked())
		assert.Empty(t, h.receiver(nsStreamTopicB).cumulativeAcked(), "a topic that left the set is skipped")

		next := h.deliver(t, nsStreamTopicA, pulsar.NewMessageID(11, 3, -1, 0)).ID()
		assert.NotContains(t, next.crossTopicVector(), nsStreamTopicB, "a topic that left the set leaves the vector")
	})

	t.Run("topic removed during the ack", func(t *testing.T) {
		h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
		last := deliverAll(t, h)
		// The first topic acknowledged removes the other one, whose child is closed when its turn
		// comes.
		var once sync.Once
		var removed string
		for topic, other := range map[string]string{nsStreamTopicA: nsStreamTopicB, nsStreamTopicB: nsStreamTopicA} {
			h.receiver(topic).setAckHook(func() error {
				once.Do(func() {
					removed = other
					h.remove(t, other)
				})
				return nil
			})
		}
		require.NoError(t, h.parent.AckCumulative(testContext(t), last))
		require.NotEmpty(t, removed)
		assert.Empty(t, h.receiver(removed).cumulativeAcked(), "the child closed meanwhile is skipped")
		kept := map[string]string{nsStreamTopicA: nsStreamTopicB, nsStreamTopicB: nsStreamTopicA}[removed]
		assert.Len(t, h.receiver(kept).cumulativeAcked(), 1)
	})
}

func TestNamespaceStreamAckCumulativeWithTxnRouting(t *testing.T) {
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	b1 := pulsar.NewMessageID(21, 1, -1, 0)

	t.Run("every topic", func(t *testing.T) {
		h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
		h.deliver(t, nsStreamTopicA, a1)
		last := h.deliver(t, nsStreamTopicB, b1).ID()
		v4txn := &fakeV4Transaction{}
		require.NoError(t, h.parent.AckCumulativeWithTxn(testContext(t), last, &Transaction{v4: v4txn}))
		for topic, pos := range map[string]pulsar.MessageID{nsStreamTopicA: a1, nsStreamTopicB: b1} {
			r := h.receiver(topic)
			got := r.cumulativeTxnAcked()
			require.Len(t, got, 1, topic)
			assert.Equal(t, pos, got[0].id, topic)
			assert.Same(t, v4txn, got[0].txn, "%s is acknowledged in the transaction", topic)
			assert.Empty(t, r.cumulativeAcked(), topic)
		}
	})

	t.Run("topic in the set but not attached", func(t *testing.T) {
		h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
		h.deliver(t, nsStreamTopicA, a1)
		last := h.deliver(t, nsStreamTopicB, b1).ID()
		oldB := h.receiver(nsStreamTopicB)
		h.remove(t, nsStreamTopicB)
		h.hold(nsStreamTopicB)
		h.diff(nil, []string{nsStreamTopicB})
		require.Eventually(t, func() bool { return h.parent.ns.topics.inSet(nsStreamTopicB) }, dagWatchWait,
			time.Millisecond)
		_, attached := h.parent.ns.topics.attached(nsStreamTopicB)
		require.False(t, attached)

		err := h.parent.AckCumulativeWithTxn(testContext(t), last, &Transaction{v4: &fakeV4Transaction{}})
		assert.ErrorIs(t, err, ErrNotConnected)
		for _, r := range []*fakeReceiver{h.receiver(nsStreamTopicA), oldB} {
			assert.Empty(t, r.cumulativeTxnAcked(), "nothing is sent")
			assert.Empty(t, r.cumulativeAcked(), "nothing is sent")
		}

		require.NoError(t, h.parent.AckCumulative(testContext(t), last), "a plain ack skips the topic")
		assert.Equal(t, []pulsar.MessageID{a1}, h.receiver(nsStreamTopicA).cumulativeAcked())
		assert.Empty(t, oldB.cumulativeAcked())
	})

	// The topic's child closes during the acknowledgment, as its topic leaves the set: the topic is
	// skipped, unless it is in the set again, whose new child will redeliver its messages.
	for _, rejoin := range []bool{false, true} {
		name := "removed during the ack"
		if rejoin {
			name = "removed and added again during the ack"
		}
		t.Run(name, func(t *testing.T) {
			h := startNSStream(t, nsStreamTopicA)
			last := h.deliver(t, nsStreamTopicA, a1).ID()
			r := h.receiver(nsStreamTopicA)
			r.setAckHook(func() error {
				h.remove(t, nsStreamTopicA)
				if rejoin {
					h.readdHeld(t, nsStreamTopicA)
				}
				return errors.New("consumer state is closed")
			})
			err := h.parent.AckCumulativeWithTxn(testContext(t), last, &Transaction{v4: &fakeV4Transaction{}})
			if rejoin {
				assert.ErrorIs(t, err, ErrNotConnected)
				assert.NotErrorIs(t, err, ErrAlreadyClosed, "the consumer itself is open")
			} else {
				assert.NoError(t, err)
			}
			assert.Empty(t, r.cumulativeTxnAcked())
		})
	}
}

// TestNamespaceStreamAckCumulativeRacesClose acknowledges once Close has run between
// AckCumulative's check that the consumer is open and the lookup of the topics' children, which
// finds none: the call fails with ErrAlreadyClosed instead of returning nil having sent nothing.
func TestNamespaceStreamAckCumulativeRacesClose(t *testing.T) {
	for _, withTxn := range []bool{false, true} {
		name := "plain"
		if withTxn {
			name = "in a transaction"
		}
		t.Run(name, func(t *testing.T) {
			h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
			h.deliver(t, nsStreamTopicA, pulsar.NewMessageID(11, 1, -1, 0))
			last := h.deliver(t, nsStreamTopicB, pulsar.NewMessageID(21, 1, -1, 0)).ID()
			require.NoError(t, h.parent.Close())

			var txn pulsar.Transaction
			if withTxn {
				txn = &fakeV4Transaction{}
			}
			assert.ErrorIs(t, h.parent.ns.ackCumulative(testContext(t), last, txn), ErrAlreadyClosed)
			for _, topic := range []string{nsStreamTopicA, nsStreamTopicB} {
				assert.Empty(t, h.receiver(topic).cumulativeAcked(), topic)
				assert.Empty(t, h.receiver(topic).cumulativeTxnAcked(), topic)
			}
		})
	}
}

func TestNamespaceStreamAckRejectsForeignID(t *testing.T) {
	h := startNSStream(t, nsStreamTopicA)
	fr := newFakeReceivers()
	single := startFakeStreamConsumer(t, fr, streamAssignment(1, 1), StreamConsumerOptions{})
	foreign := streamDeliver(t, single, fr.receiver(1), pulsar.NewMessageID(11, 1, -1, 0)).ID()
	h.deliver(t, nsStreamTopicA, pulsar.NewMessageID(11, 1, -1, 0))
	ctx := testContext(t)

	assert.ErrorIs(t, h.parent.AckCumulative(ctx, foreign), ErrInvalidConfiguration)
	assert.ErrorIs(t, h.parent.AckCumulativeWithTxn(ctx, foreign, &Transaction{v4: &fakeV4Transaction{}}),
		ErrInvalidConfiguration)
	assert.ErrorIs(t, h.parent.AckCumulative(ctx, MessageID{}), ErrInvalidConfiguration)
	r := h.receiver(nsStreamTopicA)
	assert.Empty(t, r.cumulativeAcked())
	assert.Empty(t, r.cumulativeTxnAcked())
}

// TestNamespaceStreamAckAfterTopicReattached acknowledges an id that names a topic whose child was
// replaced since: the topic left the set and joined it again. The new child acknowledges the
// topic's part of the id as an id restored from its bytes: by position, not by the sequence that
// the old child gave it. Topic a's children share segment 1, where the two differ.
func TestNamespaceStreamAckAfterTopicReattached(t *testing.T) {
	h := newNSStreamHarness()
	h.shared[nsStreamTopicA] = true
	h.start(t, nsStreamTopicA, nsStreamTopicB)
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	a5 := pulsar.NewMessageID(11, 5, -1, 0)
	b1 := pulsar.NewMessageID(21, 1, -1, 0)
	h.deliver(t, nsStreamTopicA, a1) // sequence 1 of a's first child
	last := h.deliver(t, nsStreamTopicB, b1).ID()
	old := h.childrenOf(nsStreamTopicA)[0]
	require.Equal(t, old.uid, last.topicIDs[nsStreamTopicA].consumer)

	h.remove(t, nsStreamTopicA)
	fresh := h.readd(t, nsStreamTopicA)
	require.NotSame(t, old, fresh)
	// The new child delivers a5 first, with sequence 1, then a1 again, unacknowledged before.
	h.deliver(t, nsStreamTopicA, a5)
	h.deliver(t, nsStreamTopicA, a1)

	require.NoError(t, h.parent.AckCumulative(testContext(t), last))
	assert.Equal(t, []pulsar.MessageID{b1}, h.receiver(nsStreamTopicB).cumulativeAcked())
	assert.Equal(t, []pulsar.MessageID{a1}, h.receiver(nsStreamTopicA).acked(),
		"the new child acknowledges the messages at or below the position, whatever their sequence")
}

func TestNamespaceStreamForgetKeepsNewerChild(t *testing.T) {
	n := &streamNamespace[string]{latest: make(map[string]*MessageID)}
	oldChild := &StreamConsumer[string]{uid: 201}
	newChild := &StreamConsumer[string]{uid: 202}
	a1 := pulsar.NewMessageID(11, 1, -1, 0)
	id := newStreamMessageID(1, a1, map[int64]pulsar.MessageID{1: a1})
	id.consumer = newChild.uid
	n.stamp(nsStreamTopicA, &Message[string]{id: id, topic: nsStreamTopicA})

	n.forget(nsStreamTopicA, oldChild)
	assert.Contains(t, n.latest, nsStreamTopicA, "the old child's close keeps the newer child's entry")
	n.forget(nsStreamTopicA, newChild)
	assert.NotContains(t, n.latest, nsStreamTopicA)
	n.forget(nsStreamTopicB, newChild) // a topic without an entry
	assert.Empty(t, n.latest)
}

func TestNamespaceStreamClose(t *testing.T) {
	h := startNSStream(t, nsStreamTopicA, nsStreamTopicB)
	last := h.deliver(t, nsStreamTopicA, pulsar.NewMessageID(11, 1, -1, 0)).ID()

	require.NoError(t, h.parent.Close())
	closes := tcCommands(h.cnx, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE)
	require.Len(t, closes, 1)
	assert.Equal(t, h.id, closes[0].(*pb.CommandWatchScalableTopicsClose).GetWatchId())
	for _, topic := range []string{nsStreamTopicA, nsStreamTopicB} {
		children := h.childrenOf(topic)
		require.Len(t, children, 1, topic)
		assert.True(t, isClosedChild(children[0]), topic)
		assert.Equal(t, 1, streamSessionOf(children[0]).closeCalls(), topic)
		assert.Equal(t, 1, h.receiver(topic).closeCount(), topic)
		assert.Empty(t, h.receiver(topic).cumulativeAcked(), "Close acknowledges nothing")
	}
	_, err := h.parent.Receive(testContext(t))
	assert.ErrorIs(t, err, ErrAlreadyClosed)
	assert.ErrorIs(t, h.parent.AckCumulative(testContext(t), last), ErrAlreadyClosed)
	assert.Zero(t, childCount(h.client))

	require.NoError(t, h.parent.Close())
	assert.Len(t, tcCommands(h.cnx, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE), 1, "Close is idempotent")
	for _, topic := range []string{nsStreamTopicA, nsStreamTopicB} {
		assert.Equal(t, 1, h.receiver(topic).closeCount(), topic)
	}
}

func TestNamespaceStreamStartFailure(t *testing.T) {
	t.Run("watch", func(t *testing.T) {
		h := newNSStreamHarness()
		res := h.startAsync(testContext(t))
		h.answerWatch(t, func(id uint64) *pb.BaseCommand {
			return topicsErrorUpdate(id, pb.ServerError_AuthorizationError)
		})
		r := awaitNSStreamStart(t, res)
		assert.Nil(t, r.s)
		assert.ErrorIs(t, r.err, ErrAuthorization)
		assert.Zero(t, childCount(h.client))
	})

	t.Run("context ends while a topic attaches", func(t *testing.T) {
		h := newNSStreamHarness()
		h.hold(nsStreamTopicB)
		ctx, cancel := context.WithCancel(testContext(t))
		res := h.startAsync(ctx)
		h.answerWatch(t, func(id uint64) *pb.BaseCommand { return topicsSnapshot(id, nsStreamTopicA, nsStreamTopicB) })
		require.Eventually(t, func() bool { return len(h.childrenOf(nsStreamTopicA)) == 1 }, dagWatchWait,
			time.Millisecond)
		cancel()
		r := awaitNSStreamStart(t, res)
		assert.Nil(t, r.s)
		assert.ErrorIs(t, r.err, context.Canceled)
		assert.True(t, isClosedChild(h.childrenOf(nsStreamTopicA)[0]), "the attached child is closed")
		assert.Len(t, tcCommands(h.cnx, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE), 1, "the watch is closed")
		assert.Zero(t, childCount(h.client))
	})
}

// BenchmarkNamespaceStreamStamp stamps the messages of a namespace stream consumer whose queue has
// a message of every topic of the namespace, for namespaces of 1, 100 and 1000 topics of one
// segment each.
func BenchmarkNamespaceStreamStamp(b *testing.B) {
	for _, topics := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("topics=%d", topics), func(b *testing.B) {
			n := &streamNamespace[string]{latest: make(map[string]*MessageID)}
			// The ids as the children built them, and a message of each topic, whose id stamp
			// sets anew each time.
			ids := make([]MessageID, topics)
			msgs := make([]*Message[string], topics)
			for i := range topics {
				v4 := pulsar.NewMessageID(int64(i+1), 1, -1, 0)
				ids[i] = newStreamMessageID(1, v4, map[int64]pulsar.MessageID{1: v4})
				ids[i].incarnations, ids[i].sequence, ids[i].consumer = map[int64]uint64{1: 1}, 1, uint64(i+1)
				msgs[i] = &Message[string]{id: ids[i], topic: fmt.Sprintf("topic://public/ns/t-%d", i)}
				n.stamp(msgs[i].topic, msgs[i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				m := msgs[i%topics]
				m.id = ids[i%topics]
				n.stamp(m.topic, m)
			}
		})
	}
}
