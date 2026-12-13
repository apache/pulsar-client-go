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
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nsSubscription is the subscription of the namespace consumers of the tests below.
const nsSubscription = "sub"

// nsFixture is a namespace of its own for a test, with a client and the topics created in it.
type nsFixture struct {
	c      *Client
	ns     string
	topics []string // the topics that newNSFixture created
}

// newNSFixture creates a namespace of its own and, for each entry of segments, a topic with that
// many segments and no properties.
func newNSFixture(t *testing.T, prefix string, segments ...int) *nsFixture {
	t.Helper()
	f := &nsFixture{c: newTestClient(t), ns: newTestNamespace(t, prefix)}
	for i, n := range segments {
		f.topics = append(f.topics, f.addTopic(t, fmt.Sprintf("t%d", i), n, nil))
	}
	return f
}

// addTopic creates a topic of the namespace, named after prefix, with n segments and the
// properties props, and returns its name.
func (f *nsFixture) addTopic(t *testing.T, prefix string, n int, props map[string]string) string {
	t.Helper()
	topic := newTopicNameIn(t, f.ns, prefix)
	if props == nil {
		props = map[string]string{}
	}
	createScalableTopicWithProperties(t, topic, n, props)
	return topic
}

// publish sends n keyed values, <local name of topic>-<i>, to topic, on a producer of its own that
// it closes before returning, and returns the topic of each value, by value.
func (f *nsFixture) publish(ctx context.Context, t *testing.T, topic string, n int) map[string]string {
	t.Helper()
	p, err := NewProducer(ctx, f.c, StringSchema(), ProducerOptions{Topic: topic})
	require.NoError(t, err)
	vs := values(localTopicName(topic), n)
	sendValues(ctx, t, p, true, vs...)
	require.NoError(t, p.Close())
	sent := make(map[string]string, n)
	for _, v := range vs {
		sent[v] = topic
	}
	return sent
}

// publishAll publishes n values to each topic that newNSFixture created, and returns the topic of
// each value, by value.
func (f *nsFixture) publishAll(ctx context.Context, t *testing.T, n int) map[string]string {
	t.Helper()
	sent := make(map[string]string, n*len(f.topics))
	for _, topic := range f.topics {
		maps.Copy(sent, f.publish(ctx, t, topic, n))
	}
	return sent
}

// subscribeStream subscribes a stream consumer to the namespace, with the property filters
// filters, at the earliest message. It is closed when the test ends.
func (f *nsFixture) subscribeStream(ctx context.Context, t *testing.T,
	filters map[string]string) *StreamConsumer[string] {
	t.Helper()
	return subscribeStringStream(ctx, t, f.c, StreamConsumerOptions{
		Namespace:       &NamespaceSelector{Name: f.ns, PropertyFilters: filters},
		Subscription:    nsSubscription,
		InitialPosition: SubscriptionPositionEarliest,
	})
}

// queueOptions returns the options of a queue consumer of the namespace, with the property filters
// filters, at the earliest message.
func (f *nsFixture) queueOptions(filters map[string]string) QueueConsumerOptions {
	return QueueConsumerOptions{
		Namespace:       &NamespaceSelector{Name: f.ns, PropertyFilters: filters},
		Subscription:    nsSubscription,
		InitialPosition: SubscriptionPositionEarliest,
	}
}

// messageTopics returns the topic of each message, by value. It fails the test if a value repeats.
func messageTopics(t *testing.T, msgs []*Message[string]) map[string]string {
	t.Helper()
	got := make(map[string]string, len(msgs))
	for _, m := range msgs {
		v, err := m.Value()
		require.NoError(t, err)
		require.NotContains(t, got, v, "%q was received twice", v)
		got[v] = m.Topic()
	}
	return got
}

// queueTopics is messageTopics for the messages that receiveValues returned.
func queueTopics(t *testing.T, got map[string]*Message[string]) map[string]string {
	t.Helper()
	return messageTopics(t, slices.Collect(maps.Values(got)))
}

// awaitNoBacklog waits until the backlog of nsSubscription on each topic is 0.
func awaitNoBacklog(t *testing.T, topics ...string) {
	t.Helper()
	for _, topic := range topics {
		require.Eventually(t, func() bool { return subscriptionBacklog(t, topic, nsSubscription) == 0 },
			30*time.Second, 200*time.Millisecond, "the backlog of %s on %s reaches 0", nsSubscription, topic)
	}
}

// requireNoQueueMessage requires that q receives no message within d.
func requireNoQueueMessage(ctx context.Context, t *testing.T, q *QueueConsumer[string], d time.Duration, msg string) {
	t.Helper()
	quiet, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	m, err := q.Receive(quiet)
	if m != nil {
		v, _ := m.Value()
		require.Fail(t, msg, "%q was received from %s", v, m.Topic())
	}
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestNamespaceStreamReceivesFromEveryTopic(t *testing.T) {
	f := newNSFixture(t, "ns-stream-every", 1, 2, 1)
	ctx := testContext(t)
	s := f.subscribeStream(ctx, t, nil)
	assert.Equal(t, "namespace://"+f.ns, s.Topic())

	want := f.publishAll(ctx, t, 5)
	got := messageTopics(t, receiveStream(ctx, t, s, len(want), false))
	assert.Equal(t, want, got, "every message arrives, with its own topic")
	topics := make(map[string]bool)
	for _, topic := range got {
		topics[topic] = true
	}
	assert.ElementsMatch(t, f.topics, slices.Collect(maps.Keys(topics)), "the messages come from the three topics")
	requireNothingReceived(ctx, t, s, quietPeriod, "every message arrives once")
}

func TestNamespaceStreamAttachesTopicCreatedLater(t *testing.T) {
	f := newNSFixture(t, "ns-stream-later")
	ctx := testContext(t)
	s := f.subscribeStream(ctx, t, nil) // the namespace has no topic yet

	topic := f.addTopic(t, "later", 1, nil)
	want := f.publish(ctx, t, topic, 3)
	assert.Equal(t, want, messageTopics(t, receiveStream(ctx, t, s, len(want), false)),
		"the topic created after the subscribe delivers every message")
}

func TestNamespaceStreamAckCumulativeCoversEveryTopic(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   func(t *testing.T, id MessageID) MessageID // the id to acknowledge, from the received one
	}{
		{"received id", func(_ *testing.T, id MessageID) MessageID { return id }},
		{"parsed id", func(t *testing.T, id MessageID) MessageID {
			parsed, err := ParseMessageID(id.Bytes())
			require.NoError(t, err)
			return parsed
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newNSFixture(t, "ns-stream-ack", 1, 2)
			ctx := testContext(t)
			s := f.subscribeStream(ctx, t, nil)
			want := f.publishAll(ctx, t, 5)
			msgs := receiveStream(ctx, t, s, len(want), false)
			require.Equal(t, want, messageTopics(t, msgs))

			id := tc.id(t, msgs[len(msgs)-1].ID())
			require.ElementsMatch(t, f.topics, slices.Collect(maps.Keys(id.crossTopicVector())),
				"the id of the last message covers both topics")
			require.NoError(t, s.AckCumulative(ctx, id))
			awaitNoBacklog(t, f.topics...)
		})
	}
}

func TestNamespaceStreamCloseKeepsBacklog(t *testing.T) {
	f := newNSFixture(t, "ns-stream-close", 1, 2)
	ctx := testContext(t)
	s := f.subscribeStream(ctx, t, nil)
	counts := map[string]int64{f.topics[0]: 3, f.topics[1]: 5}
	want := make(map[string]string)
	for topic, n := range counts {
		maps.Copy(want, f.publish(ctx, t, topic, int(n)))
	}
	require.Equal(t, want, messageTopics(t, receiveStream(ctx, t, s, len(want), false)))
	require.NoError(t, s.Close())

	backlogChanged := func() bool {
		for topic, n := range counts {
			if subscriptionBacklog(t, topic, nsSubscription) != n {
				return true
			}
		}
		return false
	}
	assert.Never(t, backlogChanged, quietPeriod, 200*time.Millisecond,
		"the backlog of each topic stays at its message count")
	for topic, n := range counts {
		assert.Equal(t, n, subscriptionBacklog(t, topic, nsSubscription), "the backlog of %s", topic)
	}
}

func TestNamespaceStreamFiltersByProperty(t *testing.T) {
	f := newNSFixture(t, "ns-stream-filter")
	teamA := f.addTopic(t, "team-a", 1, map[string]string{"team": "a"})
	teamB := f.addTopic(t, "team-b", 1, map[string]string{"team": "b"})
	plain := f.addTopic(t, "plain", 1, nil)
	ctx := testContext(t)
	s := f.subscribeStream(ctx, t, map[string]string{"team": "a"})

	want := f.publish(ctx, t, teamA, 3)
	f.publish(ctx, t, teamB, 3)
	f.publish(ctx, t, plain, 3)
	assert.Equal(t, want, messageTopics(t, receiveStream(ctx, t, s, len(want), false)),
		"the messages of the matching topic arrive")
	requireNothingReceived(ctx, t, s, quietPeriod, "the topics that do not match deliver nothing")

	ctx = testContext(t)
	later := f.addTopic(t, "team-a-later", 1, map[string]string{"team": "a"})
	want = f.publish(ctx, t, later, 3)
	assert.Equal(t, want, messageTopics(t, receiveStream(ctx, t, s, len(want), false)),
		"a matching topic created afterwards is attached and delivers")
	requireNothingReceived(ctx, t, s, quietPeriod, "nothing else arrives")
}

// TestNamespaceStreamDetachesDeletedTopic deletes a topic while its consumer is attached: the topic
// leaves the set, nothing creates it again, and the other topic keeps delivering.
func TestNamespaceStreamDetachesDeletedTopic(t *testing.T) {
	f := newNSFixture(t, "ns-stream-delete", 1, 1)
	gone, kept := f.topics[0], f.topics[1]
	ctx := testContext(t)
	s := f.subscribeStream(ctx, t, nil)
	// publish closes its producer, which could create the topic again on a reconnect.
	want := f.publishAll(ctx, t, 3)
	require.Equal(t, want, messageTopics(t, receiveStream(ctx, t, s, len(want), false)),
		"messages flow on both topics")

	deleteScalableTopic(t, gone)
	deleted := time.Now()
	require.False(t, scalableTopicExists(t, gone))
	require.Eventually(t, func() bool { return !s.ns.topics.inSet(gone) }, 30*time.Second, 100*time.Millisecond,
		"the deleted topic leaves the set")

	ctx = testContext(t)
	want = f.publish(ctx, t, kept, 3)
	assert.Equal(t, want, messageTopics(t, receiveStream(ctx, t, s, len(want), false)),
		"the other topic keeps delivering")

	time.Sleep(time.Until(deleted.Add(5 * time.Second)))
	assert.False(t, scalableTopicExists(t, gone), "the deleted topic is not created again")
}

func TestNamespaceStreamAckCumulativeWithTxn(t *testing.T) {
	f := newNSFixture(t, "ns-stream-txn", 1, 2)
	ctx := testContext(t)
	s := f.subscribeStream(ctx, t, nil)
	want := f.publishAll(ctx, t, 5)
	msgs := receiveStream(ctx, t, s, len(want), false)
	require.Equal(t, want, messageTopics(t, msgs))

	last := msgs[len(msgs)-1].ID()
	require.ElementsMatch(t, f.topics, slices.Collect(maps.Keys(last.crossTopicVector())),
		"the id of the last message covers both topics")
	txn, err := f.c.NewTransaction(ctx, time.Minute)
	require.NoError(t, err)
	require.NoError(t, s.AckCumulativeWithTxn(ctx, last, txn))
	require.NoError(t, txn.Commit(ctx))
	awaitNoBacklog(t, f.topics...)
}

func TestNamespaceQueueReceivesAndAcks(t *testing.T) {
	f := newNSFixture(t, "ns-queue-ack", 1, 2)
	ctx := testContext(t)
	o := f.queueOptions(nil)
	o.NackRedeliveryDelay = time.Second
	q := subscribeStringQueue(ctx, t, f.c, o)
	assert.Equal(t, "namespace://"+f.ns, q.Topic())

	want := f.publishAll(ctx, t, 5)
	got := receiveValues(ctx, t, q, len(want))
	require.Equal(t, want, queueTopics(t, got), "every message arrives, with its own topic")

	value := slices.Sorted(maps.Keys(got))[0]
	nacked := got[value]
	q.Nack(nacked.ID())
	again, err := q.Receive(ctx)
	require.NoError(t, err)
	v, err := again.Value()
	require.NoError(t, err)
	require.Equal(t, value, v, "the nacked message arrives again")
	assert.Equal(t, nacked.Topic(), again.Topic())
	assert.Equal(t, uint32(1), again.RedeliveryCount())
	got[value] = again

	for _, m := range got {
		require.NoError(t, q.Ack(ctx, m.ID()))
	}
	awaitNoBacklog(t, f.topics...)
}

func TestNamespaceQueueAttachesTopicCreatedLater(t *testing.T) {
	f := newNSFixture(t, "ns-queue-later")
	ctx := testContext(t)
	q := subscribeStringQueue(ctx, t, f.c, f.queueOptions(map[string]string{"team": "a"}))

	// The topic that does not match is created first, so the consumer has had its creation by the
	// time the matching topic delivers.
	teamB := f.addTopic(t, "team-b", 1, map[string]string{"team": "b"})
	teamA := f.addTopic(t, "team-a", 2, map[string]string{"team": "a"})
	f.publish(ctx, t, teamB, 3)
	want := f.publish(ctx, t, teamA, 3)
	got := receiveValues(ctx, t, q, len(want))
	assert.Equal(t, want, queueTopics(t, got), "the matching topic created afterwards delivers")
	assert.False(t, q.ns.topics.inSet(teamB), "the topic that does not match is not attached")
	requireNoQueueMessage(ctx, t, q, quietPeriod, "the topic that does not match delivers nothing")
}

func TestNamespaceQueueAckWithTxn(t *testing.T) {
	f := newNSFixture(t, "ns-queue-txn", 1, 2)
	ctx := testContext(t)
	q := subscribeStringQueue(ctx, t, f.c, f.queueOptions(nil))
	want := f.publishAll(ctx, t, 5)
	got := receiveValues(ctx, t, q, len(want))
	require.Equal(t, want, queueTopics(t, got))

	txn, err := f.c.NewTransaction(ctx, time.Minute)
	require.NoError(t, err)
	for _, m := range got {
		require.NoError(t, q.AckWithTxn(ctx, m.ID(), txn))
	}
	require.NoError(t, txn.Commit(ctx))
	awaitNoBacklog(t, f.topics...)
}
