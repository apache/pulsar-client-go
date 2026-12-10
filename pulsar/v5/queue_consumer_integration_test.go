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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

// subscribeStringQueue subscribes a queue consumer of string values that is closed when the test
// ends.
func subscribeStringQueue(ctx context.Context, t *testing.T, c *Client, o QueueConsumerOptions) *QueueConsumer[string] {
	t.Helper()
	q, err := SubscribeQueue(ctx, c, StringSchema(), o)
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.Close() })
	return q
}

// sendValues publishes a message with each value, and the key key-<i> for the i-th value when
// keyed is set. It returns the segment of each published message, by value.
func sendValues(ctx context.Context, t *testing.T, p *Producer[string], keyed bool, values ...string) map[string]int64 {
	t.Helper()
	segs := make(map[string]int64, len(values))
	for i, v := range values {
		m := &ProducerMessage[string]{Value: v}
		if keyed {
			m.Key = fmt.Sprintf("key-%d", i)
		}
		id, err := p.Send(ctx, m)
		require.NoError(t, err)
		segs[v] = id.segment()
	}
	return segs
}

// values returns n values made of prefix and a counter.
func values(prefix string, n int) []string {
	vs := make([]string, n)
	for i := range vs {
		vs[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return vs
}

// receiveValues receives n messages from q, which must all have different values, and returns
// them by value. It fails the test if they do not arrive before ctx ends.
func receiveValues(ctx context.Context, t *testing.T, q *QueueConsumer[string], n int) map[string]*Message[string] {
	t.Helper()
	got := make(map[string]*Message[string], n)
	for len(got) < n {
		m, err := q.Receive(ctx)
		require.NoError(t, err, "received %d of %d messages", len(got), n)
		v, err := m.Value()
		require.NoError(t, err)
		require.NotContains(t, got, v, "%q was received twice", v)
		got[v] = m
	}
	return got
}

func TestSubscribeQueueAutoCreatedTopic(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-auto")

	// The topic does not exist: subscribing creates it, and the subscription exists on its
	// segment once SubscribeQueue returns, so it gets every message published afterwards.
	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{Topic: topic, Subscription: "auto"})
	assert.Equal(t, topic, q.Topic())
	want := sendValues(ctx, t, newStringProducer(ctx, t, c, topic), false, values("msg", 10)...)
	got := receiveValues(ctx, t, q, len(want))
	for v, seg := range want {
		m := got[v]
		assert.Equal(t, seg, m.ID().segment(), "the segment of %q", v)
		require.NoError(t, q.Ack(ctx, m.ID()))
	}
}

func TestQueueConsumerReceivesFromAllSegments(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-all")
	createScalableTopic(t, topic, 2)
	p := newStringProducer(ctx, t, c, topic)
	want := sendValues(ctx, t, p, true, values("msg", 20)...)
	segs := make(map[int64]bool)
	for _, s := range want {
		segs[s] = true
	}
	require.Len(t, segs, 2, "the keys cover both segments")

	opts := QueueConsumerOptions{Topic: topic, Subscription: "all", InitialPosition: SubscriptionPositionEarliest}
	q := subscribeStringQueue(ctx, t, c, opts)
	assert.Equal(t, topic, q.Topic())
	assert.Equal(t, "all", q.Subscription())
	got := receiveValues(ctx, t, q, len(want))
	for v, seg := range want {
		m := got[v]
		assert.Equal(t, seg, m.ID().segment(), "the segment of %q", v)
		assert.Equal(t, topic, m.Topic())
		assert.Equal(t, uint32(0), m.RedeliveryCount())
		require.NoError(t, q.Ack(ctx, m.ID()))
	}
	// Closing sends the grouped acks.
	require.NoError(t, q.Close())

	again := subscribeStringQueue(ctx, t, c, opts)
	quiet, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	m, err := again.Receive(quiet)
	assert.Nil(t, m, "every message was acked")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestQueueConsumerNackRedelivers(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-nack")
	createScalableTopic(t, topic, 2)
	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic:               topic,
		Subscription:        "nack",
		InitialPosition:     SubscriptionPositionEarliest,
		NackRedeliveryDelay: 100 * time.Millisecond,
	})
	sendValues(ctx, t, newStringProducer(ctx, t, c, topic), false, "nacked")

	m, err := q.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint32(0), m.RedeliveryCount())
	q.Nack(m.ID())

	again, err := q.Receive(ctx)
	require.NoError(t, err)
	v, err := again.Value()
	require.NoError(t, err)
	assert.Equal(t, "nacked", v)
	assert.Equal(t, uint32(1), again.RedeliveryCount())
	assert.Zero(t, again.ID().Compare(m.ID()), "the same message comes back")
	require.NoError(t, q.Ack(ctx, again.ID()))
}

// javaEncodedMessageID encodes the id of m as Java V5 does for a message of a segment topic (design
// §5.6): the v4 id has no partition, which reads as partition -1.
func javaEncodedMessageID(t *testing.T, m *Message[string]) MessageID {
	t.Helper()
	inner, err := proto.Marshal(&pb.MessageIdData{
		LedgerId: proto.Uint64(uint64(m.ID().v4ID().LedgerID())),
		EntryId:  proto.Uint64(uint64(m.ID().v4ID().EntryID())),
	})
	require.NoError(t, err)
	id, err := ParseMessageID(cat(be64(m.ID().segment()), be32(int32(len(inner))), inner, be32(0), be32(-1), be32(-1)))
	require.NoError(t, err)
	require.Equal(t, int32(-1), id.v4ID().PartitionIdx())
	return id
}

// TestQueueConsumerAcksJavaEncodedMessageID nacks and acks a message by its id as a Java client
// encodes it, whose partition index the consumer of the segment does not use.
func TestQueueConsumerAcksJavaEncodedMessageID(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-java-id")
	createScalableTopic(t, topic, 1)
	opts := QueueConsumerOptions{
		Topic:               topic,
		Subscription:        "java-id",
		InitialPosition:     SubscriptionPositionEarliest,
		NackRedeliveryDelay: 100 * time.Millisecond,
	}
	q := subscribeStringQueue(ctx, t, c, opts)
	sendValues(ctx, t, newStringProducer(ctx, t, c, topic), false, "java-id")

	m, err := q.Receive(ctx)
	require.NoError(t, err)
	q.Nack(javaEncodedMessageID(t, m))
	again, err := q.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), again.RedeliveryCount(), "the nack redelivered the message")
	require.NoError(t, q.Ack(ctx, javaEncodedMessageID(t, again)))
	// Closing sends the grouped acks.
	require.NoError(t, q.Close())

	backlog := subscriptionBacklog(t, topic, opts.Subscription)
	for deadline := time.Now().Add(10 * time.Second); backlog > 0 && time.Now().Before(deadline); {
		time.Sleep(100 * time.Millisecond)
		backlog = subscriptionBacklog(t, topic, opts.Subscription)
	}
	assert.Zero(t, backlog, "the ack removed the message")
}

// TestQueueConsumerAcksOneMessageOfBatch acks one message of a batch, by the id it was received
// with or by that id restored from its bytes: only that message is acknowledged, so only its
// siblings, which were received but not acknowledged, are redelivered when the subscription is
// consumed again.
func TestQueueConsumerAcksOneMessageOfBatch(t *testing.T) {
	received := func(_ *testing.T, m *Message[string]) MessageID { return m.ID() }
	restored := func(t *testing.T, m *Message[string]) MessageID {
		id, err := ParseMessageID(m.ID().Bytes())
		require.NoError(t, err)
		return id
	}
	for _, tc := range []struct {
		name  string
		batch []string
		acked string
		ackID func(*testing.T, *Message[string]) MessageID
	}{
		{"received id, first of two", []string{"b0", "b1"}, "b0", received},
		{"restored id, first of two", []string{"b0", "b1"}, "b0", restored},
		{"received id, middle of three", []string{"b0", "b1", "b2"}, "b1", received},
		{"restored id, middle of three", []string{"b0", "b1", "b2"}, "b1", restored},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testContext(t)
			c := newTestClient(t)
			topic := newTopicName(t, "queue-batch-index")
			createScalableTopic(t, topic, 1)
			opts := QueueConsumerOptions{Topic: topic, Subscription: "batch-index",
				InitialPosition: SubscriptionPositionEarliest}
			q := subscribeStringQueue(ctx, t, c, opts)

			// The messages wait in the batch until Flush sends it, once they are all in it.
			p, err := NewProducer(ctx, c, StringSchema(),
				ProducerOptions{Topic: topic, BatchingMaxPublishDelay: time.Minute})
			require.NoError(t, err)
			t.Cleanup(func() { _ = p.Close() })
			for _, v := range tc.batch {
				p.SendAsync(ctx, &ProducerMessage[string]{Key: "k", Value: v},
					func(_ MessageID, _ *ProducerMessage[string], err error) { assert.NoError(t, err) })
			}
			awaitHandedOff(t, p)
			require.NoError(t, p.Flush(ctx))

			got := receiveValues(ctx, t, q, len(tc.batch))
			first := got[tc.batch[0]].ID().v4ID()
			for _, v := range tc.batch {
				id := got[v].ID().v4ID()
				require.Equal(t, first.LedgerID(), id.LedgerID(), "%s is in the batch", v)
				require.Equal(t, first.EntryID(), id.EntryID(), "%s is in the batch", v)
				require.Equal(t, int32(len(tc.batch)), id.BatchSize(), "%s is in the batch", v)
			}
			require.NoError(t, q.Ack(ctx, tc.ackID(t, got[tc.acked])))
			// Closing sends the grouped acks, and leaves the siblings unacknowledged.
			require.NoError(t, q.Close())

			again := subscribeStringQueue(ctx, t, c, opts)
			redelivered := receiveValues(ctx, t, again, len(tc.batch)-1)
			assert.NotContains(t, redelivered, tc.acked, "the message that was acknowledged came back")
			quiet, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			m, err := again.Receive(quiet)
			if m != nil {
				v, _ := m.Value()
				assert.Fail(t, "only the siblings that were not acknowledged are redelivered", "%q came too", v)
			}
			assert.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}

// TestQueueConsumerChargesClientMemory checks that the messages that a queue consumer buffers
// ahead of the application count against the client's memory limit until the application
// receives them.
func TestQueueConsumerChargesClientMemory(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-memory")
	createScalableTopic(t, topic, 2)
	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{Topic: topic, Subscription: "memory"})
	lim := c.internals.MemLimit
	require.Zero(t, lim.CurrentUsage())

	// Another client publishes, so that the consumer's messages are all that use this client's
	// memory.
	const k = 20
	vs := values(strings.Repeat("v", 100), k)
	var want int64
	for _, v := range vs {
		want += int64(len(v))
	}
	p := newStringProducer(ctx, t, newTestClient(t), topic)
	sendValues(ctx, t, p, true, vs...)
	usage := lim.CurrentUsage()
	for deadline := time.Now().Add(10 * time.Second); usage != want && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		usage = lim.CurrentUsage()
	}
	require.Equal(t, want, usage, "the %d messages buffered ahead of Receive are charged", k)

	receiveValues(ctx, t, q, k)
	for deadline := time.Now().Add(10 * time.Second); usage != 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		usage = lim.CurrentUsage()
	}
	assert.Zero(t, usage, "the messages received released their memory")
}

// TestQueueConsumerCloseReleasesClientMemory checks that closing a queue consumer releases the
// memory of the messages it buffered, also of those that the consumers of its segments prefetched
// behind its full queue.
func TestQueueConsumerCloseReleasesClientMemory(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-memory-close")
	createScalableTopic(t, topic, 1)
	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic: topic, Subscription: "memory-close", ReceiverQueueSize: 4,
	})
	lim := c.internals.MemLimit

	p := newStringProducer(ctx, t, newTestClient(t), topic)
	sendValues(ctx, t, p, false, values(strings.Repeat("v", 100), 100)...)
	// The queue holds 4 messages; the consumer of the segment prefetches more behind it.
	var usage, prev int64
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); prev = usage {
		time.Sleep(200 * time.Millisecond)
		if usage = lim.CurrentUsage(); usage > 4*100 && usage == prev {
			break
		}
	}
	require.Greater(t, usage, int64(4*100), "the consumer of the segment prefetched messages")

	require.NoError(t, q.Close())
	usage = lim.CurrentUsage()
	for deadline := time.Now().Add(10 * time.Second); usage != 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		usage = lim.CurrentUsage()
	}
	assert.Zero(t, usage, "closing released the memory of the buffered messages")
}

func TestQueueConsumerSharesAcrossConsumers(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-share")
	createScalableTopic(t, topic, 2)
	opts := QueueConsumerOptions{Topic: topic, Subscription: "share", InitialPosition: SubscriptionPositionEarliest}
	consumers := []*QueueConsumer[string]{subscribeStringQueue(ctx, t, c, opts), subscribeStringQueue(ctx, t, c, opts)}

	const total = 100
	var (
		mu       sync.Mutex
		received = make(map[string]int) // value -> how many times it was received
		perQueue = make([]int, len(consumers))
		all      = make(chan struct{})
		allOnce  sync.Once
		wg       sync.WaitGroup
	)
	recvCtx, stop := context.WithCancel(ctx)
	for i, q := range consumers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				m, err := q.Receive(recvCtx)
				if err != nil {
					return
				}
				_ = q.Ack(recvCtx, m.ID())
				v, _ := m.Value()
				mu.Lock()
				received[v]++
				perQueue[i]++
				n := len(received)
				mu.Unlock()
				if n == total {
					allOnce.Do(func() { close(all) })
				}
			}
		}()
	}
	// Both consumers are subscribed before the messages are published, so the broker dispatches
	// to both of them.
	sendValues(ctx, t, newStringProducer(ctx, t, c, topic), false, values("msg", total)...)
	select {
	case <-all:
	case <-ctx.Done():
	}
	stop()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, received, total, "every message was received")
	for v, n := range received {
		assert.Equal(t, 1, n, "%q was received once", v)
	}
	for i, n := range perQueue {
		assert.Positive(t, n, "consumer %d received some of the messages", i)
	}
}

func TestQueueConsumerFollowsSplit(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-split")
	createScalableTopic(t, topic, 1)
	before := scalableMetadata(t, topic).active()
	require.Len(t, before, 1)
	parent := before[0].SegmentID

	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic: topic, Subscription: "split", InitialPosition: SubscriptionPositionEarliest,
	})
	type delivery struct {
		segment int64
		err     error
	}
	deliveries := make(chan delivery, 256)
	recvCtx, stop := context.WithCancel(ctx)
	defer stop()
	got := make(map[string]int64) // value -> segment, written by the receiving goroutine until it ends
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			m, err := q.Receive(recvCtx)
			if err != nil {
				return
			}
			v, err := m.Value()
			if err == nil {
				err = q.Ack(recvCtx, m.ID())
			}
			got[v] = m.ID().segment()
			deliveries <- delivery{segment: m.ID().segment(), err: err}
		}
	}()

	p := newStringProducer(ctx, t, c, topic)
	want := sendValues(ctx, t, p, true, values("before", 100)...)
	splitSegment(t, topic, parent)
	for v, seg := range sendValues(ctx, t, p, true, values("after", 100)...) {
		want[v] = seg
	}
	for range want {
		select {
		case d := <-deliveries:
			require.NoError(t, d.err)
		case <-ctx.Done():
			require.FailNow(t, "not every message was received")
		}
	}
	stop()
	<-done

	assert.Len(t, got, len(want))
	children := make(map[int64]bool)
	for v, seg := range want {
		assert.Equal(t, seg, got[v], "the segment of %q", v)
		if seg != parent {
			children[seg] = true
		}
	}
	assert.Len(t, children, 2, "the messages published after the split come from both children")
}

// TestQueueConsumerDrainsSealedBacklog covers a subscription created after a split: the consumer
// subscribes to the sealed parent as well as to the children, and drains the backlog of each.
func TestQueueConsumerDrainsSealedBacklog(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-sealed")
	createScalableTopic(t, topic, 1)
	before := scalableMetadata(t, topic).active()
	require.Len(t, before, 1)
	parent := before[0].SegmentID

	// No consumer is subscribed yet: the messages wait in the parent and in the children. The
	// broker's segment GC, which first runs a minute after the topic is created, prunes a sealed
	// segment that no subscription holds back, so the consumer subscribes well before it runs.
	p := newStringProducer(ctx, t, c, topic)
	want := sendValues(ctx, t, p, true, values("before", 100)...)
	splitSegment(t, topic, parent)
	for v, seg := range sendValues(ctx, t, p, true, values("after", 100)...) {
		want[v] = seg
	}
	md := scalableMetadata(t, topic)
	require.Equal(t, "SEALED", md.Segments[parent].State)
	children := make(map[int64]bool)
	for _, s := range md.active() {
		children[s.SegmentID] = true
	}
	require.Len(t, children, 2)
	for v, seg := range want {
		if strings.HasPrefix(v, "before-") {
			require.Equal(t, parent, seg, "%q was published to the parent", v)
		} else {
			require.True(t, children[seg], "%q was published to segment %d, not to a child", v, seg)
		}
	}

	opts := QueueConsumerOptions{Topic: topic, Subscription: "sealed", InitialPosition: SubscriptionPositionEarliest}
	q := subscribeStringQueue(ctx, t, c, opts)
	got := receiveValues(ctx, t, q, len(want))
	for v, seg := range want {
		m := got[v]
		assert.Equal(t, seg, m.ID().segment(), "the segment of %q", v)
		require.NoError(t, q.Ack(ctx, m.ID()))
	}
	// Nothing else arrives: no message was delivered twice.
	quiet, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	m, err := q.Receive(quiet)
	assert.Nil(t, m, "no message is delivered twice")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	// Closing sends the grouped acks, the parent's included.
	require.NoError(t, q.Close())

	again := subscribeStringQueue(ctx, t, c, opts)
	quiet, cancel = context.WithTimeout(ctx, time.Second)
	defer cancel()
	m, err = again.Receive(quiet)
	assert.Nil(t, m, "every message was acked")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestQueueConsumerDeadLetterTypedReader covers a dead-letter topic that a typed reader registered
// a schema on before the first dead letter: the forward must not send schema info.
func TestQueueConsumerDeadLetterTypedReader(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-dlq-typed")
	dlqTopic := topic + "-DLQ"
	createScalableTopic(t, topic, 1)
	createScalableTopic(t, dlqTopic, 1)
	dlq := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic:           dlqTopic,
		Subscription:    "typed-reader",
		InitialPosition: SubscriptionPositionEarliest,
	})
	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic:               topic,
		Subscription:        "dlq-sub",
		InitialPosition:     SubscriptionPositionEarliest,
		NackRedeliveryDelay: 100 * time.Millisecond,
		DeadLetter:          &DeadLetterPolicy{MaxRedeliveries: 1},
	})
	_, err := newStringProducer(ctx, t, c, topic).Send(ctx, &ProducerMessage[string]{Value: "poison"})
	require.NoError(t, err)

	for range 2 {
		m, err := q.Receive(ctx)
		require.NoError(t, err)
		q.Nack(m.ID())
	}

	dead, err := dlq.Receive(ctx)
	require.NoError(t, err)
	v, err := dead.Value()
	require.NoError(t, err)
	assert.Equal(t, "poison", v)
	assert.Equal(t, topic, dead.Properties()["REAL_TOPIC"])
}

func TestQueueConsumerDeadLetter(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "queue-dlq")
	dlqTopic := topic + "-DLQ"
	createScalableTopic(t, topic, 2)
	createScalableTopic(t, dlqTopic, 1)
	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic:               topic,
		Subscription:        "dlq-sub",
		InitialPosition:     SubscriptionPositionEarliest,
		NackRedeliveryDelay: 100 * time.Millisecond,
		DeadLetter:          &DeadLetterPolicy{MaxRedeliveries: 1},
	})
	// The dead letters are published as bytes, so the DLQ is read as bytes.
	dlq, err := SubscribeQueue(ctx, c, BytesSchema(), QueueConsumerOptions{
		Topic:           dlqTopic,
		Subscription:    "dlq-reader",
		InitialPosition: SubscriptionPositionEarliest,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dlq.Close() })
	_, err = newStringProducer(ctx, t, c, topic).Send(ctx, &ProducerMessage[string]{Value: "poison", Key: "poison"})
	require.NoError(t, err)

	for want := range uint32(2) {
		m, err := q.Receive(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, m.RedeliveryCount())
		q.Nack(m.ID())
	}

	dead, err := dlq.Receive(ctx)
	require.NoError(t, err)
	v, err := dead.Value()
	require.NoError(t, err)
	assert.Equal(t, []byte("poison"), v)
	assert.Equal(t, "poison", dead.Key())
	props := dead.Properties()
	assert.Equal(t, topic, props["REAL_TOPIC"])
	assert.Equal(t, "dlq-sub", props["REAL_SUBSCRIPTION"])
	assert.True(t, strings.HasPrefix(props["ORIGIN_MESSAGE_ID"], "MessageIdV5{"), props["ORIGIN_MESSAGE_ID"])
	require.NoError(t, dlq.Ack(ctx, dead.ID()))

	// The source message was acknowledged, so it is not redelivered.
	quiet, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	m, err := q.Receive(quiet)
	assert.Nil(t, m)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}
