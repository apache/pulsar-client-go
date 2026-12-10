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
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// testContext returns a context that ends after 30 seconds, or when the test ends.
func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// newStringProducer creates a producer of string values that is closed when the test ends.
func newStringProducer(ctx context.Context, t *testing.T, c *Client, topic string) *Producer[string] {
	t.Helper()
	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{Topic: topic})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func TestProducerSendAutoCreatedTopic(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-auto")

	p := newStringProducer(ctx, t, c, topic)
	assert.Equal(t, topic, p.Topic())
	assert.Equal(t, int64(-1), p.LastSequenceID())

	ids := make([]MessageID, 0, 10)
	for i := range 10 {
		id, err := p.Send(ctx, &ProducerMessage[string]{Value: fmt.Sprintf("msg-%d", i)})
		require.NoError(t, err)
		ids = append(ids, id)
	}
	assert.Equal(t, int64(9), p.LastSequenceID())

	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 1)
	for _, id := range ids {
		assert.Equal(t, active[0].SegmentID, id.segment())
	}
	for i, m := range readSegment(t, c, active[0].topicName(t, topic), 10) {
		assert.Equal(t, fmt.Sprintf("msg-%d", i), string(m.Payload()))
	}
}

func TestProducerSendConcurrently(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-concurrent")
	createScalableTopic(t, topic, 2)
	p := newStringProducer(ctx, t, c, topic)

	// The senders start together, so their first sends race to create each segment's producer.
	const senders, perSender = 8, 25
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	perSegment := make(map[int64]int)
	for g := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range perSender {
				id, err := p.Send(ctx, &ProducerMessage[string]{Value: fmt.Sprintf("%d-%d", g, i)})
				if !assert.NoError(t, err) {
					return
				}
				mu.Lock()
				perSegment[id.segment()]++
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()

	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 2)
	for _, s := range active {
		assert.Len(t, segmentProducerNames(t, topic, s.SegmentID), 1, "segment %d has one producer", s.SegmentID)
		assert.Equal(t, senders*perSender/2, perSegment[s.SegmentID], "segment %d", s.SegmentID)
		readSegment(t, c, s.topicName(t, topic), perSegment[s.SegmentID])
	}
}

func TestProducerKeyedRoutingAcrossSegments(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-keyed")
	createScalableTopic(t, topic, 2)
	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 2)

	p := newStringProducer(ctx, t, c, topic)
	want := make(map[int64][]string) // segment id -> keys, in send order
	for _, v := range loadRoutingVectors(t) {
		var segID int64 = -1
		for _, s := range active {
			if s.contains(v.SegmentHash) {
				segID = s.SegmentID
			}
		}
		id, err := p.Send(ctx, &ProducerMessage[string]{Key: v.Key, Value: v.Key})
		require.NoError(t, err)
		assert.Equal(t, segID, id.segment(), "key %q", v.Key)
		want[segID] = append(want[segID], v.Key)
	}
	require.Len(t, want, 2, "the vectors cover both segments")

	for _, s := range active {
		msgs := readSegment(t, c, s.topicName(t, topic), len(want[s.SegmentID]))
		got := make([]string, 0, len(msgs))
		for _, m := range msgs {
			got = append(got, m.Key())
		}
		assert.Equal(t, want[s.SegmentID], got, "segment %d", s.SegmentID)
	}
}

func TestProducerKeylessSpreadsAcrossSegments(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-keyless")
	createScalableTopic(t, topic, 2)

	p := newStringProducer(ctx, t, c, topic)
	var mu sync.Mutex
	perSegment := make(map[int64]int)
	var errs []error
	for i := range 10 {
		p.SendAsync(ctx, &ProducerMessage[string]{Value: fmt.Sprintf("msg-%d", i)},
			func(id MessageID, _ *ProducerMessage[string], err error) {
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					errs = append(errs, err)
					return
				}
				perSegment[id.segment()]++
			})
	}
	// Flush returns once every send issued before it has completed.
	require.NoError(t, p.Flush(ctx))
	mu.Lock()
	assert.Empty(t, errs)
	completed := maps.Clone(perSegment)
	mu.Unlock()

	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 2)
	for _, s := range active {
		assert.Equal(t, 5, completed[s.SegmentID], "segment %d", s.SegmentID)
		assert.Len(t, readSegment(t, c, s.topicName(t, topic), 5), 5)
	}
}

func TestProducerCloseThenSendFails(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	p := newStringProducer(ctx, t, c, newTopicName(t, "producer-close"))
	_, err := p.Send(ctx, &ProducerMessage[string]{Value: "before close"})
	require.NoError(t, err)
	assert.True(t, isChild(c, p), "the client owns the producer")

	require.NoError(t, p.Close())
	require.NoError(t, p.Close(), "Close is idempotent")
	assert.False(t, isChild(c, p), "a closed producer leaves the client")

	_, err = p.Send(ctx, &ProducerMessage[string]{Value: "after close"})
	assert.ErrorIs(t, err, ErrAlreadyClosed, "Send")

	done := make(chan error, 1)
	p.SendAsync(ctx, &ProducerMessage[string]{Value: "after close"},
		func(_ MessageID, _ *ProducerMessage[string], err error) { done <- err })
	select {
	case err := <-done:
		assert.ErrorIs(t, err, ErrAlreadyClosed, "SendAsync")
	case <-ctx.Done():
		require.FailNow(t, "the SendAsync callback was not called")
	}

	assert.ErrorIs(t, p.Flush(ctx), ErrAlreadyClosed, "Flush")
}

func TestProducerCloseCompletesPendingSends(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-close-pending")
	// The batch would wait for a minute, so only Close can send it in time.
	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{Topic: topic, BatchingMaxPublishDelay: time.Minute})
	require.NoError(t, err)

	done := make(chan error, 1)
	p.SendAsync(ctx, &ProducerMessage[string]{Value: "pending"},
		func(_ MessageID, _ *ProducerMessage[string], err error) { done <- err })
	require.NoError(t, p.Close())
	select {
	case err := <-done:
		require.NoError(t, err)
	default:
		require.FailNow(t, "Close returned before the pending send completed")
	}

	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 1)
	msgs := readSegment(t, c, active[0].topicName(t, topic), 1)
	assert.Equal(t, "pending", string(msgs[0].Payload()))
}

func TestProducerClosedWithClient(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	p := newStringProducer(ctx, t, c, newTopicName(t, "producer-client-close"))
	_, err := p.Send(ctx, &ProducerMessage[string]{Value: "before close"})
	require.NoError(t, err)

	require.NoError(t, c.Close())
	_, err = p.Send(ctx, &ProducerMessage[string]{Value: "after close"})
	assert.ErrorIs(t, err, ErrAlreadyClosed)
}

func newModeProducer(ctx context.Context, c *Client, topic string, mode ProducerAccessMode) (*Producer[string], error) {
	return NewProducer(ctx, c, StringSchema(), ProducerOptions{Topic: topic, AccessMode: mode})
}

// requireEventuallyCreates fails the test unless an Exclusive producer can be created on topic
// within 10 seconds, and closes it.
func requireEventuallyCreates(t *testing.T, c *Client, topic string, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		p, err := newModeProducer(ctx, c, topic, ProducerAccessModeExclusive)
		if err != nil {
			return false
		}
		_ = p.Close()
		return true
	}, 10*time.Second, 200*time.Millisecond, msg)
}

func TestProducerWaitForExclusiveHonorsContext(t *testing.T) {
	c := newTestClient(t)
	topic := newTopicName(t, "producer-wait")
	createScalableTopic(t, topic, 2)

	p1, err := newModeProducer(testContext(t), c, topic, ProducerAccessModeExclusive)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p1.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	p2, err := newModeProducer(ctx, c, topic, ProducerAccessModeWaitForExclusive)
	assert.Nil(t, p2)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 5*time.Second)

	// The abandoned waiter acquires exclusivity once p1 is gone and must release it at once.
	require.NoError(t, p1.Close())
	requireEventuallyCreates(t, c, topic, "the abandoned waiter released exclusivity")
}

// TestProducerWaitForExclusiveWaitersTakeTurns starts two WaitForExclusive producers of a topic with
// two segments at once: they acquire the segments in the same order, so one of them gets both, and
// the other gets both once the first is closed, instead of each holding one segment and waiting for
// the other.
func TestProducerWaitForExclusiveWaitersTakeTurns(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-wait-turns")
	createScalableTopic(t, topic, 2)

	type created struct {
		p   *Producer[string]
		err error
	}
	results := make(chan created, 2)
	for range 2 {
		go func() {
			p, err := newModeProducer(ctx, c, topic, ProducerAccessModeWaitForExclusive)
			if p != nil {
				t.Cleanup(func() { _ = p.Close() })
			}
			results <- created{p, err}
		}()
	}
	var first created
	select {
	case first = <-results:
		require.NoError(t, first.err, "one of the producers gets exclusive access")
	case <-ctx.Done():
		require.FailNow(t, "neither producer got exclusive access")
	}
	select {
	case second := <-results:
		require.FailNow(t, "both producers got exclusive access", "%v", second.err)
	case <-time.After(time.Second):
	}
	_, err := first.p.Send(ctx, &ProducerMessage[string]{Value: "first"})
	require.NoError(t, err)

	require.NoError(t, first.p.Close())
	select {
	case second := <-results:
		require.NoError(t, second.err, "the other producer gets exclusive access once the first is closed")
		_, err = second.p.Send(ctx, &ProducerMessage[string]{Value: "second"})
		require.NoError(t, err)
	case <-ctx.Done():
		require.FailNow(t, "the other producer did not get exclusive access after the first was closed")
	}
}

// TestProducerWaitForExclusiveCancelReleasesSegments covers a WaitForExclusive producer whose ctx
// ends while it holds the first segment of a topic and waits for the second, which another producer
// holds: NewProducer returns the ctx error, after closing the producer of the first segment.
func TestProducerWaitForExclusiveCancelReleasesSegments(t *testing.T) {
	c := newTestClient(t)
	topic := newTopicName(t, "producer-wait-cancel")
	createScalableTopic(t, topic, 2)
	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 2)
	first, second := active[0], active[1]
	if second.SegmentID < first.SegmentID {
		first, second = second, first
	}

	v, err := v5bridge.CreateSegmentProducer(c.v4, pulsar.ProducerOptions{
		Topic: second.topicName(t, topic),
	}, v5bridge.SegmentProducerOptions{AccessMode: pb.ProducerAccessMode_Exclusive})
	require.NoError(t, err)
	blocker, ok := v.(pulsar.Producer)
	require.True(t, ok)
	t.Cleanup(blocker.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{
		Topic: topic, Name: "waiter", AccessMode: ProducerAccessModeWaitForExclusive,
	})
	assert.Nil(t, p)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Empty(t, segmentProducerNames(t, topic, first.SegmentID), "the producer of the first segment is closed")

	blocker.Close()
	requireEventuallyCreates(t, c, topic, "nothing holds the segments once the blocker is closed")
}

func TestProducerExclusivePartialFailureCleansUp(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-partial")
	createScalableTopic(t, topic, 2)
	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 2)

	v, err := v5bridge.CreateSegmentProducer(c.v4, pulsar.ProducerOptions{
		Topic: active[1].topicName(t, topic),
	}, v5bridge.SegmentProducerOptions{AccessMode: pb.ProducerAccessMode_Exclusive})
	require.NoError(t, err)
	blocker, ok := v.(pulsar.Producer)
	require.True(t, ok)
	t.Cleanup(blocker.Close)

	p, err := newModeProducer(ctx, c, topic, ProducerAccessModeExclusive)
	assert.Nil(t, p)
	assert.ErrorIs(t, err, ErrProducerBusy)

	blocker.Close()
	requireEventuallyCreates(t, c, topic, "the failed attempt closed its other segment producer")
}

func TestProducerExclusiveConflictFailsCreate(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-excl")
	createScalableTopic(t, topic, 2)

	p1, err := newModeProducer(ctx, c, topic, ProducerAccessModeExclusive)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p1.Close() })

	p2, err := newModeProducer(ctx, c, topic, ProducerAccessModeExclusive)
	assert.Nil(t, p2)
	assert.ErrorIs(t, err, ErrProducerBusy)

	_, err = p1.Send(ctx, &ProducerMessage[string]{Value: "still works"})
	assert.NoError(t, err)
}

func TestProducerExclusiveWithFencingFencesOld(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-fence")
	createScalableTopic(t, topic, 2)

	p1, err := newModeProducer(ctx, c, topic, ProducerAccessModeExclusive)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p1.Close() })

	p2, err := newModeProducer(ctx, c, topic, ProducerAccessModeExclusiveWithFencing)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p2.Close() })

	require.Eventually(t, func() bool {
		_, err := p1.Send(ctx, &ProducerMessage[string]{Value: "old"})
		return errors.Is(err, ErrProducerBusy)
	}, 10*time.Second, 100*time.Millisecond, "the fenced producer's sends fail with ErrProducerBusy")
	// The later sends of the fenced producer fail the same way, at once, on either segment: v4
	// closed the fenced segment producers, which only tells a send that they are closed.
	for i := range 2 {
		start := time.Now()
		_, err := p1.Send(ctx, &ProducerMessage[string]{Value: fmt.Sprintf("old again %d", i)})
		assert.ErrorIs(t, err, ErrProducerBusy, "send %d", i)
		assert.Less(t, time.Since(start), time.Second, "send %d", i)
	}
	_, err = p2.Send(ctx, &ProducerMessage[string]{Value: "new"})
	assert.NoError(t, err)
}

func TestProducerWithFencingKeepsOlderProducerFenced(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-fence-fence")
	createScalableTopic(t, topic, 2)

	older, err := newModeProducer(ctx, c, topic, ProducerAccessModeExclusiveWithFencing)
	require.NoError(t, err)
	t.Cleanup(func() { _ = older.Close() })
	newer, err := newModeProducer(ctx, c, topic, ProducerAccessModeExclusiveWithFencing)
	require.NoError(t, err)
	t.Cleanup(func() { _ = newer.Close() })
	// v4 closes the older producer's segment producers, which had nothing pending.
	time.Sleep(time.Second)

	// The sends alternate over both segments. Each pause leaves the older producer time to take a
	// segment back from the newer one, which it must not do.
	for i := range 6 {
		_, err := older.Send(ctx, &ProducerMessage[string]{Value: fmt.Sprintf("older-%d", i)})
		assert.ErrorIs(t, err, ErrProducerBusy, "round %d: the fenced producer", i)
		time.Sleep(200 * time.Millisecond)
		_, err = newer.Send(ctx, &ProducerMessage[string]{Value: fmt.Sprintf("newer-%d", i)})
		assert.NoError(t, err, "round %d: the producer that fenced it", i)
	}
}

func TestProducerInitialSequenceID(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-initseq")

	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{
		Topic: topic, Name: "initseq", InitialSequenceID: ptr(int64(100)),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	assert.Equal(t, int64(100), p.LastSequenceID())

	_, err = p.Send(ctx, &ProducerMessage[string]{Value: "first"})
	require.NoError(t, err)
	assert.Equal(t, int64(101), p.LastSequenceID())

	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 1)
	msgs := readSegment(t, c, active[0].topicName(t, topic), 1)
	seq, ok := v5bridge.MessageSequenceID(msgs[0])
	require.True(t, ok)
	assert.Equal(t, int64(101), seq)
}

// sequencedMessage is a message with a key and a sequence id.
type sequencedMessage struct {
	seq        int64
	key, value string
}

// awaitHandedOff waits until p has handed every send submitted so far to the producer of its
// segment. A Flush then sends them in one batch per bucket of each segment, since the producer of a
// segment adds the messages it has to its batch before it flushes; whereas a send that the
// dispatcher hands off after Flush has started flushes its segment producer on its own.
func awaitHandedOff(t *testing.T, p *Producer[string]) {
	t.Helper()
	require.Eventually(t, func() bool {
		d := p.dispatch
		d.mu.Lock()
		defer d.mu.Unlock()
		for _, x := range d.segs {
			if len(x.queue) > 0 || (x.sender != nil && x.sender.ops > 0) {
				return false
			}
		}
		return true
	}, 10*time.Second, time.Millisecond, "the sends are handed to the producers of their segments")
}

// sendInOneFlush sends msgs with SendAsync, waits until they are handed to the producers of their
// segments, then flushes the producer, so that the messages of a bucket of a segment go in one
// batch, and returns the id of each message by value.
func sendInOneFlush(ctx context.Context, t *testing.T, p *Producer[string],
	msgs ...sequencedMessage) map[string]MessageID {
	t.Helper()
	var mu sync.Mutex
	ids := make(map[string]MessageID, len(msgs))
	for _, m := range msgs {
		p.SendAsync(ctx, &ProducerMessage[string]{Key: m.key, Value: m.value, SequenceID: ptr(m.seq)},
			func(id MessageID, _ *ProducerMessage[string], err error) {
				assert.NoError(t, err, m.value)
				mu.Lock()
				ids[m.value] = id
				mu.Unlock()
			})
	}
	awaitHandedOff(t, p)
	// Flush returns once the callbacks of the sends before it have returned.
	require.NoError(t, p.Flush(ctx))
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, ids, len(msgs))
	return ids
}

// TestProducerDeduplicatesBucketBatches covers entry-bucket batches with broker deduplication on.
// A batch is sent with the sequence id of its last message, so the broker knows the highest
// sequence id it carries, and deduplicates a recreated producer that sends that id again; and the
// batches of the buckets of a segment, whose sequence ids interleave, are written in the order of
// these ids, so the broker drops none of them as a duplicate.
func TestProducerDeduplicatesBucketBatches(t *testing.T) {
	ensureDedupNamespace(t)

	t.Run("replay", func(t *testing.T) {
		ctx := testContext(t)
		c := newTestClient(t)
		topic := newTopicNameIn(t, dedupNamespace, "dedup-replay")
		createScalableTopic(t, topic, 1)
		opts := ProducerOptions{Topic: topic, Name: "dedup-replay", BatchingMaxPublishDelay: time.Minute}

		p, err := NewProducer(ctx, c, StringSchema(), opts)
		require.NoError(t, err)
		ids := sendInOneFlush(ctx, t, p, sequencedMessage{0, "k", "v0"}, sequencedMessage{1, "k", "v1"})
		require.Equal(t, ids["v0"].v4ID().EntryID(), ids["v1"].v4ID().EntryID(), "both messages are in one batch")
		require.NoError(t, p.Close())

		// The same producer, recreated, sends sequence id 1 again: the broker deduplicates it.
		again, err := NewProducer(ctx, c, StringSchema(), opts)
		require.NoError(t, err)
		t.Cleanup(func() { _ = again.Close() })
		_, err = again.Send(ctx, &ProducerMessage[string]{Key: "k", Value: "v1-replay", SequenceID: ptr(int64(1))})
		require.NoError(t, err)

		q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
			Topic: topic, Subscription: "dedup", InitialPosition: SubscriptionPositionEarliest,
		})
		got := receiveValues(ctx, t, q, 2)
		assert.Contains(t, got, "v0")
		assert.Contains(t, got, "v1")
		quiet, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		m, err := q.Receive(quiet)
		if m != nil {
			v, _ := m.Value()
			assert.Fail(t, "the broker published a replayed sequence id", "%q", v)
		}
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("interleaved buckets", func(t *testing.T) {
		ctx := testContext(t)
		c := newTestClient(t)
		topic := newTopicNameIn(t, dedupNamespace, "dedup-interleaved")
		createScalableTopic(t, topic, 1)
		active := scalableMetadata(t, topic).active()
		require.Len(t, active, 1)
		// The two keys go to different buckets of the only segment.
		const keyA, keyB = "key-1", "a"
		_, hashA := internal.ScalableKeyHashes(keyA)
		_, hashB := internal.ScalableKeyHashes(keyB)
		splits := active[0].EntryBucketSplits
		require.NotEqual(t, internal.BucketOf(splits, hashA), internal.BucketOf(splits, hashB),
			"the keys are in different buckets of %v", splits)

		p, err := NewProducer(ctx, c, StringSchema(),
			ProducerOptions{Topic: topic, Name: "dedup-interleaved", BatchingMaxPublishDelay: time.Minute})
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Close() })
		// A(0, 2) and B(1).
		ids := sendInOneFlush(ctx, t, p,
			sequencedMessage{0, keyA, "a0"}, sequencedMessage{1, keyB, "b1"}, sequencedMessage{2, keyA, "a2"})
		for v, id := range ids {
			assert.GreaterOrEqual(t, id.v4ID().EntryID(), int64(0), "%s was published, not deduplicated", v)
		}
		assert.Equal(t, ids["a0"].v4ID().EntryID(), ids["a2"].v4ID().EntryID(), "A is one batch")
		assert.NotEqual(t, ids["a0"].v4ID().EntryID(), ids["b1"].v4ID().EntryID(), "B is another")
		assert.Equal(t, int64(2), p.LastSequenceID())

		q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
			Topic: topic, Subscription: "dedup", InitialPosition: SubscriptionPositionEarliest,
		})
		receiveValues(ctx, t, q, 3)
		quiet, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		m, err := q.Receive(quiet)
		assert.Nil(t, m)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

// TestProducerRecreatedSegmentProducerKeepsSequenceIDs covers a producer with a Name and an
// InitialSequenceID, on a topic with deduplication on, whose producer of the only segment is created
// again: by the probe of a segment whose producer v4 closed, and by the re-acquisition of a
// WaitForExclusive segment whose producer lost exclusive access on a reconnection. Only the first
// producer of the segment takes InitialSequenceID; the new one continues from the last sequence id
// that the broker persisted, so the broker drops none of its messages as duplicates.
func TestProducerRecreatedSegmentProducerKeepsSequenceIDs(t *testing.T) {
	ensureDedupNamespace(t)
	// currentSender returns the state of the only segment of p and its producer.
	currentSender := func(p *Producer[string]) (*segState, *senderHandle) {
		d := p.dispatch
		d.mu.Lock()
		defer d.mu.Unlock()
		require.Len(t, d.segs, 1)
		for _, x := range d.segs {
			return x, x.sender
		}
		return nil, nil
	}
	tests := []struct {
		name string
		mode ProducerAccessMode
		// recreate makes p create the producer of its segment again, and returns once it has.
		recreate func(ctx context.Context, t *testing.T, p *Producer[string]) (first string)
	}{
		{
			name: "probe",
			mode: ProducerAccessModeShared,
			recreate: func(ctx context.Context, t *testing.T, p *Producer[string]) string {
				// v4 closes the segment producer, as when it is fenced: the next send retires the
				// segment, whose probe creates its producer again.
				_, h := currentSender(p)
				h.sender.Close()
				_, err := p.Send(ctx, &ProducerMessage[string]{Value: "after-0"})
				require.NoError(t, err)
				_, again := currentSender(p)
				require.NotSame(t, h, again, "the probe created the producer of the segment again")
				return "after-0"
			},
		},
		{
			name: "reacquisition",
			mode: ProducerAccessModeWaitForExclusive,
			recreate: func(_ context.Context, t *testing.T, p *Producer[string]) string {
				// The producer of the segment reports that it must wait for exclusive access again.
				x, h := currentSender(p)
				p.dispatch.accessLost(x, h.origin)
				require.Eventually(t, func() bool {
					_, again := currentSender(p)
					return again != nil && again != h
				}, 10*time.Second, 10*time.Millisecond, "the segment is acquired again")
				return ""
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			c := newTestClient(t)
			topic := newTopicNameIn(t, dedupNamespace, "dedup-recreate")
			createScalableTopic(t, topic, 1)
			p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{Topic: topic, Name: "dedup-recreate",
				AccessMode: tt.mode, InitialSequenceID: ptr(int64(100))})
			require.NoError(t, err)
			t.Cleanup(func() { _ = p.Close() })
			send := func(v string) {
				id, err := p.Send(ctx, &ProducerMessage[string]{Value: v})
				require.NoError(t, err, v)
				assert.GreaterOrEqual(t, id.v4ID().EntryID(), int64(0), "%s was published, not deduplicated", v)
			}
			want := make([]string, 0, 10)
			for i := range 5 {
				v := fmt.Sprintf("before-%d", i)
				send(v)
				want = append(want, v)
			}
			require.Equal(t, int64(105), p.LastSequenceID(), "the first producer starts after InitialSequenceID")

			first := tt.recreate(ctx, t, p)
			start := 0
			if first != "" {
				want = append(want, first)
				start = 1
			}
			for i := start; i < 5; i++ {
				v := fmt.Sprintf("after-%d", i)
				send(v)
				want = append(want, v)
			}
			assert.Equal(t, int64(110), p.LastSequenceID(), "the new producer continues from the broker's last id")

			q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
				Topic: topic, Subscription: "dedup", InitialPosition: SubscriptionPositionEarliest,
			})
			recvCtx, cancelRecv := context.WithTimeout(ctx, 10*time.Second)
			defer cancelRecv()
			got := receiveValues(recvCtx, t, q, len(want))
			for _, v := range want {
				assert.Contains(t, got, v, "the broker dropped %s as a duplicate", v)
			}
			quiet, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			m, err := q.Receive(quiet)
			assert.Nil(t, m)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}

// TestProducerLastSequenceIDAfterSplit checks LastSequenceID after a split has closed the producer
// of the only segment, which published every message: it keeps the last acknowledged sequence id
// before anything is sent to a successor.
func TestProducerLastSequenceIDAfterSplit(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-lastseq-split")
	createScalableTopic(t, topic, 1)
	p := newStringProducer(ctx, t, c, topic)
	for i := range 10 {
		_, err := p.Send(ctx, &ProducerMessage[string]{Value: fmt.Sprintf("msg-%d", i)})
		require.NoError(t, err)
	}
	require.Equal(t, int64(9), p.LastSequenceID())

	splitSegment(t, topic, scalableMetadata(t, topic).active()[0].SegmentID)
	require.Eventually(t, func() bool {
		p.dispatch.mu.Lock()
		defer p.dispatch.mu.Unlock()
		return p.dispatch.layout != nil && len(p.dispatch.layout.active) == 2
	}, 10*time.Second, 10*time.Millisecond, "the producer follows the split")
	assert.Equal(t, int64(9), p.LastSequenceID(), "the split closed the producer of the old segment")
}

func TestProducerSplitDuringProduce(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-split")
	createScalableTopic(t, topic, 1)
	before := scalableMetadata(t, topic).active()
	require.Len(t, before, 1)
	parent := before[0]
	p := newStringProducer(ctx, t, c, topic)

	// Each goroutine owns 4 keys and sends their counters in order, without waiting for the
	// acknowledgements, so that many sends of each key are pending when the segment is sealed.
	const senders, keysPerSender, perKey = 4, 4, 300
	const total = senders * keysPerSender * perKey
	var (
		mu         sync.Mutex
		errs       []error
		perSegment = make(map[int64]int)
		completed  atomic.Int64
		third      = make(chan struct{})
		all        = make(chan struct{})
	)
	cb := func(id MessageID, _ *ProducerMessage[string], err error) {
		mu.Lock()
		if err != nil {
			errs = append(errs, err)
		} else {
			perSegment[id.segment()]++
		}
		mu.Unlock()
		switch completed.Add(1) {
		case total / 3:
			close(third)
		case total:
			close(all)
		}
	}
	for g := range senders {
		go func() {
			for i := range perKey {
				for k := range keysPerSender {
					key := fmt.Sprintf("key-%d", g*keysPerSender+k)
					p.SendAsync(ctx, &ProducerMessage[string]{Key: key, Value: strconv.Itoa(i)}, cb)
				}
				// Spread the sends over about a second, so that the split lands in the middle.
				time.Sleep(3 * time.Millisecond)
			}
		}()
	}

	select {
	case <-third:
	case <-ctx.Done():
		require.FailNow(t, "a third of the sends did not complete")
	}
	splitSegment(t, topic, parent.SegmentID)
	select {
	case <-all:
	case <-ctx.Done():
		require.FailNow(t, "the sends did not all complete", "completed %d of %d", completed.Load(), total)
	}
	mu.Lock()
	require.Empty(t, errs, "no send fails across the split")
	counts := maps.Clone(perSegment)
	mu.Unlock()

	md := scalableMetadata(t, topic)
	assert.Equal(t, "SEALED", md.Segments[parent.SegmentID].State)
	children := md.active()
	require.Len(t, children, 2)
	assert.Positive(t, counts[parent.SegmentID], "messages were published before the split")
	assert.Positive(t, counts[children[0].SegmentID]+counts[children[1].SegmentID],
		"messages were published after the split")
	assert.Equal(t, total, counts[parent.SegmentID]+counts[children[0].SegmentID]+counts[children[1].SegmentID],
		"every message went to the parent or a child")
	t.Logf("messages per segment: %v", counts)

	// The parent is read to its end before the children, as an ordered consumer would.
	got := make(map[string][]int)
	for _, s := range append([]segmentMetadata{parent}, children...) {
		for _, m := range readSegment(t, c, s.topicName(t, topic), counts[s.SegmentID]) {
			n, err := strconv.Atoi(string(m.Payload()))
			require.NoError(t, err)
			got[m.Key()] = append(got[m.Key()], n)
		}
	}
	require.Len(t, got, senders*keysPerSender)
	want := make([]int, perKey)
	for i := range want {
		want[i] = i
	}
	for key, counters := range got {
		assert.Equal(t, want, counters, "key %s: the counters increase from the parent into the child, none missing", key)
	}
}

// TestProducerMergeDuringProduce merges the two segments of a topic while keyed messages are sent:
// both segments retire at once, and the counters of each key increase from its parent into the
// merged segment.
func TestProducerMergeDuringProduce(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "producer-merge")
	createScalableTopic(t, topic, 2)
	parents := scalableMetadata(t, topic).active()
	require.Len(t, parents, 2)
	p := newStringProducer(ctx, t, c, topic)

	// Each goroutine owns 4 keys and sends their counters in order, without waiting for the
	// acknowledgements, so that many sends of each key are pending when the segments are sealed.
	const senders, keysPerSender, perKey = 4, 4, 300
	const total = senders * keysPerSender * perKey
	var (
		mu         sync.Mutex
		errs       []error
		perSegment = make(map[int64]int)
		completed  atomic.Int64
		third      = make(chan struct{})
		all        = make(chan struct{})
	)
	cb := func(id MessageID, _ *ProducerMessage[string], err error) {
		mu.Lock()
		if err != nil {
			errs = append(errs, err)
		} else {
			perSegment[id.segment()]++
		}
		mu.Unlock()
		switch completed.Add(1) {
		case total / 3:
			close(third)
		case total:
			close(all)
		}
	}
	for g := range senders {
		go func() {
			for i := range perKey {
				for k := range keysPerSender {
					key := fmt.Sprintf("key-%d", g*keysPerSender+k)
					p.SendAsync(ctx, &ProducerMessage[string]{Key: key, Value: strconv.Itoa(i)}, cb)
				}
				// Spread the sends over about a second, so that the merge lands in the middle.
				time.Sleep(3 * time.Millisecond)
			}
		}()
	}

	select {
	case <-third:
	case <-ctx.Done():
		require.FailNow(t, "a third of the sends did not complete")
	}
	mergeSegments(t, topic, parents[0].SegmentID, parents[1].SegmentID)
	select {
	case <-all:
	case <-ctx.Done():
		require.FailNow(t, "the sends did not all complete", "completed %d of %d", completed.Load(), total)
	}
	mu.Lock()
	require.Empty(t, errs, "no send fails across the merge")
	counts := maps.Clone(perSegment)
	mu.Unlock()

	md := scalableMetadata(t, topic)
	for _, s := range parents {
		assert.Equal(t, "SEALED", md.Segments[s.SegmentID].State)
		assert.Positive(t, counts[s.SegmentID], "messages were published to segment %d before the merge", s.SegmentID)
	}
	children := md.active()
	require.Len(t, children, 1)
	merged := children[0]
	assert.Positive(t, counts[merged.SegmentID], "messages were published after the merge")
	assert.Equal(t, total, counts[parents[0].SegmentID]+counts[parents[1].SegmentID]+counts[merged.SegmentID],
		"every message went to a parent or the merged segment")
	t.Logf("messages per segment: %v", counts)

	// Both parents are read to their end before the merged segment, as an ordered consumer would.
	got := make(map[string][]int)
	for _, s := range []segmentMetadata{parents[0], parents[1], merged} {
		for _, m := range readSegment(t, c, s.topicName(t, topic), counts[s.SegmentID]) {
			n, err := strconv.Atoi(string(m.Payload()))
			require.NoError(t, err)
			got[m.Key()] = append(got[m.Key()], n)
		}
	}
	require.Len(t, got, senders*keysPerSender)
	want := make([]int, perKey)
	for i := range want {
		want[i] = i
	}
	for key, counters := range got {
		assert.Equal(t, want, counters, "key %s: the counters increase from the parent into the merged segment", key)
	}
}

// TestProducerReleasesMemoryAcrossSplits produces with batching while a segment is split three
// times: once Flush returns, the client holds no memory. A segment producer closes itself when its
// segment is sealed and drops its batched messages without calling back; their memory must not
// leak.
func TestProducerReleasesMemoryAcrossSplits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	// The producer has the client to itself, so that its sends are all that hold memory.
	c := newTestClient(t)
	topic := newTopicName(t, "producer-memory")
	createScalableTopic(t, topic, 1)
	p := newStringProducer(ctx, t, c, topic) // batching is the default

	const senders = 8
	value := strings.Repeat("v", 200)
	var (
		mu    sync.Mutex
		errs  []error
		sent  atomic.Int64
		stop  = make(chan struct{})
		sends sync.WaitGroup
	)
	cb := func(_ MessageID, _ *ProducerMessage[string], err error) {
		if err != nil {
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		}
	}
	for g := range senders {
		sends.Add(1)
		go func() {
			defer sends.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("key-%d-%d", g, i%16)
				p.SendAsync(ctx, &ProducerMessage[string]{Key: key, Value: value}, cb)
				sent.Add(1)
				if i%10 == 9 {
					// Keep the batches filling without flooding the broker.
					time.Sleep(time.Millisecond)
				}
			}
		}()
	}
	// Each split seals a segment while its producer has batched messages.
	for range 3 {
		time.Sleep(500 * time.Millisecond)
		splitSegment(t, topic, scalableMetadata(t, topic).active()[0].SegmentID)
	}
	time.Sleep(500 * time.Millisecond)
	close(stop)
	sends.Wait()
	require.NoError(t, p.Flush(ctx))
	mu.Lock()
	require.Empty(t, errs, "no send fails across the splits")
	mu.Unlock()
	require.Len(t, scalableMetadata(t, topic).active(), 4, "the topic was split three times")

	lim := c.internals.MemLimit
	usage := lim.CurrentUsage()
	for deadline := time.Now().Add(5 * time.Second); usage != 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		usage = lim.CurrentUsage()
	}
	assert.Zero(t, usage, "the client still holds memory after %d sends completed", sent.Load())
	t.Logf("%d sends completed", sent.Load())
}

// TestProducerRoutesLegacyPartitionedTopic produces through the migration bridge: a V5 producer
// on a partitioned persistent:// topic must route each key to partition murmur3(key) mod 3.
func TestProducerRoutesLegacyPartitionedTopic(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := fmt.Sprintf("persistent://%s/legacy-%d", testNamespace, time.Now().UnixNano())
	const partitions = 3
	createPartitionedTopic(t, topic, partitions)

	p := newStringProducer(ctx, t, c, topic)
	want := make(map[int64][]string) // partition -> keys, in send order
	for _, v := range loadRoutingVectors(t) {
		id, err := p.Send(ctx, &ProducerMessage[string]{Key: v.Key, Value: v.Key})
		require.NoError(t, err)
		assert.Equal(t, v.Mod3, id.segment(), "key %q", v.Key)
		want[v.Mod3] = append(want[v.Mod3], v.Key)
	}
	require.Len(t, want, partitions, "the vectors cover every partition")

	v4, err := pulsar.NewClient(pulsar.ClientOptions{URL: serviceURL})
	require.NoError(t, err)
	t.Cleanup(v4.Close) // after the consumers, which close first
	for i := int64(0); i < partitions; i++ {
		consumer, err := v4.Subscribe(pulsar.ConsumerOptions{
			Topic:                       fmt.Sprintf("%s-partition-%d", topic, i),
			SubscriptionName:            "legacy-reader",
			SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest,
		})
		require.NoError(t, err)
		t.Cleanup(consumer.Close)
		got := make([]string, 0, len(want[i]))
		for range want[i] {
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			m, err := consumer.Receive(rctx)
			cancel()
			require.NoError(t, err, "partition %d", i)
			got = append(got, m.Key())
		}
		// nothing else landed in this partition
		rctx, cancel := context.WithTimeout(ctx, time.Second)
		extra, err := consumer.Receive(rctx)
		cancel()
		assert.Error(t, err, "partition %d received an unexpected message %v", i, extra)
		assert.Equal(t, append([]string{}, want[i]...), got, "partition %d", i)
	}
}

// isChild reports whether ch is registered with c.
func isChild(c *Client, ch child) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.children[ch]
	return ok
}
