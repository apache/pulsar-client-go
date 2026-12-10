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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// subscribeStringStream subscribes a stream consumer of string values that is closed when the
// test ends.
func subscribeStringStream(ctx context.Context, t *testing.T, c *Client,
	o StreamConsumerOptions) *StreamConsumer[string] {
	t.Helper()
	s, err := SubscribeStream(ctx, c, StringSchema(), o)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// keyedMessages returns the messages with the value "<key>:<i>" and the key <key>, for the keys
// key-0 to key-<keys-1> and i from from to to-1: i ascends per key, and the keys are interleaved.
func keyedMessages(keys, from, to int) []*ProducerMessage[string] {
	msgs := make([]*ProducerMessage[string], 0, keys*(to-from))
	for i := from; i < to; i++ {
		for k := range keys {
			key := fmt.Sprintf("key-%d", k)
			msgs = append(msgs, &ProducerMessage[string]{Key: key, Value: fmt.Sprintf("%s:%d", key, i)})
		}
	}
	return msgs
}

// messageValues returns the values of msgs.
func messageValues(msgs []*ProducerMessage[string]) []string {
	vs := make([]string, len(msgs))
	for i, m := range msgs {
		vs[i] = m.Value
	}
	return vs
}

// produceKeyed sends perKey messages of each of keys keys, "<key>:<i>" with the key <key> and i
// ascending per key, interleaving the keys, and returns the values in send order.
func produceKeyed(t *testing.T, p *Producer[string], keys, perKey int) []string {
	t.Helper()
	return produceKeyedFrom(t, p, keys, 0, perKey)
}

// produceKeyedFrom is produceKeyed for i from from to to-1. The messages are sent without waiting
// for the broker, so that the producer batches them by entry bucket, and then flushed.
func produceKeyedFrom(t *testing.T, p *Producer[string], keys, from, to int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	msgs := keyedMessages(keys, from, to)
	var (
		mu   sync.Mutex
		errs []error
	)
	for _, m := range msgs {
		p.SendAsync(ctx, m, func(_ MessageID, m *ProducerMessage[string], err error) {
			if err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("sending %q: %w", m.Value, err))
				mu.Unlock()
			}
		})
	}
	// Flush returns once the callbacks of the sends issued before it have returned.
	require.NoError(t, p.Flush(ctx))
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, errs, "every send succeeds")
	return messageValues(msgs)
}

// requireKeyOrder requires that the indexes of each key ascend in values, which produceKeyed
// sent.
func requireKeyOrder(t *testing.T, values []string) {
	t.Helper()
	last := make(map[string]int)
	var violations []string
	for _, v := range values {
		key, i := parseKeyed(t, v)
		if prev, ok := last[key]; ok && i <= prev {
			violations = append(violations, fmt.Sprintf("%s after %s:%d", v, key, prev))
		}
		last[key] = i
	}
	require.Empty(t, violations, "the indexes of each key ascend")
}

// parseKeyed returns the key and the index of v, a value that produceKeyed sent.
func parseKeyed(t *testing.T, v string) (string, int) {
	t.Helper()
	key, index, ok := strings.Cut(v, ":")
	require.True(t, ok, "%q is not <key>:<i>", v)
	i, err := strconv.Atoi(index)
	require.NoError(t, err, "%q is not <key>:<i>", v)
	return key, i
}

// firstOccurrences returns values without the repeats of earlier values, in order.
func firstOccurrences(values []string) []string {
	seen := make(map[string]bool, len(values))
	firsts := make([]string, 0, len(values))
	for _, v := range values {
		if !seen[v] {
			seen[v] = true
			firsts = append(firsts, v)
		}
	}
	return firsts
}

// requireKeysOnOneConsumer requires that every key was received by one consumer only, from the
// values that each consumer received, by consumer name.
func requireKeysOnOneConsumer(t *testing.T, byConsumer map[string][]string) {
	t.Helper()
	consumers := make(map[string]map[string]bool) // key -> the consumers that received it
	for name, vs := range byConsumer {
		for _, v := range vs {
			key, _ := parseKeyed(t, v)
			if consumers[key] == nil {
				consumers[key] = make(map[string]bool)
			}
			consumers[key][name] = true
		}
	}
	for key, names := range consumers {
		assert.Len(t, names, 1, "%s is received by one consumer only: %v", key, slices.Sorted(maps.Keys(names)))
	}
}

// receiveStream receives n messages from s with ReceiveBatch and returns them in the order
// received. With ack set, it acknowledges each batch cumulatively by its last message. It fails
// the test if the messages do not arrive before ctx ends.
func receiveStream(ctx context.Context, t *testing.T, s *StreamConsumer[string], n int, ack bool) []*Message[string] {
	t.Helper()
	msgs := make([]*Message[string], 0, n)
	for len(msgs) < n {
		batch, err := s.ReceiveBatch(ctx, n-len(msgs))
		require.NoError(t, err, "received %d of %d messages", len(msgs), n)
		if ack {
			require.NoError(t, s.AckCumulative(ctx, batch[len(batch)-1].ID()))
		}
		msgs = append(msgs, batch...)
	}
	return msgs
}

// streamValues returns the values of msgs.
func streamValues(t *testing.T, msgs []*Message[string]) []string {
	t.Helper()
	vs := make([]string, len(msgs))
	for i, m := range msgs {
		v, err := m.Value()
		require.NoError(t, err)
		vs[i] = v
	}
	return vs
}

// requireNothingReceived requires that s receives no message within d.
func requireNothingReceived(ctx context.Context, t *testing.T, s *StreamConsumer[string], d time.Duration, msg string) {
	t.Helper()
	quiet, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	m, err := s.Receive(quiet)
	if m != nil {
		v, _ := m.Value()
		require.Fail(t, msg, "%q was received", v)
	}
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// activeSegmentIDs returns the ids of the active segments of a scalable topic.
func activeSegmentIDs(t *testing.T, topic string) []int64 {
	t.Helper()
	active := scalableMetadata(t, topic).active()
	ids := make([]int64, 0, len(active))
	for _, s := range active {
		ids = append(ids, s.SegmentID)
	}
	return ids
}

// streamModes returns the segments that s has attached with a working consumer, each with whether
// s shares it with other consumers.
func streamModes[T any](s *StreamConsumer[T]) map[int64]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	modes := make(map[int64]bool, len(s.segs))
	for id := range s.segs {
		if sc := s.segmentLocked(id); sc != nil {
			modes[id] = sc.seg.shared()
		}
	}
	return modes
}

// streamDrains reports whether s drains a segment.
func streamDrains[T any](s *StreamConsumer[T]) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.draining) > 0
}

// awaitStreamModes waits until s has attached exactly the segments of want, each shared as want
// says, and drains none.
func awaitStreamModes[T any](t *testing.T, s *StreamConsumer[T], want map[int64]bool) {
	t.Helper()
	require.Eventually(t, func() bool { return maps.Equal(streamModes(s), want) && !streamDrains(s) },
		10*time.Second, 10*time.Millisecond, "%s attaches the segments %v (id: shared)", s.Name(), want)
}

// owned returns the segments of ids, each owned alone, as streamModes reports them.
func owned(ids ...int64) map[int64]bool {
	modes := make(map[int64]bool, len(ids))
	for _, id := range ids {
		modes[id] = false
	}
	return modes
}

// idSet returns the set of ids.
func idSet(ids ...int64) map[int64]bool {
	set := make(map[int64]bool, len(ids))
	for _, id := range ids {
		set[id] = true
	}
	return set
}

// awaitSegmentEach waits until each of consumers owns one of the segments segs alone, drains
// none, and together they own every segment.
func awaitSegmentEach(t *testing.T, segs []int64, consumers ...*StreamConsumer[string]) {
	t.Helper()
	require.Eventually(t, func() bool {
		got := make(map[int64]bool)
		for _, s := range consumers {
			modes := streamModes(s)
			if len(modes) != 1 || streamDrains(s) {
				return false
			}
			maps.Copy(got, modes)
		}
		return maps.Equal(got, owned(segs...))
	}, 10*time.Second, 10*time.Millisecond, "each consumer owns one of the segments %v", segs)
}

// receiveLog records what stream consumers receive, under one lock, so that it holds the order of
// receipt across the consumers.
type receiveLog struct {
	mu         sync.Mutex
	order      []string            // the values received, in the order received
	byConsumer map[string][]string // the values received, by consumer name, in the order received
	segments   map[int64]bool      // the segments that delivered a message
	errs       []error             // the failures to receive, decode or acknowledge
	changed    chan struct{}       // closed and replaced on every record
}

func newReceiveLog() *receiveLog {
	return &receiveLog{
		byConsumer: make(map[string][]string),
		segments:   make(map[int64]bool),
		changed:    make(chan struct{}),
	}
}

// record records msgs, which the consumer name received, and err, a failure of that consumer, if
// not nil.
func (l *receiveLog) record(name string, msgs []*Message[string], err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, m := range msgs {
		v, verr := m.Value()
		if verr != nil {
			l.errs = append(l.errs, fmt.Errorf("%s: decode: %w", name, verr))
			continue
		}
		l.order = append(l.order, v)
		l.byConsumer[name] = append(l.byConsumer[name], v)
		l.segments[m.ID().segment()] = true
	}
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: %w", name, err))
	}
	close(l.changed)
	l.changed = make(chan struct{})
}

// consume receives from s on its own goroutine until stop is called or the test ends. It records
// each batch, then acknowledges the batch cumulatively by its last message, and records the
// failures. stop returns once the goroutine has ended.
func (l *receiveLog) consume(t *testing.T, s *StreamConsumer[string]) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			batch, err := s.ReceiveBatch(ctx, 100)
			if err != nil {
				if ctx.Err() == nil {
					l.record(s.Name(), nil, fmt.Errorf("receive: %w", err))
				}
				return
			}
			l.record(s.Name(), batch, nil)
			if err := s.AckCumulative(ctx, batch[len(batch)-1].ID()); err != nil && ctx.Err() == nil {
				l.record(s.Name(), nil, fmt.Errorf("ack: %w", err))
			}
		}
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		<-done
	})
	t.Cleanup(stop)
	return stop
}

// await waits until cond, which runs with the log's lock held, holds. It fails the test once ctx
// ends.
func (l *receiveLog) await(ctx context.Context, t *testing.T, cond func() bool, msg string) {
	t.Helper()
	for {
		l.mu.Lock()
		ok, changed := cond(), l.changed
		l.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			l.mu.Lock()
			n, errs := len(l.order), slices.Clone(l.errs)
			l.mu.Unlock()
			require.FailNow(t, msg, "%d messages received; failures: %v", n, errs)
		}
	}
}

// receivedLocked reports whether every value of want has been received, by the consumer name if
// it is not "". The caller holds l.mu.
func (l *receiveLog) receivedLocked(name string, want []string) bool {
	got := l.order
	if name != "" {
		got = l.byConsumer[name]
	}
	seen := make(map[string]bool, len(got))
	for _, v := range got {
		seen[v] = true
	}
	for _, v := range want {
		if !seen[v] {
			return false
		}
	}
	return true
}

// awaitReceived waits until every value of want has been received, by the consumer name if it is
// not "". It fails the test once ctx ends.
func (l *receiveLog) awaitReceived(ctx context.Context, t *testing.T, name string, want []string, msg string) {
	t.Helper()
	l.await(ctx, t, func() bool { return l.receivedLocked(name, want) }, msg)
}

// snapshot returns copies of what the log recorded.
func (l *receiveLog) snapshot() (order []string, byConsumer map[string][]string, segments map[int64]bool,
	errs []error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	byConsumer = make(map[string][]string, len(l.byConsumer))
	for name, vs := range l.byConsumer {
		byConsumer[name] = slices.Clone(vs)
	}
	return slices.Clone(l.order), byConsumer, maps.Clone(l.segments), slices.Clone(l.errs)
}

func TestSubscribeStreamAutoCreatedTopic(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-auto")

	// The topic does not exist: subscribing creates it, and the subscription exists on its
	// segment once SubscribeStream returns, so it gets every message published afterwards.
	s := subscribeStringStream(ctx, t, c, StreamConsumerOptions{Topic: topic, Subscription: "auto"})
	assert.Equal(t, topic, s.Topic())
	assert.Equal(t, "auto", s.Subscription())
	assert.Regexp(t, `^v5-stream-[a-z2-7]{8}$`, s.Name(), "the generated name")

	want := produceKeyed(t, newStringProducer(ctx, t, c, topic), 5, 4)
	got := streamValues(t, receiveStream(ctx, t, s, len(want), true))
	assert.ElementsMatch(t, want, got)
	requireKeyOrder(t, got)
}

func TestStreamConsumerReceivesAllSegmentsInKeyOrder(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-all")
	createScalableTopic(t, topic, 2)
	want := produceKeyed(t, newStringProducer(ctx, t, c, topic), 20, 10)

	s := subscribeStringStream(ctx, t, c, StreamConsumerOptions{
		Topic: topic, Subscription: "all", InitialPosition: SubscriptionPositionEarliest,
	})
	msgs := receiveStream(ctx, t, s, len(want), true)
	got := streamValues(t, msgs)
	assert.ElementsMatch(t, want, got, "every message is received once")
	requireKeyOrder(t, got)
	segs := make(map[int64]bool)
	for _, m := range msgs {
		segs[m.ID().segment()] = true
		assert.Equal(t, topic, m.Topic())
	}
	assert.Equal(t, idSet(activeSegmentIDs(t, topic)...), segs, "the messages come from both segments")
	requireNothingReceived(ctx, t, s, time.Second, "no message is received twice")
}

func TestStreamConsumerCumulativeAckAcrossSegments(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-ack")
	createScalableTopic(t, topic, 2)
	segs := activeSegmentIDs(t, topic)
	p := newStringProducer(ctx, t, c, topic)
	want := produceKeyed(t, p, 20, 5)

	opts := StreamConsumerOptions{Topic: topic, Subscription: "ack", InitialPosition: SubscriptionPositionEarliest}
	s := subscribeStringStream(ctx, t, c, opts)
	msgs := receiveStream(ctx, t, s, len(want), false)
	assert.ElementsMatch(t, want, streamValues(t, msgs))
	// The position vector of the last message covers both segments, so acknowledging it
	// acknowledges every message.
	last := msgs[len(msgs)-1].ID()
	require.Len(t, last.positions, 2, "the position vector of the last message covers both segments")
	require.NoError(t, s.AckCumulative(ctx, last))
	// Closing sends the grouped acks.
	require.NoError(t, s.Close())

	again := subscribeStringStream(ctx, t, c, opts)
	awaitStreamModes(t, again, owned(segs...))
	requireNothingReceived(ctx, t, again, 2*time.Second, "every message was acknowledged")

	_, err := p.Send(ctx, &ProducerMessage[string]{Key: "key-0", Value: "key-0:5"})
	require.NoError(t, err)
	m, err := again.Receive(ctx)
	require.NoError(t, err)
	v, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, "key-0:5", v, "the new message is received")
	require.NoError(t, again.AckCumulative(ctx, m.ID()))
	requireNothingReceived(ctx, t, again, time.Second, "only the new message is received")
}

func TestStreamConsumerRedeliversWhatTheAckDidNotCover(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-redeliver")
	createScalableTopic(t, topic, 2)
	segs := activeSegmentIDs(t, topic)
	want := produceKeyed(t, newStringProducer(ctx, t, c, topic), 20, 5)

	opts := StreamConsumerOptions{Topic: topic, Subscription: "redeliver", InitialPosition: SubscriptionPositionEarliest}
	s := subscribeStringStream(ctx, t, c, opts)
	msgs := receiveStream(ctx, t, s, len(want), false)
	assert.ElementsMatch(t, want, streamValues(t, msgs))
	// The position vector of m[39] holds, for each segment, the latest message delivered from it
	// up to m[39]: it covers exactly m[0..39].
	require.NoError(t, s.AckCumulative(ctx, msgs[39].ID()))
	// Closing sends the grouped acks, and acknowledges nothing else.
	require.NoError(t, s.Close())

	again := subscribeStringStream(ctx, t, c, opts)
	awaitStreamModes(t, again, owned(segs...))
	redelivered := receiveStream(ctx, t, again, len(msgs)-40, true)
	assert.ElementsMatch(t, streamValues(t, msgs[40:]), streamValues(t, redelivered),
		"the messages after m[39] are redelivered")
	requireNothingReceived(ctx, t, again, time.Second, "the messages that the ack covered are not redelivered")
}

func TestStreamConsumersShareBySegment(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-share-segment")
	createScalableTopic(t, topic, 2)
	opts := StreamConsumerOptions{Topic: topic, Subscription: "share", InitialPosition: SubscriptionPositionEarliest}
	a := subscribeStringStream(ctx, t, c, opts)
	b := subscribeStringStream(ctx, t, c, opts)
	// With as many consumers as segments, the controller gives each consumer a segment of its own.
	awaitSegmentEach(t, activeSegmentIDs(t, topic), a, b)

	l := newReceiveLog()
	l.consume(t, a)
	l.consume(t, b)
	want := produceKeyed(t, newStringProducer(ctx, t, c, topic), 20, 20)
	l.awaitReceived(ctx, t, "", want, "every message is received")

	order, byConsumer, _, errs := l.snapshot()
	require.Empty(t, errs)
	assert.ElementsMatch(t, want, order, "every message is received once")
	requireKeysOnOneConsumer(t, byConsumer)
	for _, s := range []*StreamConsumer[string]{a, b} {
		assert.NotEmpty(t, byConsumer[s.Name()], "%s receives messages", s.Name())
		requireKeyOrder(t, byConsumer[s.Name()])
	}
}

func TestStreamConsumersShareSegmentByBucket(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-share-bucket")
	createScalableTopic(t, topic, 1)
	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 1)
	if len(active[0].EntryBucketSplits) < 1 {
		t.Skip("the segment has a single entry bucket, which only one consumer can own")
	}
	seg := active[0].SegmentID

	opts := StreamConsumerOptions{Topic: topic, Subscription: "share", InitialPosition: SubscriptionPositionEarliest}
	a := subscribeStringStream(ctx, t, c, opts)
	b := subscribeStringStream(ctx, t, c, opts)
	// With more consumers than segments, the controller shares the segment by entry bucket.
	awaitStreamModes(t, a, map[int64]bool{seg: true})
	awaitStreamModes(t, b, map[int64]bool{seg: true})

	l := newReceiveLog()
	l.consume(t, a)
	l.consume(t, b)
	want := produceKeyed(t, newStringProducer(ctx, t, c, topic), 20, 20)
	l.awaitReceived(ctx, t, "", want, "every message is received")

	order, byConsumer, _, errs := l.snapshot()
	require.Empty(t, errs)
	assert.ElementsMatch(t, want, order, "every message is received once")
	requireKeysOnOneConsumer(t, byConsumer)
	for _, s := range []*StreamConsumer[string]{a, b} {
		assert.NotEmpty(t, byConsumer[s.Name()], "%s receives messages", s.Name())
		requireKeyOrder(t, byConsumer[s.Name()])
	}
}

func TestStreamConsumerFollowsSplit(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-split")
	createScalableTopic(t, topic, 1)
	before := activeSegmentIDs(t, topic)
	require.Len(t, before, 1)
	parent := before[0]

	s := subscribeStringStream(ctx, t, c, StreamConsumerOptions{
		Topic: topic, Subscription: "split", InitialPosition: SubscriptionPositionEarliest,
	})
	l := newReceiveLog()
	stop := l.consume(t, s)

	// The producer sends one message at a time, so that the split lands among the sends.
	p := newStringProducer(ctx, t, c, topic)
	msgs := keyedMessages(20, 0, 50)
	splitNow := make(chan struct{})
	signalSplit := sync.OnceFunc(func() { close(splitNow) })
	sent := make(chan struct{})
	var sendErr error // set before sent is closed
	go func() {
		defer close(sent)
		defer signalSplit() // a producer that fails early does not hold the test up
		for n, m := range msgs {
			if _, err := p.Send(ctx, m); err != nil {
				sendErr = fmt.Errorf("sending %q: %w", m.Value, err)
				return
			}
			if n+1 == 300 {
				signalSplit()
			}
		}
	}()
	select {
	case <-splitNow:
	case <-ctx.Done():
		require.FailNow(t, "300 messages were not sent")
	}
	splitSegment(t, topic, parent)
	select {
	case <-sent:
	case <-ctx.Done():
		require.FailNow(t, "the messages were not all sent")
	}
	require.NoError(t, sendErr, "no send fails across the split")

	want := messageValues(msgs)
	l.awaitReceived(ctx, t, "", want, "every message is received")
	stop()
	order, _, segments, errs := l.snapshot()
	require.Empty(t, errs, "no error surfaced")
	requireKeyOrder(t, firstOccurrences(order))
	children := activeSegmentIDs(t, topic)
	require.Len(t, children, 2)
	assert.Equal(t, idSet(append(children, parent)...), segments,
		"the messages come from the parent, and from both children once it is drained")
}

func TestStreamConsumerTakesOverOnLeave(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-leave")
	createScalableTopic(t, topic, 2)
	segs := activeSegmentIDs(t, topic)
	opts := StreamConsumerOptions{Topic: topic, Subscription: "leave", InitialPosition: SubscriptionPositionEarliest}
	a := subscribeStringStream(ctx, t, c, opts)
	b := subscribeStringStream(ctx, t, c, opts)
	awaitSegmentEach(t, segs, a, b)

	l := newReceiveLog()
	stopA := l.consume(t, a)
	stopB := l.consume(t, b)
	p := newStringProducer(ctx, t, c, topic)
	first := produceKeyed(t, p, 20, 5)
	l.awaitReceived(ctx, t, "", first, "every message is received before B leaves")

	// Closing B unsubscribes it from the controller, which gives B's segment to A at once rather
	// than after the 60 s grace period of a consumer that disconnects without leaving.
	within, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	stopB()
	require.NoError(t, b.Close())
	second := produceKeyedFrom(t, p, 20, 5, 10)
	l.awaitReceived(within, t, a.Name(), second, "A receives the messages of every key within 10 s of B's leave")
	stopA()
	awaitStreamModes(t, a, owned(segs...))

	order, byConsumer, _, errs := l.snapshot()
	require.Empty(t, errs)
	assert.NotEmpty(t, byConsumer[b.Name()], "B received messages before it left")
	requireKeyOrder(t, firstOccurrences(order))
}

func TestStreamConsumerJoinKeepsKeyOrder(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "stream-join")
	createScalableTopic(t, topic, 1)
	active := scalableMetadata(t, topic).active()
	require.Len(t, active, 1)
	if len(active[0].EntryBucketSplits) < 1 {
		t.Skip("the segment has a single entry bucket, which only one consumer can own")
	}
	seg := active[0].SegmentID

	opts := StreamConsumerOptions{Topic: topic, Subscription: "join", InitialPosition: SubscriptionPositionEarliest}
	// A buffers few messages ahead of the application, so that most of those it has not received
	// are still on the broker when B joins.
	aOpts := opts
	aOpts.ReceiverQueueSize = 10
	a := subscribeStringStream(ctx, t, c, aOpts)
	awaitStreamModes(t, a, owned(seg))
	p := newStringProducer(ctx, t, c, topic)
	want := produceKeyed(t, p, 10, 10)

	// One log, under one lock, records the order of receipt across A and B.
	l := newReceiveLog()
	received := receiveStream(ctx, t, a, len(want)/2, false)
	l.record(a.Name(), received, nil)

	type subscribed struct {
		s   *StreamConsumer[string]
		err error
	}
	joined := make(chan subscribed, 1)
	go func() {
		s, err := SubscribeStream(ctx, c, StringSchema(), opts)
		joined <- subscribed{s, err}
	}()
	// B's join makes the controller share the segment: A stops receiving from it, and drains it
	// before subscribing to it again as a shared consumer.
	require.Eventually(t, func() bool { return isDraining(a, seg) }, 10*time.Second, 10*time.Millisecond,
		"A drains the segment once B joins")
	// B cannot attach while A still owns the segment alone, which it does until it has
	// acknowledged what it received from the segment.
	select {
	case r := <-joined:
		if r.s != nil {
			_ = r.s.Close()
		}
		require.FailNow(t, "B attached before A acknowledged what it received", "%v", r.err)
	case <-time.After(time.Second):
	}
	require.NoError(t, a.AckCumulative(ctx, received[len(received)-1].ID()))
	// A receives and acknowledges the rest of what it buffered, which completes the drain.
	l.consume(t, a)
	var r subscribed
	select {
	case r = <-joined:
	case <-ctx.Done():
		require.FailNow(t, "B did not attach")
	}
	require.NoError(t, r.err)
	b := r.s
	t.Cleanup(func() { _ = b.Close() })
	l.consume(t, b)
	l.awaitReceived(ctx, t, "", want, "every message is received")

	// Once both share the segment, each receives the keys of its entry buckets: the keys that move
	// from A to B keep their order across the move.
	awaitStreamModes(t, a, map[int64]bool{seg: true})
	awaitStreamModes(t, b, map[int64]bool{seg: true})
	more := produceKeyedFrom(t, p, 10, 10, 20)
	l.awaitReceived(ctx, t, "", more, "every message is received after the join")

	order, byConsumer, _, errs := l.snapshot()
	require.Empty(t, errs)
	requireKeyOrder(t, order)
	assert.ElementsMatch(t, append(want, more...), order, "nothing is lost or received twice")
	assert.NotEmpty(t, byConsumer[b.Name()], "B receives the messages of its entry buckets")
}
