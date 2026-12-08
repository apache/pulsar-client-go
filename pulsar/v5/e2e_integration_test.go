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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHTTPServiceURLProduceConsumeAcrossSegments publishes and consumes on a topic with two
// segments through a client of the broker's HTTP service URL, which looks the segments up over
// HTTP: the name of a segment has a slash in its local name, which the lookup must keep escaped.
func TestHTTPServiceURLProduceConsumeAcrossSegments(t *testing.T) {
	ctx := testContext(t)
	c, err := NewClient(ClientOptions{URL: httpServiceURL, Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	topic := newTopicName(t, "http-service-url")
	createScalableTopic(t, topic, 2)

	opts := QueueConsumerOptions{Topic: topic, Subscription: "http", InitialPosition: SubscriptionPositionEarliest}
	q := subscribeStringQueue(ctx, t, c, opts)
	want := sendValues(ctx, t, newStringProducer(ctx, t, c, topic), true, values("msg", 20)...)
	segs := make(map[int64]bool)
	for _, s := range want {
		segs[s] = true
	}
	require.Len(t, segs, 2, "the keys cover both segments")
	got := receiveValues(ctx, t, q, len(want))
	for v, seg := range want {
		assert.Equal(t, seg, got[v].ID().segment(), "the segment of %q", v)
		require.NoError(t, q.Ack(ctx, got[v].ID()))
	}
}

// TestProduceConsumeAcrossSplitAndMerge produces and consumes while the only segment of a topic
// splits and its two children merge again: no send fails, neither consumer sees an error, every
// message is received, and the acks of the messages received leave no backlog.
func TestProduceConsumeAcrossSplitAndMerge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c := newTestClient(t)
	topic := newTopicName(t, "e2e-split-merge")
	createScalableTopic(t, topic, 1)
	initial := scalableMetadata(t, topic).active()
	require.Len(t, initial, 1)
	parent := initial[0].SegmentID

	// Message n has the key key-<n mod keys> and, as value, the counter n / keys of its key.
	const senders, keys, total = 4, 32, 5000
	type keyCounter struct{ key, counter string }
	want := make(map[keyCounter]bool, total)
	for n := range total {
		want[keyCounter{fmt.Sprintf("key-%d", n%keys), strconv.Itoa(n / keys)}] = true
	}

	// Two consumers of one subscription, both subscribed before the first send, ack every message
	// they receive.
	opts := QueueConsumerOptions{Topic: topic, Subscription: "e2e", InitialPosition: SubscriptionPositionEarliest}
	consumers := []*QueueConsumer[string]{subscribeStringQueue(ctx, t, c, opts), subscribeStringQueue(ctx, t, c, opts)}
	var (
		recvMu       sync.Mutex
		received     = make(map[keyCounter]int) // how many times each message was received
		missing      = total                    // the messages not received yet
		perConsumer  = make([]int, len(consumers))
		consumerErrs []error
		allReceived  = make(chan struct{})
		receivers    sync.WaitGroup
	)
	recvCtx, stopReceiving := context.WithCancel(ctx)
	defer stopReceiving()
	for i, q := range consumers {
		receivers.Add(1)
		go func() {
			defer receivers.Done()
			for {
				m, err := q.Receive(recvCtx)
				if err != nil {
					if recvCtx.Err() == nil {
						recvMu.Lock()
						consumerErrs = append(consumerErrs, fmt.Errorf("consumer %d: receive: %w", i, err))
						recvMu.Unlock()
					}
					return
				}
				v, err := m.Value()
				if err == nil {
					err = q.Ack(ctx, m.ID())
				}
				kc := keyCounter{m.Key(), v}
				recvMu.Lock()
				if err != nil {
					consumerErrs = append(consumerErrs, fmt.Errorf("consumer %d: %w", i, err))
				}
				received[kc]++
				perConsumer[i]++
				if received[kc] == 1 && want[kc] {
					if missing--; missing == 0 {
						close(allReceived)
					}
				}
				recvMu.Unlock()
			}
		}()
	}

	// The producer batches, which is the default.
	p := newStringProducer(ctx, t, c, topic)
	var (
		sendMu     sync.Mutex
		sendErrs   []error
		perSegment = make(map[int64]int) // messages published, by segment
		submitted  atomic.Int64
		completed  atomic.Int64
		third      = make(chan struct{})
		twoThirds  = make(chan struct{})
		allSent    = make(chan struct{})
		split      = make(chan struct{}) // closed once the split is done
		merged     = make(chan struct{}) // closed once the merge is done
	)
	cb := func(id MessageID, _ *ProducerMessage[string], err error) {
		sendMu.Lock()
		if err != nil {
			sendErrs = append(sendErrs, err)
		} else {
			perSegment[id.segment()]++
		}
		sendMu.Unlock()
		switch completed.Add(1) {
		case total / 3:
			close(third)
		case 2 * total / 3:
			close(twoThirds)
		case total:
			close(allSent)
		}
	}
	// Each sender owns keys/senders keys and sends, round after round, the next counter of each of
	// them, without waiting for the acknowledgements. The rounds are paced so that the split and
	// the merge, which start after a third and two thirds of the sends, happen while the senders
	// go on sending. The senders wait for the split before the second half of the rounds, and for
	// the merge before the last sixth, so that the parent, the children and the merged segment all
	// get messages however long the split and the merge take.
	const rounds = (total + keys - 1) / keys
	waitFor := func(ch <-chan struct{}) bool {
		select {
		case <-ch:
			return true
		case <-ctx.Done():
			return false
		}
	}
	start := time.Now()
	for g := range senders {
		go func() {
			for r := range rounds {
				if (r >= rounds/2 && !waitFor(split)) || (r >= rounds*5/6 && !waitFor(merged)) {
					return
				}
				for k := g; k < keys && r*keys+k < total; k += senders {
					m := &ProducerMessage[string]{Key: fmt.Sprintf("key-%d", k), Value: strconv.Itoa(r)}
					p.SendAsync(ctx, m, cb)
					submitted.Add(1)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
	}

	await := func(ch <-chan struct{}, msg string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			require.FailNow(t, msg, "%d of %d sends completed", completed.Load(), total)
		}
	}
	await(third, "a third of the sends did not complete")
	t.Logf("splitting segment %d: %d sends submitted, %d completed", parent, submitted.Load(), completed.Load())
	splitStart := time.Now()
	splitSegment(t, topic, parent)
	t.Logf("split took %v: %d sends submitted, %d completed", time.Since(splitStart), submitted.Load(), completed.Load())
	children := scalableMetadata(t, topic).active()
	require.Len(t, children, 2)
	close(split)
	await(twoThirds, "two thirds of the sends did not complete")
	t.Logf("merging segments %d and %d: %d sends submitted, %d completed",
		children[0].SegmentID, children[1].SegmentID, submitted.Load(), completed.Load())
	mergeStart := time.Now()
	mergeSegments(t, topic, children[0].SegmentID, children[1].SegmentID)
	t.Logf("merge took %v: %d sends submitted, %d completed", time.Since(mergeStart), submitted.Load(), completed.Load())
	close(merged)
	await(allSent, "the sends did not all complete")

	sendMu.Lock()
	errs, counts := slices.Clone(sendErrs), maps.Clone(perSegment)
	sendMu.Unlock()
	require.Empty(t, errs, "no send fails across the split and the merge")
	final := scalableMetadata(t, topic).active()
	require.Len(t, final, 1, "the children merged into one segment")
	mergedID := final[0].SegmentID
	t.Logf("messages per segment: %v", counts)
	assert.Positive(t, counts[parent], "messages were published to the parent")
	assert.Positive(t, counts[children[0].SegmentID]+counts[children[1].SegmentID],
		"messages were published to the children")
	assert.Positive(t, counts[mergedID], "messages were published to the merged segment")
	assert.Equal(t, total,
		counts[parent]+counts[children[0].SegmentID]+counts[children[1].SegmentID]+counts[mergedID],
		"every message went to the parent, a child or the merged segment")

	select {
	case <-allReceived:
	case <-ctx.Done():
		recvMu.Lock()
		n, failures := missing, slices.Clone(consumerErrs)
		recvMu.Unlock()
		require.FailNow(t, "not every message was received", "%d of %d missing; consumer errors: %v", n, total, failures)
	}
	stopReceiving()
	receivers.Wait()
	t.Logf("produced and consumed %d messages in %v", total, time.Since(start))

	// The receivers have ended.
	assert.Empty(t, consumerErrs, "no error surfaced to either consumer")
	assert.Len(t, received, total, "only the messages sent were received")
	redelivered := 0
	for _, n := range received {
		redelivered += n - 1
	}
	t.Logf("messages received by each consumer: %v, %d of them again", perConsumer, redelivered)
	for i, n := range perConsumer {
		assert.Positive(t, n, "consumer %d received some of the messages", i)
	}

	// Closing the consumers sends their grouped acks: the subscription has no backlog left on any
	// segment.
	for _, q := range consumers {
		require.NoError(t, q.Close())
	}
	backlog := subscriptionBacklog(t, topic, opts.Subscription)
	for deadline := time.Now().Add(10 * time.Second); backlog > 0 && time.Now().Before(deadline); {
		time.Sleep(100 * time.Millisecond)
		backlog = subscriptionBacklog(t, topic, opts.Subscription)
	}
	assert.Zero(t, backlog, "every message received was acked")
}
