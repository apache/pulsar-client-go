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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The broker cannot be restarted in CI, where it runs in the test container. These tests force the
// client paths that a restart takes instead: closing the client's pooled connection makes the
// controller session register again and every producer and consumer on it reconnect, and unloading
// a namespace closes every topic of the namespace, the segments of its scalable topics included, on
// the broker side.

// unloadTestNamespace is the namespace of the tests that unload it, which no other test uses.
const unloadTestNamespace = "public/v5-unload"

// backgroundSends sends messages with SendAsync on its own goroutine, so that the sends go on
// while the test acts.
type backgroundSends struct {
	reached chan struct{} // closed once the given number of sends has been issued, or sending ended early
	done    chan struct{} // closed once every send issued has completed

	mu   sync.Mutex
	errs []error // the failures of the sends
}

// sendInBackground sends msgs in order with SendAsync, with at most window sends awaiting the
// broker at a time, so that they spread over a while. It closes reached once at sends have been
// issued. Sending stops early when ctx ends.
func sendInBackground(ctx context.Context, p *Producer[string], msgs []*ProducerMessage[string],
	window, at int) *backgroundSends {
	b := &backgroundSends{reached: make(chan struct{}), done: make(chan struct{})}
	signal := sync.OnceFunc(func() { close(b.reached) })
	go func() {
		defer close(b.done)
		defer signal() // a sender that stops early does not hold the test up
		slots := make(chan struct{}, window)
		var pending sync.WaitGroup
		defer pending.Wait()
		for n, m := range msgs {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				b.fail(fmt.Errorf("sending %q: %w", m.Value, ctx.Err()))
				return
			}
			pending.Add(1)
			p.SendAsync(ctx, m, func(_ MessageID, m *ProducerMessage[string], err error) {
				defer pending.Done()
				if err != nil {
					b.fail(fmt.Errorf("sending %q: %w", m.Value, err))
				}
				<-slots
			})
			if n+1 == at {
				signal()
			}
		}
	}()
	return b
}

func (b *backgroundSends) fail(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.errs = append(b.errs, err)
}

// failures returns the failures of the sends so far.
func (b *backgroundSends) failures() []error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.errs)
}

// awaitSignal waits until ch is closed. It fails the test once ctx ends.
func awaitSignal(ctx context.Context, t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		require.FailNow(t, msg)
	}
}

// appliedAssignment returns the assignment that s applied last, or nil while s has a newer one to
// apply.
func appliedAssignment[T any](s *StreamConsumer[T]) *assignment {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a := s.latest.Load(); s.applied == a {
		return a
	}
	return nil
}

// streamIncarnations returns the incarnation of each segment that s has attached with a working
// consumer, which changes whenever s subscribes to the segment again.
func streamIncarnations[T any](s *StreamConsumer[T]) map[int64]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	incarnations := make(map[int64]uint64, len(s.segs))
	for id := range s.segs {
		if sc := s.segmentLocked(id); sc != nil {
			incarnations[id] = sc.incarnation
		}
	}
	return incarnations
}

// consumeQueue receives from q on its own goroutine until the test ends. It records each message,
// then acknowledges it, and records the failures.
func (l *receiveLog) consumeQueue(t *testing.T, q *QueueConsumer[string]) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			m, err := q.Receive(ctx)
			if err != nil {
				if ctx.Err() == nil {
					l.record(q.Name(), nil, fmt.Errorf("receive: %w", err))
				}
				return
			}
			l.record(q.Name(), []*Message[string]{m}, nil)
			if err := q.Ack(ctx, m.ID()); err != nil && ctx.Err() == nil {
				l.record(q.Name(), nil, fmt.Errorf("ack: %w", err))
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func TestStreamConsumerSurvivesControllerConnectionLoss(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	// The connection is pooled: closing it also makes the producer, which shares it, send again the
	// messages that the broker had not confirmed. Deduplication drops those that it had stored.
	ensureDedupNamespace(t)
	topic := newTopicNameIn(t, dedupNamespace, "stream-cnx-loss")
	createScalableTopic(t, topic, 2)
	segs := activeSegmentIDs(t, topic)

	s := subscribeStringStream(ctx, t, c, StreamConsumerOptions{
		Topic: topic, Subscription: "cnx-loss", InitialPosition: SubscriptionPositionEarliest,
	})
	awaitStreamModes(t, s, owned(segs...))
	initial, attached := appliedAssignment(s), streamIncarnations(s)
	require.NotNil(t, initial)
	session, ok := s.session.(*assignmentSession)
	require.True(t, ok, "the session is %T", s.session)
	lost := session.connection()
	require.NotNil(t, lost, "the session is registered")

	l := newReceiveLog()
	stop := l.consume(t, s)
	p := newStringProducer(ctx, t, c, topic)
	msgs := keyedMessages(20, 0, 10)
	sends := sendInBackground(ctx, p, msgs, 20, len(msgs)/2)
	awaitSignal(ctx, t, sends.reached, "half of the messages were not sent")
	// Closing the pooled connection also makes the consumers of the segments, and the producer,
	// reconnect.
	lost.Close()
	awaitSignal(ctx, t, sends.done, "the sends did not all complete")
	require.Empty(t, sends.failures(), "no send fails across the connection loss")

	want := messageValues(msgs)
	l.awaitReceived(ctx, t, "", want, "every message is received")

	// The session registers again under the same name within the controller's grace period, which
	// returns the same assignment: the consumer keeps its segments, without subscribing to them
	// again, and receives the new messages of every key.
	var again *assignment
	require.Eventually(t, func() bool {
		again = appliedAssignment(s)
		return again != nil && again != initial
	}, 10*time.Second, 10*time.Millisecond, "the session registers again, and the consumer applies its assignment")
	require.Equal(t, *initial, *again, "the controller returns the same assignment")
	cnx := session.connection()
	require.NotNil(t, cnx, "the session is registered")
	require.NotSame(t, lost, cnx, "the session registers on a new connection")
	awaitStreamModes(t, s, owned(segs...))
	require.Equal(t, attached, streamIncarnations(s), "no segment is subscribed again")
	more := produceKeyedFrom(t, p, 20, 10, 11)
	l.awaitReceived(ctx, t, s.Name(), more, "the consumer receives the new messages of every key")
	stop()

	order, _, _, errs := l.snapshot()
	require.Empty(t, errs, "no error surfaced")
	require.ElementsMatch(t, slices.Concat(want, more), order, "every message is received once")
	requireKeyOrder(t, order)
}

func TestNamespaceUnloadDuringProduceAndConsume(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	ensureNamespace(t, unloadTestNamespace)
	topic := newTopicNameIn(t, unloadTestNamespace, "unload")
	createScalableTopic(t, topic, 2)
	segs := activeSegmentIDs(t, topic)

	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic: topic, Subscription: "q", InitialPosition: SubscriptionPositionEarliest,
	})
	s := subscribeStringStream(ctx, t, c, StreamConsumerOptions{
		Topic: topic, Subscription: "s", InitialPosition: SubscriptionPositionEarliest,
	})
	awaitStreamModes(t, s, owned(segs...))
	queued, streamed := newReceiveLog(), newReceiveLog()
	queued.consumeQueue(t, q)
	stop := streamed.consume(t, s)

	p := newStringProducer(ctx, t, c, topic)
	msgs := keyedMessages(20, 0, 50)
	sends := sendInBackground(ctx, p, msgs, 20, 300)
	awaitSignal(ctx, t, sends.reached, "300 messages were not sent")
	unloadNamespace(t, unloadTestNamespace)
	awaitSignal(ctx, t, sends.done, "the sends did not all complete")
	require.Empty(t, sends.failures(), "no send fails across the unload")

	want := messageValues(msgs)
	queued.awaitReceived(ctx, t, "", want, "the queue consumer receives every message")
	streamed.awaitReceived(ctx, t, "", want, "the stream consumer receives every message")
	stop()

	_, _, _, errs := queued.snapshot()
	require.Empty(t, errs, "no error surfaced on the queue consumer")
	order, _, _, errs := streamed.snapshot()
	require.Empty(t, errs, "no error surfaced on the stream consumer")
	requireKeyOrder(t, firstOccurrences(order))
}
