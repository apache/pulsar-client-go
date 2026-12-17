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

package pulsar

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/backoff"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	plog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOriginMessageIDPropertyConstants(t *testing.T) {
	assert.Equal(t, "ORIGIN_MESSAGE_ID", PropertyOriginMessageID)
	// SysPropertyOriginMessageID is deprecated but keeps its legacy value, because
	// older clients still look the origin id up under this key.
	assert.Equal(t, "ORIGIN_MESSAGE_IDY_TIME", SysPropertyOriginMessageID)
}

func TestReconsumeLaterWritesStandardAndLegacyOriginMessageID(t *testing.T) {
	rlq := &retryRouter{messageCh: make(chan RetryMessage, 1)}
	c := &consumer{
		topic: "persistent://public/default/origin-id",
		dlq:   &dlqRouter{policy: &DLQPolicy{MaxDeliveries: 3}, messageCh: make(chan ConsumerMessage, 1)},
		rlq:   rlq,
		log:   plog.DefaultNopLogger(),
	}
	c.consumers.Store([]*partitionConsumer{{}})

	msgID := newTrackingMessageID(10, 20, -1, 0, 0, nil)
	c.ReconsumeLater(&message{
		topic:      "persistent://public/default/origin-id",
		msgID:      msgID,
		properties: map[string]string{},
	}, time.Second)

	var rm RetryMessage
	select {
	case rm = <-rlq.Chan():
	default:
		require.FailNow(t, "ReconsumeLater did not route the message to the retry letter topic")
	}

	props := rm.producerMsg.Properties
	assert.Equal(t, msgID.messageID.String(), props[PropertyOriginMessageID])
	// older clients read the legacy key, so it must still be written
	assert.Equal(t, msgID.messageID.String(), props["ORIGIN_MESSAGE_IDY_TIME"])
	assert.Equal(t, "1", props[SysPropertyReconsumeTimes])
}

// A message received with a binary key (partition_key_b64_encoded = true) must keep that flag
// when ReconsumeLater sends it to the retry letter topic or the dead letter topic.
func TestReconsumeLaterKeepsBase64EncodedKey(t *testing.T) {
	newConsumer := func(maxDeliveries uint32) *consumer {
		c := &consumer{
			topic: "persistent://public/default/b64-key",
			dlq: &dlqRouter{policy: &DLQPolicy{MaxDeliveries: maxDeliveries},
				messageCh: make(chan ConsumerMessage, 1)},
			rlq: &retryRouter{messageCh: make(chan RetryMessage, 1)},
			log: plog.DefaultNopLogger(),
			metrics: internal.NewMetricsProvider(4, map[string]string{}, prometheus.NewRegistry()).
				GetLeveledMetrics("persistent://public/default/b64-key"),
		}
		c.consumers.Store([]*partitionConsumer{{}})
		return c
	}
	newMessage := func() *message {
		return &message{
			topic:            "persistent://public/default/b64-key",
			msgID:            newTrackingMessageID(10, 20, -1, 0, 0, nil),
			key:              "AQID",
			keyBase64Encoded: true,
			properties:       map[string]string{},
		}
	}

	retryConsumer := newConsumer(3)
	retryConsumer.ReconsumeLater(newMessage(), time.Second)
	select {
	case rm := <-retryConsumer.rlq.Chan():
		assert.Equal(t, "AQID", rm.producerMsg.Key)
		assert.True(t, rm.producerMsg.keyBase64Encoded)
		assert.True(t, rm.consumerMsg.Message.(*message).keyBase64Encoded)
	default:
		require.FailNow(t, "ReconsumeLater did not route the message to the retry letter topic")
	}

	dlqConsumer := newConsumer(0)
	dlqConsumer.ReconsumeLater(newMessage(), time.Second)
	select {
	case cm := <-dlqConsumer.dlq.Chan():
		assert.Equal(t, "AQID", cm.Message.Key())
		assert.True(t, cm.Message.(*message).keyBase64Encoded)
	default:
		require.FailNow(t, "ReconsumeLater did not route the message to the dead letter topic")
	}
}

// fixedBackoff is a backoff.Policy with a constant delay, used to make the retry
// loop in getProducer cycle quickly and deterministically in tests.
type fixedBackoff struct {
	d time.Duration
}

func (b *fixedBackoff) Next() time.Duration       { return b.d }
func (b *fixedBackoff) IsMaxBackoffReached() bool { return false }
func (b *fixedBackoff) Reset()                    {}

// noopProducer is a Producer that does nothing. It is returned together with an
// error by failingProducerClient so that, if a fixed run() proceeds past
// getProducer, it never dereferences a nil producer.
type noopProducer struct{}

func (p *noopProducer) Topic() string { return "" }
func (p *noopProducer) Name() string  { return "" }

func (p *noopProducer) Send(_ context.Context, _ *ProducerMessage) (MessageID, error) {
	return nil, nil
}

func (p *noopProducer) SendAsync(_ context.Context, _ *ProducerMessage, _ func(MessageID, *ProducerMessage, error)) {
}

func (p *noopProducer) LastSequenceID() int64                { return -1 }
func (p *noopProducer) Flush() error                         { return nil }
func (p *noopProducer) FlushWithCtx(_ context.Context) error { return nil }
func (p *noopProducer) Close()                               {}

// failingProducerClient is a Client whose CreateProducer always fails. Every call
// is counted and its sequence number is published on attempts.
type failingProducerClient struct {
	calls    atomic.Int64
	attempts chan int64
}

func (c *failingProducerClient) CreateProducer(ProducerOptions) (Producer, error) {
	n := c.calls.Add(1)
	select {
	case c.attempts <- n:
	default:
	}
	// The retry loop in internal.Retry only inspects the error, so returning a
	// non-nil producer alongside the error does not change the retry behaviour.
	// It only ensures a fixed run() cannot dereference a nil producer.
	return &noopProducer{}, errors.New("broker unreachable")
}

func (c *failingProducerClient) Subscribe(ConsumerOptions) (Consumer, error) {
	return nil, errors.New("not implemented")
}
func (c *failingProducerClient) CreateReader(ReaderOptions) (Reader, error) {
	return nil, errors.New("not implemented")
}
func (c *failingProducerClient) CreateTableView(TableViewOptions) (TableView, error) {
	return nil, errors.New("not implemented")
}
func (c *failingProducerClient) TopicPartitions(string) ([]string, error) {
	return nil, errors.New("not implemented")
}
func (c *failingProducerClient) NewTransaction(time.Duration) (Transaction, error) {
	return nil, errors.New("not implemented")
}
func (c *failingProducerClient) Close() {}

// TestRetryRouterStopsRetryingProducerCreationAfterClose reproduces
// apache/pulsar-client-go#1723. When the retry producer cannot be created, run()
// blocks inside getProducer, which retries with a context that close() never
// cancels, so close() is dropped and the router keeps retrying forever. The router
// must stop creating producers once it has been closed.
func TestRetryRouterStopsRetryingProducerCreationAfterClose(t *testing.T) {
	client := &failingProducerClient{attempts: make(chan int64, 32)}
	policy := &DLQPolicy{
		MaxDeliveries:    3,
		RetryLetterTopic: "persistent://public/default/retry-topic",
	}
	// A constant 500ms backoff makes the retry loop cycle predictably.
	backOff := func() backoff.Policy { return &fixedBackoff{d: 500 * time.Millisecond} }

	rlq, err := newRetryRouter(client, policy, true, backOff, plog.DefaultNopLogger())
	require.NoError(t, err)

	// Hand a message to the router so that run() enters getProducer.
	rlq.messageCh <- RetryMessage{consumerMsg: ConsumerMessage{Message: &message{msgID: newMessageID(1, 2, 0, 0, 0)}}}

	// Wait until the router has actually started trying to create the producer.
	select {
	case n := <-client.attempts:
		require.Equal(t, int64(1), n, "expected the first CreateProducer attempt")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "router never tried to create the retry producer")
	}

	// Close the router while getProducer is still retrying producer creation.
	rlq.close()

	// Expected behaviour: close() stops the router, so CreateProducer must not be
	// called again. Bug (apache/pulsar-client-go#1723): run() is stuck inside
	// getProducer, whose retry uses context.Background() that close() never
	// cancels, so the loop keeps calling CreateProducer after close().
	select {
	case n := <-client.attempts:
		t.Errorf("retry router kept creating the producer after close (attempt %d): close() did not stop getProducer", n)
	case <-time.After(2 * time.Second):
		// No further attempts: the router stopped as expected.
	}
}

// TestRetryRouterDoesNotCreateProducerAfterClose verifies that a router that was closed
// before it reached the producer creation does not start a creation for the message
// it is holding.
func TestRetryRouterDoesNotCreateProducerAfterClose(t *testing.T) {
	client := &failingProducerClient{attempts: make(chan int64, 32)}
	policy := &DLQPolicy{
		MaxDeliveries:    3,
		RetryLetterTopic: "persistent://public/default/retry-topic",
	}
	backOff := func() backoff.Policy { return &fixedBackoff{d: 500 * time.Millisecond} }

	rlq, err := newRetryRouter(client, policy, true, backOff, plog.DefaultNopLogger())
	require.NoError(t, err)
	rlq.close()

	require.Nil(t, rlq.getProducer())
	require.Zero(t, client.calls.Load(), "the retry router created a producer after it was closed")
}

// sharedRouterTestSend records one message a sharedRouterTestProducer accepted,
// together with the topic its producer was created for.
type sharedRouterTestSend struct {
	topic   string
	message ProducerMessage
}

// sharedRouterTestClient is a Client that hands out producers recording everything
// sent to them, so tests can observe the DLQ and retry routers without a broker.
type sharedRouterTestClient struct {
	Client
	mu   sync.Mutex
	sent []sharedRouterTestSend
}

func (c *sharedRouterTestClient) CreateProducer(options ProducerOptions) (Producer, error) {
	return &sharedRouterTestProducer{client: c, topic: options.Topic}, nil
}

// waitForSends blocks until exactly n messages were recorded and returns them.
func (c *sharedRouterTestClient) waitForSends(t *testing.T, n int) []sharedRouterTestSend {
	t.Helper()
	var got []sharedRouterTestSend
	require.Eventually(t, func() bool {
		c.mu.Lock()
		got = append([]sharedRouterTestSend(nil), c.sent...)
		c.mu.Unlock()
		return len(got) == n
	}, 10*time.Second, 10*time.Millisecond, "routers did not forward %d message(s)", n)
	return got
}

type sharedRouterTestProducer struct {
	Producer
	client *sharedRouterTestClient
	topic  string
}

func (p *sharedRouterTestProducer) SendAsync(_ context.Context, msg *ProducerMessage,
	_ func(MessageID, *ProducerMessage, error)) {
	p.client.mu.Lock()
	p.client.sent = append(p.client.sent, sharedRouterTestSend{topic: p.topic, message: *msg})
	p.client.mu.Unlock()
	// The callback is deliberately not invoked: acking or nacking the original
	// message would need a full consumer fixture and is not part of the routing
	// behavior under test.
}

func (p *sharedRouterTestProducer) Close() {}

// newSharedRouterTestInternalConsumer builds a *consumer the way subscriber() in
// consumer_regex.go builds the internal consumers of a multi-topic or regex
// consumer: with disableForceTopicCreation set, sharing the routers it is given.
func newSharedRouterTestInternalConsumer(client *client, dlq *dlqRouter, rlq *retryRouter,
	topic string) *consumer {
	return &consumer{
		topic:                     topic,
		client:                    client,
		disableForceTopicCreation: true,
		closeCh:                   make(chan struct{}),
		errorCh:                   make(chan error),
		dlq:                       dlq,
		rlq:                       rlq,
		stopDiscovery:             func() {},
		log:                       plog.DefaultNopLogger(),
		metrics: internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()).
			GetLeveledMetrics(topic),
	}
}

// TestReconsumeLaterStillRoutesAfterSiblingInternalConsumerCloses checks that a
// multi-topic or regex consumer, which shares one dlqRouter and one retryRouter
// across all its internal consumers, keeps retry and dead-letter routing working
// for the internal consumers that are still open when one of them is closed
// (regex auto-discovery dropping a topic, a partition consumer giving up
// reconnecting). See https://github.com/apache/pulsar-client-go/issues/1698.
func TestReconsumeLaterStillRoutesAfterSiblingInternalConsumerCloses(t *testing.T) {
	routerClient := &sharedRouterTestClient{}
	policy := &DLQPolicy{
		MaxDeliveries:    3,
		DeadLetterTopic:  "persistent://public/default/sibling-DLQ",
		RetryLetterTopic: "persistent://public/default/sibling-RETRY",
	}
	dlq, err := newDlqRouter(routerClient, policy, "persistent://public/default/sibling",
		"sibling-sub", "sibling-consumer", nil, plog.DefaultNopLogger())
	require.NoError(t, err)
	rlq, err := newRetryRouter(routerClient, policy, true, nil, plog.DefaultNopLogger())
	require.NoError(t, err)
	t.Cleanup(func() {
		dlq.close()
		rlq.close()
	})

	implClient := &client{handlers: internal.NewClientHandlers()}
	closing := newSharedRouterTestInternalConsumer(implClient, dlq, rlq,
		"persistent://public/default/topic-a")
	open := newSharedRouterTestInternalConsumer(implClient, dlq, rlq,
		"persistent://public/default/topic-b")
	// one partition consumer so messageID lookups succeed, as in real internal consumers
	open.consumers.Store([]*partitionConsumer{{}})

	// Closing one internal consumer must not stop the routers shared with its
	// still-open siblings.
	closing.Close()
	require.NoError(t, dlq.ctx.Err(), "closing a sibling internal consumer stopped the shared DLQ router")
	require.NoError(t, rlq.ctx.Err(), "closing a sibling internal consumer stopped the shared retry router")

	// Retry path: a message of a topic that is still subscribed must still be
	// routable; the call must not block.
	done := make(chan struct{})
	go func() {
		open.ReconsumeLater(&message{
			topic:      open.topic,
			msgID:      newTrackingMessageID(1, 1, -1, 0, 0, nil),
			properties: map[string]string{},
		}, time.Second)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("ReconsumeLater blocked after a sibling internal consumer was closed")
	}

	// DLQ path: messages past MaxDeliveries must still be routable as well.
	done = make(chan struct{})
	go func() {
		open.ReconsumeLater(&message{
			topic: open.topic,
			msgID: newTrackingMessageID(2, 1, -1, 0, 0, nil),
			properties: map[string]string{
				SysPropertyReconsumeTimes: "5",
			},
		}, time.Second)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("ReconsumeLater to the DLQ blocked after a sibling internal consumer was closed")
	}

	sends := routerClient.waitForSends(t, 2)
	topics := make([]string, 0, len(sends))
	for _, s := range sends {
		topics = append(topics, s.topic)
	}
	assert.ElementsMatch(t, []string{policy.RetryLetterTopic, policy.DeadLetterTopic}, topics)
}

// ReconsumeLater after Close must return: the retry and DLQ routers stop
// reading their channels once the consumer is closed.
// See https://github.com/apache/pulsar-client-go/issues/1686.
func TestReconsumeLaterOnClosedConsumerDoesNotBlock(t *testing.T) {
	tests := []struct {
		name  string
		props map[string]string
	}{
		{name: "retry letter topic", props: map[string]string{}},
		// RECONSUMETIMES is incremented to 4, which exceeds MaxDeliveries.
		{name: "dead letter topic", props: map[string]string{SysPropertyReconsumeTimes: "3"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseline := countRouterGoroutines()
			testClient := &client{
				handlers: internal.NewClientHandlers(),
				log:      plog.DefaultNopLogger(),
			}
			policy := &DLQPolicy{
				MaxDeliveries:    3,
				DeadLetterTopic:  "persistent://public/default/test-dlq",
				RetryLetterTopic: "persistent://public/default/test-retry",
			}
			dlq, err := newDlqRouter(testClient, policy, "persistent://public/default/test", "sub",
				"test-consumer", nil, plog.DefaultNopLogger())
			require.NoError(t, err)
			rlq, err := newRetryRouter(testClient, policy, true, nil, plog.DefaultNopLogger())
			require.NoError(t, err)

			c := &consumer{
				topic:         "persistent://public/default/test",
				client:        testClient,
				options:       ConsumerOptions{Interceptors: defaultConsumerInterceptors},
				closeCh:       make(chan struct{}),
				dlq:           dlq,
				rlq:           rlq,
				log:           plog.DefaultNopLogger(),
				metrics:       newTestMetrics(),
				stopDiscovery: func() {},
			}
			// Close skips a partition consumer in the initial state, and messageID
			// still resolves the message through it after the consumer is closed.
			c.consumers.Store([]*partitionConsumer{{}})

			c.Close()
			// Wait until both routers have stopped, so that nothing reads their
			// channels any more.
			awaitRouterStopped(t, baseline)

			done := make(chan struct{})
			go func() {
				defer close(done)
				c.ReconsumeLater(&message{
					topic:      "persistent://public/default/test",
					payLoad:    []byte("hello"),
					properties: tt.props,
					msgID:      newTrackingMessageID(10, 20, -1, 0, 0, nil),
				}, time.Second)
			}()

			select {
			case <-done:
			case <-time.After(10 * time.Second):
				require.FailNow(t, "ReconsumeLater on a closed consumer did not return")
			}
		})
	}
}

// countRouterGoroutines returns the number of running DLQ and retry router run loops.
func countRouterGoroutines() int {
	buf := make([]byte, 4<<20)
	n := runtime.Stack(buf, true)
	count := 0
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, "(*dlqRouter).run") || strings.Contains(g, "(*retryRouter).run") {
			count++
		}
	}
	return count
}

// awaitRouterStopped waits until the router run loops are back to the baseline taken
// before they were created, after which they never read the routers' message
// channels again.
func awaitRouterStopped(t *testing.T, baseline int) {
	t.Helper()
	require.Eventually(t, func() bool { return countRouterGoroutines() <= baseline }, 5*time.Second,
		time.Millisecond, "the DLQ and retry routers did not stop")
}
