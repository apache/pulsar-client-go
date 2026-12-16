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
	"sync"
	"testing"
	"time"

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

// awaitRouterCloseSignalsDrained waits until neither router has a pending close
// signal anymore, i.e. each router's run() goroutine has consumed the signal it
// was sent, if one was sent at all.
func awaitRouterCloseSignalsDrained(t *testing.T, dlq *dlqRouter, rlq *retryRouter) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(dlq.closeCh) > 0 || len(rlq.closeCh) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("routers did not drain their close signal: dlq=%d rlq=%d",
				len(dlq.closeCh), len(rlq.closeCh))
		}
		time.Sleep(time.Millisecond)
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
	awaitRouterCloseSignalsDrained(t, dlq, rlq)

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
			awaitRouterStopped(t, "DLQ", dlq.closeCh)
			awaitRouterStopped(t, "retry", rlq.closeCh)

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

// awaitRouterStopped waits until the router's run goroutine has taken the close
// signal, after which it never reads the router's message channel again.
func awaitRouterStopped(t *testing.T, name string, closeCh chan interface{}) {
	t.Helper()
	require.Eventually(t, func() bool { return len(closeCh) == 0 }, 5*time.Second, time.Millisecond,
		"%s router did not stop", name)
}
