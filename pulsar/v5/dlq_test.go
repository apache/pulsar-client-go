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
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// TestDLQForwarderCloseDoesNotWaitForAbandonedSend builds the forwarder on a real Producer whose
// segment send never completes. A forward that ctx abandoned must not make close wait for the
// send, which a flush would do for the client's operation timeout.
func TestDLQForwarderCloseDoesNotWaitForAbandonedSend(t *testing.T) {
	const operationTimeout = 20 * time.Second
	nop := log.DefaultNopLogger()
	c := &Client{
		internals: &v5bridge.ClientInternals{
			MemLimit:         internal.NewMemoryLimitController(1<<30, 0),
			OperationTimeout: operationTimeout,
			Logger:           nop,
		},
		children: make(map[child]struct{}),
	}
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true }
	p := &Producer[[]byte]{client: c, schema: BytesSchema(), initialSequenceID: -1, log: nop}
	p.dispatch = newDispatcher(&p.router, fs.create, producerDispatcherConfig(p.opts, operationTimeout, nop))
	p.watch = newDagWatch(dagWatchDeps{logger: nop}, "topic://public/default/dlq", true, p.dispatch.applyLayout)
	p.dispatch.applyLayout(dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	require.NoError(t, c.addChild(p))
	t.Cleanup(func() { _ = p.Close() })

	f := newDLQForwarder(c, DeadLetterPolicy{Topic: "dlq"}, "src", "sub")
	f.producer = p
	ctx, cancel := context.WithCancel(context.Background())
	forwarded := make(chan error, 1)
	go func() {
		forwarded <- f.forward(ctx, &fakeV4Message{payload: []byte("poison")}, newMessageID(1, nil))
	}()
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		5*time.Second, time.Millisecond, "the send reaches the segment and stays there")
	cancel()
	require.ErrorIs(t, <-forwarded, context.Canceled)

	start := time.Now()
	f.close()
	assert.Less(t, time.Since(start), 2*time.Second, "close does not wait for the abandoned send")
	f.close()
}

func TestDefaultDLQTopic(t *testing.T) {
	for topic, want := range map[string]string{
		"topic://public/default/orders":             "topic://public/default/orders-DLQ",
		"topic://acme/billing/orders":               "topic://acme/billing/orders-DLQ",
		"persistent://public/default/orders":        "topic://public/default/orders-DLQ",
		"non-persistent://acme/billing/orders":      "topic://acme/billing/orders-DLQ",
		"persistent://acme/cluster/billing/x":       "topic://acme/billing/x-DLQ", // a name with a cluster
		"orders":                                    "topic://public/default/orders-DLQ",
		"acme/billing/orders":                       "topic://acme/billing/orders-DLQ",
		"segment://acme/billing/orders/0000-7fff-1": "topic://acme/billing/orders-DLQ",
	} {
		got, err := defaultDLQTopic(topic)
		require.NoError(t, err, topic)
		assert.Equal(t, want, got, topic)
	}

	for _, bad := range []string{"", "topic://", "a/b", "ftp://public/default/orders", "persistent://public/default/"} {
		_, err := defaultDLQTopic(bad)
		var e *Error
		require.ErrorAs(t, err, &e, bad)
		assert.Equal(t, CategoryInvalidConfiguration, e.Category, bad)
	}
}

func TestShouldForward(t *testing.T) {
	f := newDLQForwarder(nil, DeadLetterPolicy{MaxRedeliveries: 2, Topic: "t"}, "src", "sub")
	assert.False(t, f.shouldForward(0))
	assert.False(t, f.shouldForward(2))
	assert.True(t, f.shouldForward(3))
}

func TestDLQForwardBuildsMessage(t *testing.T) {
	f := newDLQForwarder(nil, DeadLetterPolicy{Topic: "dlq"}, "topic://public/default/src", "sub")
	var got *ProducerMessage[[]byte]
	f.send = func(_ context.Context, m *ProducerMessage[[]byte]) error {
		got = m
		return nil
	}
	src := &fakeV4Message{payload: []byte("payload"), key: "k"}
	id := newMessageID(4, pulsar.NewMessageID(1, 2, -1, 0))
	require.NoError(t, f.forward(context.Background(), src, id))

	assert.Equal(t, []byte("payload"), got.Value)
	assert.Equal(t, "k", got.Key)
	assert.Equal(t, time.Unix(50, 0), got.EventTime)
	assert.Equal(t, map[string]string{
		"a":                 "b",
		"REAL_TOPIC":        "topic://public/default/src",
		"REAL_SUBSCRIPTION": "sub",
		"ORIGIN_MESSAGE_ID": id.String(),
	}, got.Properties)
	assert.Equal(t, map[string]string{"a": "b"}, src.Properties(), "the source properties are not changed")

	require.NoError(t, f.forward(context.Background(), &fakeV4Message{epochEvent: true}, id))
	assert.True(t, got.EventTime.IsZero(), "an unset event time is not copied")
}

func TestDLQForwardKeepsBase64EncodedKeyFlag(t *testing.T) {
	src := &fakeV4Message{payload: []byte("payload"), key: "k"}
	hook := v5bridge.KeyBase64Encoded
	t.Cleanup(func() { v5bridge.KeyBase64Encoded = hook })
	// Only a message that a v4 consumer received can carry the flag; stand in for the bridge.
	flagged := false
	v5bridge.KeyBase64Encoded = func(msg any) bool { return msg == src && flagged }

	f := newDLQForwarder(nil, DeadLetterPolicy{Topic: "dlq"}, "topic://public/default/src", "sub")
	var got *ProducerMessage[[]byte]
	f.send = func(_ context.Context, m *ProducerMessage[[]byte]) error {
		got = m
		return nil
	}
	id := newMessageID(4, pulsar.NewMessageID(1, 2, -1, 0))

	require.NoError(t, f.forward(context.Background(), src, id))
	assert.False(t, got.keyBase64Encoded, "a plain key stays plain")

	flagged = true
	require.NoError(t, f.forward(context.Background(), src, id))
	assert.Equal(t, "k", got.Key)
	assert.True(t, got.keyBase64Encoded, "the key of the forwarded message keeps its binary-key flag")
}

func TestDLQForwarderCreationFailureIsNotCached(t *testing.T) {
	f := newDLQForwarder(nil, DeadLetterPolicy{Topic: "dlq"}, "src", "sub") // a nil client fails the creation
	for range 2 {
		p, err := f.getProducer(context.Background())
		require.Error(t, err)
		assert.Nil(t, p)
	}
	f.close()
	f.close()
	_, err := f.getProducer(context.Background())
	assert.ErrorIs(t, err, ErrAlreadyClosed)
}

// startDLQQueueConsumer starts a consumer of segment 1 whose dead-letter forwards go to send.
func startDLQQueueConsumer(t *testing.T, maxRedeliveries uint32, fr *fakeReceivers,
	send func(context.Context, *ProducerMessage[[]byte]) error) *QueueConsumer[string] {
	t.Helper()
	c := newFakeQueueClient()
	q := newQueueConsumer(c, StringSchema(), QueueConsumerOptions{
		Topic: queueTestTopic, Subscription: "sub", DeadLetter: &DeadLetterPolicy{MaxRedeliveries: maxRedeliveries},
	}, fr.subscribe)
	q.dlq = newDLQForwarder(c, DeadLetterPolicy{MaxRedeliveries: maxRedeliveries, Topic: "dlq"}, queueTestTopic, "sub")
	q.dlq.send = send
	require.NoError(t, q.start(testContext(t), queueLayout(1, []int64{1}, nil)))
	t.Cleanup(func() { _ = q.Close() })
	return q
}

// expectNothing fails the test if the consumer delivers a message within a short time.
func expectNothing(t *testing.T, q *QueueConsumer[string]) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	m, err := q.Receive(ctx)
	assert.Nil(t, m)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestQueueConsumerForwardsExhaustedMessage(t *testing.T) {
	fr := newFakeReceivers()
	forwarded := make(chan *ProducerMessage[[]byte], 1)
	// The fake messages report a redelivery count of 3.
	q := startDLQQueueConsumer(t, 2, fr, func(_ context.Context, m *ProducerMessage[[]byte]) error {
		forwarded <- m
		return nil
	})
	id := pulsar.NewMessageID(1, 1, -1, 0)
	fr.receiver(1).deliver(id, "poison")

	select {
	case m := <-forwarded:
		assert.Equal(t, []byte("poison"), m.Value)
	case <-time.After(queueTestWait):
		t.Fatal("the message was not forwarded")
	}
	require.Eventually(t, func() bool { return len(fr.receiver(1).acked()) == 1 }, queueTestWait, 10*time.Millisecond)
	assert.Equal(t, []pulsar.MessageID{id}, fr.receiver(1).acked())
	assert.Empty(t, fr.receiver(1).nacked())
	expectNothing(t, q)
}

func TestQueueConsumerNacksWhenForwardFails(t *testing.T) {
	fr := newFakeReceivers()
	q := startDLQQueueConsumer(t, 2, fr, func(context.Context, *ProducerMessage[[]byte]) error {
		return errors.New("dlq down")
	})
	id := pulsar.NewMessageID(1, 1, -1, 0)
	fr.receiver(1).deliver(id, "poison")

	require.Eventually(t, func() bool { return len(fr.receiver(1).nacked()) == 1 }, queueTestWait, 10*time.Millisecond)
	assert.Equal(t, []pulsar.MessageID{id}, fr.receiver(1).nacked())
	assert.Empty(t, fr.receiver(1).acked(), "a message that is not forwarded is never acknowledged")
	expectNothing(t, q)
}

func TestQueueConsumerDeliversMessageUnderTheMaximum(t *testing.T) {
	fr := newFakeReceivers()
	q := startDLQQueueConsumer(t, 3, fr, func(context.Context, *ProducerMessage[[]byte]) error {
		return errors.New("must not forward")
	})
	fr.receiver(1).deliver(pulsar.NewMessageID(1, 1, -1, 0), "fine")

	ctx, cancel := context.WithTimeout(context.Background(), queueTestWait)
	defer cancel()
	m, err := q.Receive(ctx)
	require.NoError(t, err)
	v, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, "fine", v)
	assert.Empty(t, fr.receiver(1).nacked())
}

func TestQueueConsumerCloseCancelsForward(t *testing.T) {
	fr := newFakeReceivers()
	inSend := make(chan struct{})
	var once sync.Once
	q := startDLQQueueConsumer(t, 2, fr, func(ctx context.Context, _ *ProducerMessage[[]byte]) error {
		once.Do(func() { close(inSend) })
		<-ctx.Done()
		return ctx.Err()
	})
	fr.receiver(1).deliver(pulsar.NewMessageID(1, 1, -1, 0), "poison")
	<-inSend

	closed := make(chan struct{})
	go func() {
		_ = q.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(queueTestWait):
		t.Fatal("Close waited for the forward")
	}
	assert.Empty(t, fr.receiver(1).acked())
	assert.Empty(t, fr.receiver(1).nacked(), "a forward that ctx cancelled needs no nack")
}

// TestQueueConsumerDefaultDeadLetterTopicOfBridgeTopic covers a consumer of a regular topic through
// the migration bridge: its default dead-letter topic is a scalable topic named after it.
func TestQueueConsumerDefaultDeadLetterTopicOfBridgeTopic(t *testing.T) {
	l := queueLayout(1, []int64{1}, nil)
	l.topic = "persistent://public/default/x"
	q, err := startQueueConsumer(t, newFakeQueueClient(), newFakeReceivers(),
		QueueConsumerOptions{Topic: "x", DeadLetter: &DeadLetterPolicy{}}, l)
	require.NoError(t, err)
	assert.Equal(t, "topic://public/default/x-DLQ", q.dlq.topic)
}

func TestQueueConsumerRejectsDefaultDeadLetterTopicOfBadName(t *testing.T) {
	l := queueLayout(1, []int64{1}, nil)
	l.topic = "a/b"
	_, err := startQueueConsumer(t, newFakeQueueClient(), newFakeReceivers(),
		QueueConsumerOptions{DeadLetter: &DeadLetterPolicy{}}, l)
	var e *Error
	require.ErrorAs(t, err, &e)
	assert.Equal(t, CategoryInvalidConfiguration, e.Category)
}
