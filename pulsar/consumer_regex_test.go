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
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsaradmin"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/admin/config"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/utils"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/stretchr/testify/assert"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

func TestFilterTopics(t *testing.T) {
	t.Run("MatchingAll", runFilterTopicsMatchingAllTopics)
	t.Run("MatchingFoo", runFilterTopicsMatchingFoo)
}

func runFilterTopicsMatchingAllTopics(t *testing.T) {
	regex := regexp.MustCompile("public/default/.*")
	topics := []string{
		"persistent://public/default/my-topic-1",
	}

	matching := filterTopics(topics, regex)
	assert.Equal(t, topics, matching)

	// test partitions
	topics = []string{
		"persistent://public/default/my-topic-partition-0",
		"persistent://public/default/my-topic-partition-1",
		"persistent://public/default/my-topic-partition-3",
	}
	matching = filterTopics(topics, regex)
	assert.Equal(t, 1, len(matching))
	assert.Equal(t, "persistent://public/default/my-topic", matching[0])
}

func runFilterTopicsMatchingFoo(t *testing.T) {
	regex := regexp.MustCompile("public/foo/foo.*")
	topics := []string{
		"persistent://public/foo/foo",
	}
	matching := filterTopics(topics, regex)
	assert.Equal(t, topics, matching)

	topics = []string{
		"persistent://public/foo/foo",
		"persistent://public/foo/fo-my-topic",
	}
	matching = filterTopics(topics, regex)
	assert.Equal(t, 1, len(matching))
	assert.Equal(t, topics[0], matching[0])

	topics = []string{
		"persistent://public/foo/foo",
		"persistent://public/foo/foobar",
		"persistent://public/foo/foo-my-topic",
	}
	matching = filterTopics(topics, regex)
	assert.Equal(t, 3, len(matching))
	assert.Equal(t, topics, matching)

	topics = []string{
		"persistent://public/foo/my-topic",
		"persistent://public/foo/foobar-partition-0",
		"persistent://public/foo/foobar-partition-1",
	}
	matching = filterTopics(topics, regex)
	assert.Equal(t, 1, len(matching))
	assert.Equal(t, "persistent://public/foo/foobar", matching[0])
}

func TestTopicsDiff(t *testing.T) {
	topics1 := []string{
		"my-topic-a",
	}
	assert.Equal(t, topics1, topicsDiff(topics1, []string{}))

	topics1 = []string{
		"my-topic-a",
	}
	topics2 := []string{
		"my-topic-a",
	}
	assert.Equal(t, []string{}, topicsDiff(topics1, topics2))

	topics1 = []string{
		"my-topic-a",
		"my-topic-b",
	}
	topics2 = []string{
		"my-topic-a",
	}
	assert.Equal(t, []string{"my-topic-b"}, topicsDiff(topics1, topics2))

	topics1 = []string{
		"my-topic-a",
	}
	topics2 = []string{
		"my-topic-a",
		"my-topic-b",
	}
	assert.Equal(t, []string{}, topicsDiff(topics1, topics2))
}

func runWithClientNamespace(fn func(*testing.T, Client, string)) func(*testing.T) {
	return func(t *testing.T) {
		ns := fmt.Sprintf("public/%s", generateRandomName())
		err := createNamespace(ns, anonymousNamespacePolicy())
		if err != nil {
			t.Fatal(err)
		}
		c, err := NewClient(ClientOptions{
			URL: serviceURL,
		})
		if err != nil {
			t.Fatal(err)
		}
		fn(t, c, ns)
	}
}

func TestRegexConsumerDiscover(t *testing.T) {
	t.Run("PatternAll", runWithClientNamespace(runRegexConsumerDiscoverPatternAll))
	t.Run("PatternFoo", runWithClientNamespace(runRegexConsumerDiscoverPatternFoo))
}

func runRegexConsumerDiscoverPatternAll(t *testing.T, c Client, namespace string) {
	tn, _ := internal.ParseTopicName(fmt.Sprintf("persistent://%s/.*", namespace))
	pattern := regexp.MustCompile(fmt.Sprintf("%s/.*", namespace))
	opts := ConsumerOptions{
		SubscriptionName:    "regex-sub",
		AutoDiscoveryPeriod: 5 * time.Minute,
		Name:                "regex-consumer",
	}

	dlq, _ := newDlqRouter(c.(*client), nil, tn.Topic, "regex-sub", "regex-consumer",
		nil, log.DefaultNopLogger())
	rlq, _ := newRetryRouter(c.(*client), nil, false, nil, log.DefaultNopLogger())
	consumer, err := newRegexConsumer(c.(*client), opts, tn, pattern, make(chan ConsumerMessage, 1), dlq, rlq)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	rc := consumer.(*regexConsumer)

	// trigger discovery
	rc.discover()

	consumers := cloneConsumers(rc)
	assert.Equal(t, 0, len(consumers))

	topic := namespace + "/my-topic"
	// create a topic
	err = createTopic(topic)
	if err != nil {
		t.Fatal(err)
	}
	rc.discover()
	retryAssert(t, 5, 2000, func() {
		consumers = cloneConsumers(rc)
	}, func(x assert.TestingT) bool {
		return assert.Equal(x, 1, len(consumers))
	})
}

func runRegexConsumerDiscoverPatternFoo(t *testing.T, c Client, namespace string) {
	tn, _ := internal.ParseTopicName(fmt.Sprintf("persistent://%s/foo-*", namespace))
	pattern := regexp.MustCompile(fmt.Sprintf("%s/foo-*", namespace))
	opts := ConsumerOptions{
		SubscriptionName:    "regex-sub",
		AutoDiscoveryPeriod: 5 * time.Minute,
		Name:                "regex-consumer",
	}

	dlq, _ := newDlqRouter(c.(*client), nil, tn.Topic, "regex-sub", "regex-consumer",
		nil, log.DefaultNopLogger())
	rlq, _ := newRetryRouter(c.(*client), nil, false, nil, log.DefaultNopLogger())
	consumer, err := newRegexConsumer(c.(*client), opts, tn, pattern, make(chan ConsumerMessage, 1), dlq, rlq)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	rc := consumer.(*regexConsumer)

	// trigger discovery
	rc.discover()

	consumers := cloneConsumers(rc)
	assert.Equal(t, 0, len(consumers))

	// create a topic not in the regex
	myTopic := namespace + "/my-topic"
	err = createTopic(myTopic)
	if err != nil {
		t.Fatal(err)
	}
	defer deleteTopic(myTopic)

	rc.discover()
	retryAssert(t, 5, 2000, func() {
		consumers = cloneConsumers(rc)
	}, func(x assert.TestingT) bool {
		return assert.Equal(x, 0, len(consumers))
	})

	// create a topic not in the regex
	fooTopic := namespace + "/foo-topic"
	err = createTopic(fooTopic)
	if err != nil {
		t.Fatal(err)
	}

	rc.discover()
	retryAssert(t, 5, 2000, func() {
		consumers = cloneConsumers(rc)
	}, func(x assert.TestingT) bool {
		return assert.Equal(x, 1, len(consumers))
	})
}

func TestRegexConsumer(t *testing.T) {
	t.Run("MatchOneTopic", runWithClientNamespace(runRegexConsumerMatchOneTopic))
	t.Run("AddTopic", runWithClientNamespace(runRegexConsumerAddMatchingTopic))
	t.Run("AutoDiscoverTopics", runWithClientNamespace(runRegexConsumerAutoDiscoverTopics))
}

func runRegexConsumerMatchOneTopic(t *testing.T, c Client, namespace string) {
	topicNotInRegex := fmt.Sprintf("%s/my-topic", namespace)
	topicInRegex := fmt.Sprintf("%s/foo-topic", namespace)

	p1, err := c.CreateProducer(ProducerOptions{
		Topic:           topicNotInRegex,
		DisableBatching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p1.Close()

	p2, err := c.CreateProducer(ProducerOptions{
		Topic:           topicInRegex,
		DisableBatching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()

	topicsPattern := fmt.Sprintf("persistent://%s/foo.*", namespace)
	opts := ConsumerOptions{
		TopicsPattern:    topicsPattern,
		SubscriptionName: "regex-sub",
	}
	consumer, err := c.Subscribe(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	err = genMessages(p1, 5, func(idx int) string {
		return fmt.Sprintf("my-topic-message-%d", idx)
	})
	if err != nil {
		t.Fatal(err)
	}

	err = genMessages(p2, 5, func(idx int) string {
		return fmt.Sprintf("foo-message-%d", idx)
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		m, err := consumer.Receive(ctx)
		if err != nil {
			t.Errorf("failed to receive message error: %+v", err)
		} else {
			assert.Truef(t, strings.HasPrefix(string(m.Payload()), "foo-"),
				"message does not start with foo: %s", string(m.Payload()))
		}
	}
	err = consumer.Unsubscribe()
	assert.Nil(t, err)

	err = consumer.Unsubscribe()
	assert.Error(t, err)
}

func runRegexConsumerAddMatchingTopic(t *testing.T, c Client, namespace string) {
	topicInRegex := namespace + "/foo-topic"
	p, err := c.CreateProducer(ProducerOptions{
		Topic:           topicInRegex,
		DisableBatching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	topicsPattern := fmt.Sprintf("persistent://%s/foo.*", namespace)
	opts := ConsumerOptions{
		TopicsPattern:    topicsPattern,
		SubscriptionName: "regex-sub",
	}
	consumer, err := c.Subscribe(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	consumer.(*regexConsumer).discover()
	time.Sleep(100 * time.Millisecond)

	err = genMessages(p, 5, func(idx int) string {
		return fmt.Sprintf("foo-message-%d", idx)
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		m, err := consumer.Receive(ctx)
		if err != nil {
			t.Errorf("failed to receive message error: %+v", err)
		} else {
			assert.Truef(t, strings.HasPrefix(string(m.Payload()), "foo-"),
				"message does not start with foo: %s", string(m.Payload()))
		}
	}
	err = consumer.UnsubscribeForce()
	assert.Nil(t, err)

	err = consumer.UnsubscribeForce()
	assert.Error(t, err)
}

func runRegexConsumerAutoDiscoverTopics(t *testing.T, c Client, namespace string) {
	topicsPattern := fmt.Sprintf("persistent://%s/foo.*", namespace)
	opts := ConsumerOptions{
		TopicsPattern:    topicsPattern,
		SubscriptionName: "regex-sub",
		// this is purposefully short to test parallelism between discover and subscribe calls
		AutoDiscoveryPeriod: 1 * time.Nanosecond,
	}
	consumer, err := c.Subscribe(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	topicInRegex1 := namespace + "/foo-topic-1"
	p1, err := c.CreateProducer(ProducerOptions{
		Topic:           topicInRegex1,
		DisableBatching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p1.Close()

	topicInRegex2 := namespace + "/foo-topic-2"
	p2, err := c.CreateProducer(ProducerOptions{
		Topic:           topicInRegex2,
		DisableBatching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()

	time.Sleep(100 * time.Millisecond)

	err = genMessages(p1, 5, func(idx int) string {
		return fmt.Sprintf("foo-message-%d", idx)
	})
	if err != nil {
		t.Fatal(err)
	}

	err = genMessages(p2, 5, func(idx int) string {
		return fmt.Sprintf("foo-message-%d", idx)
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	for i := 0; i < 10; i++ {
		m, err := consumer.Receive(ctx)
		if err != nil {
			t.Errorf("failed to receive message error: %+v", err)
		} else {
			assert.Truef(t, strings.HasPrefix(string(m.Payload()), "foo-"),
				"message does not start with foo: %s", string(m.Payload()))
		}
	}
}

func genMessages(p Producer, num int, msgFn func(idx int) string) error {
	ctx := context.Background()
	for i := 0; i < num; i++ {
		m := &ProducerMessage{
			Payload: []byte(msgFn(i)),
		}
		if _, err := p.Send(ctx, m); err != nil {
			return err
		}
	}
	return nil
}

func cloneConsumers(rc *regexConsumer) map[string]Consumer {
	consumers := make(map[string]Consumer)
	rc.consumersLock.Lock()
	defer rc.consumersLock.Unlock()
	for t, c := range rc.consumers {
		consumers[t] = c
	}
	return consumers
}

func TestRegexTopicGetLastMessageIDs(t *testing.T) {

	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	partition := 1
	topic1 := fmt.Sprintf("regex-topic-%v", time.Now().Nanosecond())
	topic2 := fmt.Sprintf("regex-topic-%v", time.Now().Nanosecond())
	err = createPartitionedTopic(topic1, partition)
	assert.Nil(t, err)
	err = createPartitionedTopic(topic2, partition)
	assert.Nil(t, err)
	topics := []string{topic1, topic2}

	// create consumer
	topicsPattern := "persistent://public/default/regex-topic-.*"
	consumer, err := client.Subscribe(ConsumerOptions{
		TopicsPattern:    topicsPattern,
		SubscriptionName: "my-sub",
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// produce messages
	totalMessage := 20
	for i, topic := range topics {
		p, err := client.CreateProducer(ProducerOptions{
			Topic:           topic,
			DisableBatching: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		err = genMessages(p, totalMessage, func(idx int) string {
			return fmt.Sprintf("topic-%d-hello-%d", i+1, idx)
		})
		p.Close()
		if err != nil {
			assert.Nil(t, err)
		}
	}

	// create admin
	admin, err := pulsaradmin.NewClient(&config.Config{})
	assert.Nil(t, err)

	topicMessageIDs, err := consumer.GetLastMessageIDs()
	assert.Nil(t, err)
	assert.Equal(t, len(topics), len(topicMessageIDs))
	for _, id := range topicMessageIDs {
		assert.Equal(t, int(id.EntryID()), totalMessage/partition-1)
		topicName, err := utils.GetTopicName(id.Topic())
		assert.Nil(t, err)
		messages, err := admin.Subscriptions().GetMessagesByID(*topicName, id.LedgerID(), id.EntryID())
		assert.Nil(t, err)
		assert.Equal(t, 1, len(messages))
	}
}

func TestRegexConsumerReconsumeLater(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic1 := fmt.Sprintf("regex-reconsume-topic-%v", uuid.NewString())
	assert.Nil(t, createPartitionedTopic(topic1, 1))

	topic2 := fmt.Sprintf("regex-reconsume-topic-%v", uuid.NewString())
	assert.Nil(t, createPartitionedTopic(topic2, 1))

	topics := []string{topic1, topic2}

	// create consumer
	topicsPattern := "persistent://public/default/regex-reconsume-topic-.*"
	consumer, err := client.Subscribe(ConsumerOptions{
		TopicsPattern:    topicsPattern,
		SubscriptionName: "my-sub",
		Type:             Shared,
		RetryEnable:      true,
		DLQ: &DLQPolicy{
			MaxDeliveries: 2,
		},
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// produce messages
	for i, topic := range topics {
		p, err := client.CreateProducer(ProducerOptions{
			Topic:           topic,
			DisableBatching: true,
		})
		if !assert.Nil(t, err) {
			t.Fatal()
		}

		err = genMessages(p, 1, func(_ int) string {
			return fmt.Sprintf("topic-%d-hello", i+1)
		})
		assert.Nil(t, err)

		p.Close()
	}

	// we should receive one message on each topic, then one retry for each of those
	for range 2 * len(topics) {
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			msg, err := consumer.Receive(ctx)
			if !assert.Nil(t, err) {
				t.Fatal()
			}

			if strings.HasSuffix(msg.Topic(), RetryTopicSuffix) {
				assert.Nil(t, consumer.Ack(msg))
			} else {
				consumer.ReconsumeLater(msg, time.Second)
			}
		}()
	}
}

// blockingReconsumeConsumer is an internal consumer whose ReconsumeLaterWithCustomProperties
// blocks until release is closed, like a send to a retry or DLQ router that is not reading.
type blockingReconsumeConsumer struct {
	Consumer
	sendStarted chan struct{}
	release     chan struct{}
}

func (c *blockingReconsumeConsumer) ReconsumeLaterWithCustomProperties(Message, map[string]string,
	time.Duration) {
	c.sendStarted <- struct{}{}
	<-c.release
}

func (c *blockingReconsumeConsumer) Close() {}

// TestRegexConsumerReconsumeLaterDoesNotHoldConsumersLock checks that Close() is not blocked
// by a ReconsumeLater call whose send to the retry or DLQ router is blocked.
func TestRegexConsumerReconsumeLaterDoesNotHoldConsumersLock(t *testing.T) {
	topic := "persistent://public/default/regex-reconsume-lock-topic"
	internalConsumer := &blockingReconsumeConsumer{
		sendStarted: make(chan struct{}, 1),
		release:     make(chan struct{}),
	}
	defer close(internalConsumer.release)

	rc := &regexConsumer{
		client:    &client{handlers: internal.NewClientHandlers()},
		consumers: map[string]Consumer{topic: internalConsumer},
		closeCh:   make(chan struct{}),
		ticker:    time.NewTicker(time.Hour),
		dlq:       &dlqRouter{closeCh: make(chan interface{}, 1)},
		rlq:       &retryRouter{closeCh: make(chan interface{}, 1)},
		log:       log.DefaultNopLogger(),
	}
	msg := &message{
		topic:      topic,
		msgID:      newTrackingMessageID(10, 20, -1, 0, 0, nil),
		properties: map[string]string{},
	}

	go rc.ReconsumeLater(msg, time.Second)
	select {
	case <-internalConsumer.sendStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("ReconsumeLater did not reach the internal consumer")
	}

	closed := make(chan struct{})
	go func() {
		rc.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close() is blocked by a pending ReconsumeLater")
	}
}

// lastMessageIDsConsumer is a Consumer that does not talk to a broker; only
// GetLastMessageIDs can be called on it.
type lastMessageIDsConsumer struct {
	Consumer
}

func (lastMessageIDsConsumer) GetLastMessageIDs() ([]TopicMessageID, error) {
	return nil, nil
}

func TestRegexConsumerGetLastMessageIDsConcurrentWithDiscovery(t *testing.T) {
	rc := &regexConsumer{consumers: make(map[string]Consumer)}
	const topicCount = 8
	for i := 0; i < topicCount; i++ {
		rc.consumers[fmt.Sprintf("topic-%d", i)] = lastMessageIDsConsumer{}
	}

	deadline := time.Now().Add(time.Second)
	var wg sync.WaitGroup
	wg.Add(2)

	// Mutate the consumers map under consumersLock like subscribe and unsubscribe do.
	go func() {
		defer wg.Done()
		for i := 0; time.Now().Before(deadline); i++ {
			key := fmt.Sprintf("topic-%d", i%topicCount)
			rc.consumersLock.Lock()
			delete(rc.consumers, key)
			rc.consumers[key] = lastMessageIDsConsumer{}
			rc.consumersLock.Unlock()
		}
	}()

	go func() {
		defer wg.Done()
		for time.Now().Before(deadline) {
			ids, err := rc.GetLastMessageIDs()
			assert.NoError(t, err)
			assert.Empty(t, ids)
		}
	}()

	wg.Wait()
	assert.Len(t, cloneConsumers(rc), topicCount)
}

// blockingTopicsLookup is a LookupService whose first GetTopicsOfNamespace
// call answers with no topics and whose next call blocks until release is
// closed. It simulates a topic discovery request that is still in flight when
// the application closes the regex consumer.
type blockingTopicsLookup struct {
	internal.LookupService
	entered chan struct{}
	release chan struct{}
	topics  []string
	calls   atomic.Int32
}

func (l *blockingTopicsLookup) GetTopicsOfNamespace(_ string,
	_ internal.GetTopicsOfNamespaceMode) ([]string, error) {
	n := l.calls.Add(1)
	if n == 1 {
		// The initial topic listing of newRegexConsumer: nothing matches yet.
		return nil, nil
	}
	if n == 2 {
		// The first auto-discovery blocks like a slow broker answer.
		close(l.entered)
	}
	<-l.release
	return l.topics, nil
}

func (l *blockingTopicsLookup) GetPartitionedTopicMetadata(_ string) (*internal.PartitionedTopicMetadata, error) {
	return &internal.PartitionedTopicMetadata{}, nil
}

// consumerIsClosed reports whether con has been closed.
func consumerIsClosed(con Consumer) bool {
	c, ok := con.(*consumer)
	if !ok {
		return false
	}
	select {
	case <-c.closeCh:
		return true
	default:
		return false
	}
}

// TestRegexConsumerCloseDoesNotLeaveConsumersFromInFlightDiscovery verifies
// that a topic discovery that is in flight when Close() is called must not
// leave a running sub-consumer behind. monitor() can enter discover() before
// Close() and block on GetTopicsOfNamespace; Close() used to return without
// waiting for it, and subscribe() then created new consumers on the shared
// message channel after Close() had returned. Those consumers were never
// closed, so they leaked together with their broker subscriptions, and their
// dispatchers could panic an application that closed its own MessageChannel
// with "send on closed channel"
// (https://github.com/apache/pulsar-client-go/issues/1735).
func TestRegexConsumerCloseDoesNotLeaveConsumersFromInFlightDiscovery(t *testing.T) {
	brokerURL, err := url.Parse("pulsar://localhost:6650")
	assert.NoError(t, err)

	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{
		cnx: cnx,
		lookupResult: &internal.LookupResult{
			LogicalAddr:  brokerURL,
			PhysicalAddr: brokerURL,
		},
	}
	pool := &grabConnMockPool{cnx: cnx}
	topics := &blockingTopicsLookup{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		topics:  []string{"persistent://public/default/regex-close-inflight-topic"},
	}

	c := &client{
		cnxPool:       pool,
		rpcClient:     rpc,
		handlers:      internal.NewClientHandlers(),
		lookupService: topics,
		metrics:       internal.NewMetricsProvider(4, map[string]string{}, prometheus.NewRegistry()),
		log:           log.DefaultNopLogger(),
	}

	tn, err := internal.ParseTopicName("persistent://public/default/.*")
	assert.NoError(t, err)
	opts := ConsumerOptions{
		SubscriptionName:    "regex-sub",
		AutoDiscoveryPeriod: 10 * time.Millisecond,
		ReceiverQueueSize:   defaultReceiverQueueSize,
		Interceptors:        defaultConsumerInterceptors,
	}
	consumer, err := newRegexConsumer(c, opts, tn, regexp.MustCompile("public/default/.*"),
		make(chan ConsumerMessage, 1),
		&dlqRouter{closeCh: make(chan interface{}, 1)},
		&retryRouter{closeCh: make(chan interface{}, 1)})
	if err != nil {
		t.Fatal(err)
	}
	rc := consumer.(*regexConsumer)
	defer rc.ticker.Stop()

	// Wait until the monitor goroutine is inside discover(), blocked on the
	// GetTopicsOfNamespace request: this is the in-flight discovery.
	select {
	case <-topics.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("monitor did not start topic discovery")
	}

	// As soon as Close() has started, let the blocked GetTopicsOfNamespace
	// answer, so the in-flight discovery resumes after Close() (or while it
	// waits), exactly like a slow broker response would.
	go func() {
		<-rc.closeCh
		close(topics.release)
	}()

	closed := make(chan struct{})
	go func() {
		rc.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(30 * time.Second):
		t.Fatal("Close() did not return")
	}

	// The in-flight discovery may complete after Close() returned. Wait a
	// short grace period for consumers to show up, then require that none of
	// the consumers in the map is left running.
	deadline := time.Now().Add(time.Second)
	var live []string
	for time.Now().Before(deadline) {
		rc.consumersLock.Lock()
		for topic, con := range rc.consumers {
			if !consumerIsClosed(con) {
				live = append(live, topic)
			}
		}
		rc.consumersLock.Unlock()
		if len(live) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Cleanup: close whatever the discovery created (Close is idempotent).
	for _, con := range cloneConsumers(rc) {
		con.Close()
	}

	assert.Empty(t, live,
		"in-flight topic discovery created consumers after Close() returned: %v", live)
}
