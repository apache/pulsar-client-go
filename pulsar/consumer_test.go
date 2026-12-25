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
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/admin"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/apache/pulsar-client-go/pulsar/backoff"

	"github.com/apache/pulsar-client-go/pulsaradmin"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/admin/config"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/utils"

	"github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	plog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/google/uuid"
	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"
)

var (
	adminURL  = "http://localhost:8080"
	lookupURL = "pulsar://localhost:6650"
)

func TestProducerConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := "my-topic"
	ctx := context.Background()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Type:             Exclusive,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send 10 messages
	for i := 0; i < 10; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
			Key:     "pulsar",
			Properties: map[string]string{
				"key-1": "pulsar-1",
			},
		}); err != nil {
			log.Fatal(err)
		}
	}

	// receive 10 messages
	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(context.Background())
		if err != nil {
			log.Fatal(err)
		}

		expectMsg := fmt.Sprintf("hello-%d", i)
		expectProperties := map[string]string{
			"key-1": "pulsar-1",
		}
		assert.Equal(t, []byte(expectMsg), msg.Payload())
		assert.Equal(t, "pulsar", msg.Key())
		assert.Equal(t, expectProperties, msg.Properties())
		// ack message
		consumer.Ack(msg)
	}
}

func TestConsumerConnectError(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: "pulsar://invalid-hostname:6650",
	})

	assert.Nil(t, err)

	defer client.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            "my-topic",
		SubscriptionName: "my-subscription",
	})

	// Expect error in creating consumer
	assert.Nil(t, consumer)
	assert.NotNil(t, err)

	assert.ErrorContains(t, err, "connection error")
}

func TestBatchMessageReceive(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := "persistent://public/default/receive-batch"
	subName := "subscription-name"
	prefix := "msg-batch-"
	ctx := context.Background()

	// Enable batching on producer side
	batchSize, numOfMessages := 2, 100

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:               topicName,
		BatchingMaxMessages: uint(batchSize),
		DisableBatching:     false,
	})
	assert.Nil(t, err)
	assert.Equal(t, topicName, producer.Topic())
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: subName,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	count := 0
	for i := 0; i < numOfMessages; i++ {
		messageContent := prefix + fmt.Sprintf("%d", i)
		msg := &ProducerMessage{
			Payload: []byte(messageContent),
		}
		_, err := producer.Send(ctx, msg)
		assert.Nil(t, err)
	}

	for i := 0; i < numOfMessages; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		consumer.Ack(msg)
		count++
	}

	assert.Equal(t, count, numOfMessages)
}

func TestConsumerWithInvalidConf(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	if err != nil {
		t.Fatal(err)
		return
	}

	defer client.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic: "my-topic",
	})

	// Expect error in creating consumer
	assert.Nil(t, consumer)
	assert.NotNil(t, err)

	fmt.Println(err.Error())
	assert.Equal(t, err.(*Error).Result(), SubscriptionNotFound)

	consumer, err = client.Subscribe(ConsumerOptions{
		SubscriptionName: "my-subscription",
	})

	// Expect error in creating consumer
	assert.Nil(t, consumer)
	assert.NotNil(t, err)

	assert.Equal(t, err.(*Error).Result(), TopicNotFound)
}

func TestConsumerWithInvalidPriorityLevel(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            "my-topic",
		SubscriptionName: "my-sub",
		PriorityLevel:    -1,
	})

	assert.Nil(t, consumer)
	assert.NotNil(t, err)
	assert.Equal(t, err.(*Error).Result(), InvalidConfiguration)
}

func TestConsumerWithNegativeNackRedeliveryDelay(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               newTopicName(),
		SubscriptionName:    "my-sub",
		NackRedeliveryDelay: -time.Second,
	})

	assert.Nil(t, consumer)
	assert.NotNil(t, err)
	assert.Equal(t, err.(*Error).Result(), InvalidConfiguration)
}

func TestConsumerWithNegativeNackRedeliveryDelayAndBackoff(t *testing.T) {
	// With a NackBackoffPolicy the fixed NackRedeliveryDelay is unused, so a negative
	// value must not be rejected.
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	require.Nil(t, err)
	defer client.Close()

	t.Run("CustomPolicy", func(t *testing.T) {
		topicName := newTopicName()
		producer, err := client.CreateProducer(ProducerOptions{
			Topic: topicName,
		})
		require.Nil(t, err)
		defer producer.Close()

		consumer, err := client.Subscribe(ConsumerOptions{
			Topic:               topicName,
			SubscriptionName:    "my-sub",
			NackRedeliveryDelay: -time.Second,
			NackBackoffPolicy:   fixedNackBackoffPolicy(100 * time.Millisecond),
		})
		require.Nil(t, err)
		defer consumer.Close()

		_, err = producer.Send(context.Background(), &ProducerMessage{Payload: []byte("backoff-nack")})
		require.Nil(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		msg, err := consumer.Receive(ctx)
		require.Nil(t, err)
		consumer.Nack(msg)

		redelivered, err := consumer.Receive(ctx)
		require.Nil(t, err)
		assert.Equal(t, "backoff-nack", string(redelivered.Payload()))
		consumer.Ack(redelivered)
	})

	t.Run("DefaultPolicy", func(t *testing.T) {
		consumer, err := client.Subscribe(ConsumerOptions{
			Topic:                          newTopicName(),
			SubscriptionName:               "my-sub",
			NackRedeliveryDelay:            -time.Second,
			EnableDefaultNackBackoffPolicy: true,
		})
		require.Nil(t, err)
		consumer.Close()
	})
}

func TestConsumerWithTinyNackRedeliveryDelay(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	require.Nil(t, err)
	defer producer.Close()

	// A delay of a few nanoseconds used to panic in Subscribe.
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topicName,
		SubscriptionName:    "my-sub",
		NackRedeliveryDelay: time.Nanosecond,
	})
	require.Nil(t, err)
	defer consumer.Close()

	_, err = producer.Send(context.Background(), &ProducerMessage{Payload: []byte("tiny-nack")})
	require.Nil(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	msg, err := consumer.Receive(ctx)
	require.Nil(t, err)
	consumer.Nack(msg)

	redelivered, err := consumer.Receive(ctx)
	require.Nil(t, err)
	assert.Equal(t, "tiny-nack", string(redelivered.Payload()))
	consumer.Ack(redelivered)
}

func TestPriorityConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	sub := "sub-shared-priority"

	// High-priority consumers (priority 1)
	consumer1, err := client.Subscribe(ConsumerOptions{
		Topic:             topic,
		SubscriptionName:  sub,
		Type:              Shared,
		ReceiverQueueSize: 5,
		PriorityLevel:     1,
	})
	assert.Nil(t, err)
	defer consumer1.Close()

	consumer2, err := client.Subscribe(ConsumerOptions{
		Topic:             topic,
		SubscriptionName:  sub,
		Type:              Shared,
		ReceiverQueueSize: 5,
		PriorityLevel:     1,
	})
	assert.Nil(t, err)
	defer consumer2.Close()

	// Low-priority consumer (priority 2)
	consumer3, err := client.Subscribe(ConsumerOptions{
		Topic:             topic,
		SubscriptionName:  sub,
		Type:              Shared,
		ReceiverQueueSize: 5,
		PriorityLevel:     2,
	})
	assert.Nil(t, err)
	defer consumer3.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// Phase 1: Send 15 messages — distributed among the three priority-1 consumers
	for i := 0; i < 15; i++ {
		_, err := producer.Send(context.Background(), &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
	}

	// Phase 2: Drain 20 messages from consumer1 and consumer2 to replenish their permits.
	// After receiving, each consumer sends individual permits back to the broker,
	// so consumer1 and consumer2 will have more permits than consumer3.
	for i := 0; i < 20; i++ {
		ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = consumer1.Receive(ctx1)
		cancel1()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = consumer2.Receive(ctx2)
		cancel2()
	}

	// Phase 3: Send 5 more messages — broker should dispatch only to consumer1/consumer2
	// because they have more available permits at priority level 1.
	for i := 0; i < 5; i++ {
		_, err := producer.Send(context.Background(), &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-extra-%d", i)),
		})
		assert.Nil(t, err)
	}

	// Low-priority consumer should not have received any messages
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	msg, err := consumer3.Receive(ctx)
	cancel()
	assert.NotNil(t, err)
	assert.Nil(t, msg)
}

func TestFailOverConsumerPriority(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	randomName := newTopicName()
	topic := "persistent://public/default/" + randomName
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/" + randomName + "/partitions"
	makeHTTPCall(t, http.MethodPut, testURL, "9")

	sub := "my-sub"

	// C1 at priority 1
	consumer1, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		Name:             "aaa",
		SubscriptionName: sub,
		Type:             Failover,
		PriorityLevel:    1,
	})
	assert.Nil(t, err)
	defer consumer1.Close()

	// C2 at priority 0 — should take over from C1
	consumer2, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		Name:             "bbb1",
		SubscriptionName: sub,
		Type:             Failover,
		PriorityLevel:    0,
	})
	assert.Nil(t, err)
	defer consumer2.Close()

	// C3 at priority 0
	consumer3, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		Name:             "bbb2",
		SubscriptionName: sub,
		Type:             Failover,
		PriorityLevel:    0,
	})
	assert.Nil(t, err)
	defer consumer3.Close()

	// C4 at priority 0
	consumer4, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		Name:             "bbb3",
		SubscriptionName: sub,
		Type:             Failover,
		PriorityLevel:    0,
	})
	assert.Nil(t, err)
	defer consumer4.Close()

	// C5 at priority 1 — should not get any partitions
	consumer5, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		Name:             "bbb4",
		SubscriptionName: sub,
		Type:             Failover,
		PriorityLevel:    1,
	})
	assert.Nil(t, err)
	defer consumer5.Close()

	evenDistribution := 9 / 3 // 3 partitions per priority-0 consumer

	topicName, err := utils.GetTopicName(topic)
	assert.Nil(t, err)

	cfg := &config.Config{}
	pulsarAdmin, err := pulsaradmin.NewClient(cfg)
	assert.NoError(t, err)

	// Poll admin stats until partitions are evenly distributed among priority-0 consumers
	retryAssert(t, 20, 500, func() {}, func(_ assert.TestingT) bool {
		stats, err := pulsarAdmin.Topics().GetPartitionedStats(*topicName, true)
		if err != nil {
			return false
		}
		counts := map[string]int{}
		for _, pStats := range stats.Partitions {
			subStats, ok := pStats.Subscriptions[sub]
			if !ok {
				return false
			}
			counts[subStats.ActiveConsumerName]++
		}
		return len(counts) == 3 &&
			counts["bbb1"] == evenDistribution &&
			counts["bbb2"] == evenDistribution &&
			counts["bbb3"] == evenDistribution
	})

	// Final assertion with real test failure
	stats, err := pulsarAdmin.Topics().GetPartitionedStats(*topicName, true)
	assert.Nil(t, err)
	counts := map[string]int{}
	for _, pStats := range stats.Partitions {
		subStats := pStats.Subscriptions[sub]
		counts[subStats.ActiveConsumerName]++
	}
	assert.Equal(t, 3, len(counts))
	assert.Equal(t, evenDistribution, counts["bbb1"])
	assert.Equal(t, evenDistribution, counts["bbb2"])
	assert.Equal(t, evenDistribution, counts["bbb3"])
}

func TestConsumerSubscriptionEarliestPosition(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := fmt.Sprintf("testSeek-%d", time.Now().Unix())
	subName := "test-subscription-initial-earliest-position"

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send message
	ctx := context.Background()
	_, err = producer.Send(ctx, &ProducerMessage{
		Payload: []byte("msg-1-content-1"),
	})
	assert.Nil(t, err)

	_, err = producer.Send(ctx, &ProducerMessage{
		Payload: []byte("msg-1-content-2"),
	})
	assert.Nil(t, err)

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topicName,
		SubscriptionName:            subName,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)

	assert.Equal(t, "msg-1-content-1", string(msg.Payload()))
}

func TestConsumerKeyShared(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/test-topic-6"

	consumer1, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "sub-1",
		Type:             KeyShared,
	})
	assert.Nil(t, err)
	defer consumer1.Close()

	consumer2, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "sub-1",
		Type:             KeyShared,
	})
	assert.Nil(t, err)
	defer consumer2.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer producer.Close()

	ctx := context.Background()
	for i := 0; i < 100; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Key:     fmt.Sprintf("key-shared-%d", i%3),
			Payload: []byte(fmt.Sprintf("value-%d", i)),
		})
		assert.Nil(t, err)
	}

	receivedConsumer1 := 0
	receivedConsumer2 := 0
	for (receivedConsumer1 + receivedConsumer2) < 100 {
		select {
		case cm, ok := <-consumer1.Chan():
			if !ok {
				break
			}
			receivedConsumer1++
			consumer1.Ack(cm.Message)
		case cm, ok := <-consumer2.Chan():
			if !ok {
				break
			}
			receivedConsumer2++
			consumer2.Ack(cm.Message)
		}
	}

	assert.NotEqual(t, 0, receivedConsumer1)
	assert.NotEqual(t, 0, receivedConsumer2)

	t.Logf("TestConsumerKeyShared received messages consumer1: %d consumer2: %d\n",
		receivedConsumer1, receivedConsumer2)
	assert.Equal(t, 100, receivedConsumer1+receivedConsumer2)
}

// TestConsumerKeySharedWithDelayedMessages
// test using delayed messages and key-shared sub mode at the same time
func TestConsumerKeySharedWithDelayedMessages(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()
	topic := newTopicName()

	consumer1, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "sub-1",
		Type:             KeyShared,
	})
	assert.Nil(t, err)
	defer consumer1.Close()
	consumer2, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "sub-1",
		Type:             KeyShared,
	})
	assert.Nil(t, err)
	defer consumer2.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)
	defer producer.Close()
	ctx := context.Background()
	startTime := time.Now()
	delayTime := 3 * time.Second
	for i := 0; i < 100; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Key:          fmt.Sprintf("key-shared-%d", i%3),
			Payload:      []byte(fmt.Sprintf("value-%d", i)),
			DeliverAfter: delayTime,
		})
		assert.Nil(t, err)
	}

	receivedConsumer1 := 0
	receivedConsumer2 := 0
	timeoutTimer := time.After(2 * delayTime)
	for (receivedConsumer1 + receivedConsumer2) < 100 {
		select {
		case <-timeoutTimer:
			break
		default:
		}

		select {
		case cm, ok := <-consumer1.Chan():
			if !ok {
				break
			}
			receivedConsumer1++
			_ = consumer1.Ack(cm.Message)
			assert.GreaterOrEqual(t, time.Since(startTime), delayTime,
				"TestConsumerKeySharedWithDelayedMessages should delay messages later than defined deliverAfter time",
			)
		case cm, ok := <-consumer2.Chan():
			if !ok {
				break
			}
			receivedConsumer2++
			_ = consumer2.Ack(cm.Message)
			assert.GreaterOrEqual(t, time.Since(startTime), delayTime,
				"TestConsumerKeySharedWithDelayedMessages should delay messages later than defined deliverAfter time",
			)
		}
	}

	assert.NotEqual(t, 0, receivedConsumer1)
	assert.NotEqual(t, 0, receivedConsumer2)
	assert.Equal(t, 100, receivedConsumer1+receivedConsumer2)
	t.Logf("TestConsumerKeySharedWithDelayedMessages received messages consumer1: %d consumer2: %d, timecost: %d\n",
		receivedConsumer1, receivedConsumer2, time.Since(startTime).Milliseconds(),
	)
}

func TestPartitionTopicsConsumerPubSub(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/testGetPartitions5"
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/testGetPartitions5/partitions"

	makeHTTPCall(t, http.MethodPut, testURL, "64")

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)
	defer producer.Close()

	topics, err := client.TopicPartitions(topic)
	assert.Nil(t, err)
	assert.Equal(t, topic+"-partition-0", topics[0])
	assert.Equal(t, topic+"-partition-1", topics[1])
	assert.Equal(t, topic+"-partition-2", topics[2])

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:             topic,
		SubscriptionName:  "my-sub",
		Type:              Exclusive,
		ReceiverQueueSize: 10,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	ctx := context.Background()
	for i := 0; i < 10; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
	}

	msgs := make([]string, 0)

	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		msgs = append(msgs, string(msg.Payload()))

		t.Logf("Received message msgId: %#v -- content: '%s'\n",
			msg.ID(), string(msg.Payload()))

		consumer.Ack(msg)
	}

	assert.Equal(t, len(msgs), 10)
}

type TestActiveConsumerListener struct {
	t                *testing.T
	lock             sync.RWMutex
	nameToPartitions map[string]map[int32]struct{}
}

func (l *TestActiveConsumerListener) getConsumerCount() int {
	l.lock.RLock()
	defer l.lock.RUnlock()
	return len(l.nameToPartitions)
}

func (l *TestActiveConsumerListener) getPartitionCount(consumerName string) int {
	l.lock.RLock()
	defer l.lock.RUnlock()
	return len(l.nameToPartitions[consumerName])
}

func (l *TestActiveConsumerListener) BecameActive(consumer Consumer, topicName string, partition int32) {
	l.t.Logf("%s become active on %s - %d\n", consumer.Name(), topicName, partition)
	l.lock.Lock()
	defer l.lock.Unlock()
	partitionSet := l.nameToPartitions[consumer.Name()]
	if partitionSet == nil {
		partitionSet = map[int32]struct{}{}
	}
	partitionSet[partition] = struct{}{}
	l.nameToPartitions[consumer.Name()] = partitionSet
}

func (l *TestActiveConsumerListener) BecameInactive(consumer Consumer, topicName string, partition int32) {
	l.t.Logf("%s become inactive on %s - %d\n", consumer.Name(), topicName, partition)
	l.lock.Lock()
	defer l.lock.Unlock()
	partitionSet := l.nameToPartitions[consumer.Name()]
	if _, ok := partitionSet[partition]; ok {
		delete(partitionSet, partition)
		if len(partitionSet) == 0 {
			delete(l.nameToPartitions, consumer.Name())
		}
	}
}

func allConsume(consumers []Consumer) {
	for i := 0; i < len(consumers); i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		consumers[i].Receive(ctx)
	}
}

func TestPartitionTopic_ActiveConsumerChanged(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	randomName := newTopicName()
	topic := "persistent://public/default/" + randomName
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/" + randomName + "/partitions"

	makeHTTPCall(t, http.MethodPut, testURL, "3")

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)
	defer producer.Close()

	ctx := context.Background()
	for i := 0; i < 10; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
	}

	var consumers []Consumer
	listener := &TestActiveConsumerListener{
		t:                t,
		nameToPartitions: map[string]map[int32]struct{}{},
	}
	for i := 0; i < 1; i++ {
		consumer, err := client.Subscribe(ConsumerOptions{
			Topic:            topic,
			Name:             fmt.Sprintf("consumer-%d", i),
			SubscriptionName: "my-sub",
			Type:             Failover,
			EventListener:    listener,
		})
		assert.Nil(t, err)
		defer consumer.Close()
		consumers = append(consumers, consumer)
	}

	allConsume(consumers)
	// first consumer will get 3 partitions
	assert.Equal(t, 1, listener.getConsumerCount())
	assert.Equal(t, 3, listener.getPartitionCount(consumers[0].Name()))

	// 1 partition per consumer
	for i := 1; i < 3; i++ {
		consumer, err := client.Subscribe(ConsumerOptions{
			Topic:            topic,
			Name:             fmt.Sprintf("consumer-%d", i),
			SubscriptionName: "my-sub",
			Type:             Failover,
			EventListener:    listener,
		})
		assert.Nil(t, err)
		defer consumer.Close()
		consumers = append(consumers, consumer)
	}
	allConsume(consumers)
	assert.Equal(t, 3, listener.getConsumerCount())
	for _, c := range consumers {
		assert.Equal(t, 1, listener.getPartitionCount(c.Name()))
	}

	consumers[0].Close()
	// wait broker reschedule active consumers
	time.Sleep(time.Second * 3)
	allConsume(consumers)

	// close consumer won't get notify
	assert.Equal(t, 3, listener.getConsumerCount())
	// residual consumers will cover all partitions
	assert.Equal(t, 3, listener.getPartitionCount(consumers[1].Name())+listener.getPartitionCount(consumers[2].Name()))
	for _, c := range consumers {
		c.Close()
	}
}

func TestPartitionTopicsConsumerPubSubEncryption(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/testGetPartitions"
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/testGetPartitions/partitions"

	makeHTTPCall(t, http.MethodPut, testURL, "6")

	// Verify encryption keys exist
	keyReader := crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem", "crypto/testdata/pri_key_rsa.pem")
	_, err = keyReader.PublicKey("client-rsa.pem", nil)
	assert.Nil(t, err, "Failed to load public key")
	_, err = keyReader.PrivateKey("client-rsa.pem", nil)
	assert.Nil(t, err, "Failed to load private key")

	// create producer with encryption
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: keyReader,
			Keys:      []string{"client-rsa.pem"},
		},
	})
	assert.Nil(t, err)
	defer producer.Close()

	topics, err := client.TopicPartitions(topic)
	assert.Nil(t, err)
	assert.Equal(t, topic+"-partition-0", topics[0])
	assert.Equal(t, topic+"-partition-1", topics[1])
	assert.Equal(t, topic+"-partition-2", topics[2])

	// create consumer with encryption
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:             topic,
		SubscriptionName:  "my-sub",
		Type:              Exclusive,
		ReceiverQueueSize: 10,
		Decryption: &MessageDecryptionInfo{
			KeyReader:                   keyReader,
			ConsumerCryptoFailureAction: crypto.ConsumerCryptoFailureActionFail,
		},
	})
	assert.Nil(t, err)
	defer consumer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Send messages with encryption
	for i := 0; i < 10; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
	}

	msgs := make([]string, 0)

	// Receive messages with encryption
	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		msgs = append(msgs, string(msg.Payload()))

		t.Logf("Received message msgId: %#v -- content: '%s'\n",
			msg.ID(), string(msg.Payload()))

		consumer.Ack(msg)
	}

	assert.Equal(t, len(msgs), 10)
}

func TestConsumerReceiveTimeout(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := "test-topic-with-no-messages"
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub1",
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	msg, err := consumer.Receive(ctx)
	assert.Nil(t, msg)
	assert.NotNil(t, err)
}

func TestConsumerShared(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/testMultiPartitionConsumerShared"
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/testMultiPartitionConsumerShared/partitions"

	makeHTTPCall(t, http.MethodPut, testURL, "3")

	sub := "sub-shared-1"
	consumer1, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer1.Close()

	consumer2, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer2.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send 10 messages with unique payloads
	for i := 0; i < 10; i++ {
		if _, err := producer.Send(context.Background(), &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		}); err != nil {
			log.Fatal(err)
		}
		fmt.Println("sending message:", fmt.Sprintf("hello-%d", i))
	}

	readMsgs := 0
	messages := make(map[string]struct{})
	for readMsgs < 10 {
		select {
		case cm, ok := <-consumer1.Chan():
			if !ok {
				break
			}
			readMsgs++
			payload := string(cm.Message.Payload())
			messages[payload] = struct{}{}
			t.Logf("consumer1 msg id is: %v, value is: %s\n", cm.Message.ID(), payload)
			consumer1.Ack(cm.Message)
		case cm, ok := <-consumer2.Chan():
			if !ok {
				break
			}
			readMsgs++
			payload := string(cm.Message.Payload())
			messages[payload] = struct{}{}
			t.Logf("consumer2 msg id is: %v, value is: %s\n", cm.Message.ID(), payload)
			consumer2.Ack(cm.Message)
		}
	}

	assert.Equal(t, 10, len(messages))
}

func TestConsumerEventTime(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := "test-event-time"
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
	})
	assert.Nil(t, err)
	defer consumer.Close()

	et := timeFromUnixTimestampMillis(uint64(5))
	_, err = producer.Send(ctx, &ProducerMessage{
		Payload:   []byte("test"),
		EventTime: et,
	})
	assert.Nil(t, err)

	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.Equal(t, et, msg.EventTime())
	assert.Equal(t, "test", string(msg.Payload()))
}

func TestConsumerWithoutEventTime(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := "test-without-event-time"
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
	})
	assert.Nil(t, err)
	defer consumer.Close()

	_, err = producer.Send(ctx, &ProducerMessage{
		Payload: []byte("test"),
	})
	assert.Nil(t, err)

	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.Equal(t, int64(0), msg.EventTime().UnixNano())
	assert.Equal(t, "test", string(msg.Payload()))
}

func TestConsumerFlow(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := "test-received-since-flow"
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:             topicName,
		SubscriptionName:  "sub-1",
		ReceiverQueueSize: 4,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	for msgNum := 0; msgNum < 100; msgNum++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d", msgNum)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	for msgNum := 0; msgNum < 100; msgNum++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", msgNum), string(msg.Payload()))
	}
}

func TestConsumerAck(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Shared,
	})
	assert.Nil(t, err)

	const N = 100

	for i := 0; i < N; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d", i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		if i < N/2 {
			// Only acks the first half of messages
			consumer.Ack(msg)
		}
	}

	consumer.Close()

	// Subscribe again
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// We should only receive the 2nd half of messages
	for i := N / 2; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		consumer.Ack(msg)
	}
}

func TestConsumerNoBatchCumulativeAck(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
		// disable batching
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Exclusive,
	})
	assert.Nil(t, err)

	const N = 100

	for i := 0; i < N; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d", i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		if i == N/2-1 {
			// cumulative acks the first half of messages
			assert.Nil(t, consumer.AckCumulative(msg))
		}
	}

	consumer.Close()

	// Subscribe again
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Exclusive,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// We should only receive the 2nd half of messages
	for i := N / 2; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		assert.Nil(t, consumer.Ack(msg))
	}
}

func TestConsumerBatchCumulativeAck(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	c1, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Exclusive,
	})
	assert.Nil(t, err)

	// c2 is used to test if previous batch can be acked
	// when cumulative ack the next batch message id
	c2, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-2",
		Type:             Exclusive,
	})
	assert.Nil(t, err)

	const N = 100

	// send a batch
	wg := sync.WaitGroup{}
	for i := 0; i < N; i++ {
		wg.Add(1)
		producer.SendAsync(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d", i))},
			func(_ MessageID, _ *ProducerMessage, e error) {
				assert.NoError(t, e)
				wg.Done()
			})
	}
	wg.Wait()

	err = producer.FlushWithCtx(context.Background())
	assert.NoError(t, err)

	// send another batch
	wg = sync.WaitGroup{}
	for i := N; i < 2*N; i++ {
		wg.Add(1)
		producer.SendAsync(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d", i))},
			func(_ MessageID, _ *ProducerMessage, e error) {
				assert.NoError(t, e)
				wg.Done()
			})
	}
	wg.Wait()

	for i := 0; i < 2*N; i++ {
		msg, err := c1.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		if i == N-1 {
			// cumulative ack the first half of messages
			err := c1.AckCumulative(msg)
			assert.Nil(t, err)
		} else if i == N {
			// the N+1 msg is in the second batch
			// cumulative ack it to test if the first batch can be acked
			err := c2.AckCumulative(msg)
			assert.Nil(t, err)
		}
	}

	c1.Close()
	c2.Close()

	// Subscribe again
	c1, err = client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Exclusive,
	})
	assert.Nil(t, err)
	defer c1.Close()

	// Subscribe again
	c2, err = client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-2",
		Type:             Exclusive,
	})
	assert.Nil(t, err)
	defer c2.Close()

	// We should only receive the 2nd half of messages
	for i := N; i < 2*N; i++ {
		msg, err := c1.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		c1.Ack(msg)
	}

	// We should only receive the 2nd half of messages
	for i := N; i < 2*N; i++ {
		msg, err := c2.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		c2.Ack(msg)
	}
}

func TestConsumerNack(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topicName,
		SubscriptionName:    "sub-1",
		Type:                Shared,
		NackRedeliveryDelay: 1 * time.Second,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	const N = 100

	for i := 0; i < N; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d", i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		if i%2 == 0 {
			// Only acks even messages
			consumer.Ack(msg)
		} else {
			// Fails to process odd messages
			consumer.Nack(msg)
		}
	}

	// Failed messages should be resent

	// We should only receive the odd messages
	for i := 1; i < N; i += 2 {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))

		consumer.Ack(msg)
	}
}

func TestNegativeAckPrecisionBitCnt(t *testing.T) {
	// Validate behavior across precision bits and default (nil -> 8)
	const delay = 300 * time.Millisecond // Tracker scans every 100ms (delay/3)
	ctx := context.Background()

	client, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer client.Close()

	// Helper to verify behavior for a given NackPrecisionBit and boundary bits.
	testPrecisionBitBehavior := func(nackPrecisionBit *int64, boundaryBits int64) {
		// Create topic, consumer and producer inside the function
		topicName := fmt.Sprintf("testNackPrecisionBit-%d-%d", boundaryBits, time.Now().UnixNano())
		consumer, err := client.Subscribe(ConsumerOptions{
			Topic:               topicName,
			SubscriptionName:    fmt.Sprintf("sub-%d", boundaryBits),
			Type:                Shared,
			NackRedeliveryDelay: delay,
			NackPrecisionBit:    nackPrecisionBit, // can be nil for default behavior
		})
		assert.Nil(t, err)
		defer consumer.Close()

		producer, err := client.CreateProducer(ProducerOptions{Topic: topicName})
		assert.Nil(t, err)
		defer producer.Close()

		// Align to the next window boundary based on boundaryBits
		windowMs := int64(1) << boundaryBits
		nowMs := time.Now().UnixMilli()
		nextBoundaryMs := ((nowMs / windowMs) + 1) * windowMs // Next boundary
		time.Sleep(time.Duration(nextBoundaryMs-nowMs) * time.Millisecond)

		// Send first message at the boundary
		content1 := fmt.Sprintf("msg1-p%d", boundaryBits)
		_, err = producer.Send(ctx, &ProducerMessage{Payload: []byte(content1)})
		assert.Nil(t, err)

		// Send second message around 3/4 into the window (still in same window)
		time.Sleep(time.Duration(windowMs*3/4) * time.Millisecond)
		content2 := fmt.Sprintf("msg2-p%d", boundaryBits)
		_, err = producer.Send(ctx, &ProducerMessage{Payload: []byte(content2)})
		assert.Nil(t, err)

		// Receive and nack both messages
		m1, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, content1, string(m1.Payload()))
		consumer.Nack(m1)
		m2, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, content2, string(m2.Payload()))
		consumer.Nack(m2)

		// Expected redelivery window considering precision and tracker tick
		expected := time.Now().Add(delay)
		deviation := time.Duration(windowMs) * time.Millisecond

		// Both should be redelivered in the same cycle
		rm1, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		redeliveryTime1 := time.Now()
		rm2, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		redeliveryTime2 := time.Now()

		// For both the default precision (nil) and precisionBit=8, boundaryBits is 8.
		// This checks that the default precisionBit is correctly set to 8,
		// and that its redelivery behavior matches a consumer explicitly configured with precisionBit=8.
		if boundaryBits == 8 {
			assert.InDelta(t, redeliveryTime1.UnixMilli(), redeliveryTime2.UnixMilli(), 1)
		}

		// Redelivery should occur within [expected-window, expected+buffer]
		minExpected := expected.Add(-deviation)
		maxExpected := expected.Add(150 * time.Millisecond)
		assert.GreaterOrEqual(t, redeliveryTime1.UnixMilli(), minExpected.UnixMilli())
		assert.LessOrEqual(t, redeliveryTime2.UnixMilli(), maxExpected.UnixMilli())

		consumer.Ack(rm1)
		consumer.Ack(rm2)
	}

	// Run for precision bits 1...8 with matching boundary bits
	for bits := int64(1); bits <= int64(8); bits++ {
		t.Run(fmt.Sprintf("PrecisionBits=%d", bits), func(_ *testing.T) {
			testPrecisionBitBehavior(ptr(bits), bits)
		})
	}

	// Default behavior (nil) should match precision bit 8
	t.Run("DefaultPrecisionBits=8", func(_ *testing.T) {
		testPrecisionBitBehavior(nil, int64(8))
	})
}

func TestConsumerCompression(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	// enable batching
	p1, err := client.CreateProducer(ProducerOptions{
		Topic:           topicName,
		CompressionType: LZ4,
	})
	assert.Nil(t, err)
	defer p1.Close()

	// disable batching
	p2, err := client.CreateProducer(ProducerOptions{
		Topic:           topicName,
		CompressionType: LZ4,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer p2.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
	})
	assert.Nil(t, err)
	defer consumer.Close()

	const N = 100

	for i := 0; i < N; i++ {
		if _, err := p1.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d-batching-enabled", i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < N; i++ {
		if _, err := p2.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d-batching-disabled", i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d-batching-enabled", i), string(msg.Payload()))
		consumer.Ack(msg)
	}

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d-batching-disabled", i), string(msg.Payload()))
		consumer.Ack(msg)
	}
}

func TestConsumerMultiCompressions(t *testing.T) {
	type testProvider struct {
		name            string
		compressionType CompressionType
	}

	providers := []testProvider{
		{"zlib", ZLib},
		{"lz4", LZ4},
		{"zstd", ZSTD},
		{"snappy", SNAPPY},
	}

	for _, provider := range providers {
		p := provider
		t.Run(p.name, func(t *testing.T) {
			client, err := NewClient(ClientOptions{
				URL: lookupURL,
			})

			assert.Nil(t, err)
			defer client.Close()

			batchTopic, nonBatchTopic := newTopicName(), newTopicName()
			ctx := context.Background()

			// enable batching
			batchProducer, err := client.CreateProducer(ProducerOptions{
				Topic:           batchTopic,
				CompressionType: p.compressionType,
				DisableBatching: false,
			})
			assert.Nil(t, err)
			defer batchProducer.Close()

			batchConsumer, err := client.Subscribe(ConsumerOptions{
				Topic:            batchTopic,
				SubscriptionName: "sub-1",
			})
			assert.Nil(t, err)
			defer batchConsumer.Close()

			const N = 100
			for i := 0; i < N; i++ {
				batchProducer.SendAsync(ctx, &ProducerMessage{
					Payload: []byte(fmt.Sprintf("msg-content-%d-batching-enabled", i)),
				}, func(_ MessageID, _ *ProducerMessage, err error) {
					assert.Nil(t, err)
				})
			}

			for i := 0; i < N; i++ {
				msg, err := batchConsumer.Receive(ctx)
				assert.Nil(t, err)
				assert.Equal(t, fmt.Sprintf("msg-content-%d-batching-enabled", i), string(msg.Payload()))
				batchConsumer.Ack(msg)
			}

			// disable batching
			nonBatchProducer, err := client.CreateProducer(ProducerOptions{
				Topic:           nonBatchTopic,
				CompressionType: p.compressionType,
				DisableBatching: true,
			})
			assert.Nil(t, err)
			defer nonBatchProducer.Close()

			nonBatchConsumer, err := client.Subscribe(ConsumerOptions{
				Topic:            nonBatchTopic,
				SubscriptionName: "sub-1",
			})
			assert.Nil(t, err)
			defer nonBatchConsumer.Close()

			for i := 0; i < N; i++ {
				if _, err := nonBatchProducer.Send(ctx, &ProducerMessage{
					Payload: []byte(fmt.Sprintf("msg-content-%d-batching-disabled", i)),
				}); err != nil {
					t.Fatal(err)
				}
			}

			for i := 0; i < N; i++ {
				msg, err := nonBatchConsumer.Receive(ctx)
				assert.Nil(t, err)
				assert.Equal(t, fmt.Sprintf("msg-content-%d-batching-disabled", i), string(msg.Payload()))
				nonBatchConsumer.Ack(msg)
			}
		})
	}
}

func TestConsumerCompressionWithBatches(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:                   topicName,
		CompressionType:         ZLib,
		BatchingMaxPublishDelay: 1 * time.Minute,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
	})
	assert.Nil(t, err)
	defer consumer.Close()

	const N = 100

	for i := 0; i < N; i++ {
		producer.SendAsync(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d", i)),
		}, nil)
	}

	producer.FlushWithCtx(context.Background())

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))
		consumer.Ack(msg)
	}
}

func TestConsumerSeek(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topicName,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topicName,
		SubscriptionName:        "sub-1",
		StartMessageIDInclusive: true,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// Use value bigger than 1000 to full-fill queue channel with size 1000 and message channel with size 10
	const N = 1100
	var seekID MessageID
	for i := 0; i < N; i++ {
		id, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)

		if i == N-50 {
			seekID = id
		}
	}

	// Don't consume all messages so some stay in queues
	for i := 0; i < N-20; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("hello-%d", i), string(msg.Payload()))
		consumer.Ack(msg)
	}

	err = consumer.Seek(seekID)
	assert.Nil(t, err)

	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.Equal(t, fmt.Sprintf("hello-%d", N-50), string(msg.Payload()))
}

func TestConsumerSeekEarliestOnNonPartitionedTopic(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	require.NoError(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	require.NoError(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
	})
	require.NoError(t, err)
	defer consumer.Close()

	const N = 10
	for i := 0; i < N; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		require.NoError(t, err)
	}

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		require.NoError(t, err)
		require.NoError(t, consumer.Ack(msg))
	}

	require.NoError(t, consumer.Seek(EarliestMessageID()))

	receiveCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	msg, err := consumer.Receive(receiveCtx)
	require.NoError(t, err)
	assert.Equal(t, "hello-0", string(msg.Payload()))
}

func TestConsumerSeekByTime(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topicName,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "my-sub",
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// Use value bigger than 1000 to full-fill queue channel with size 1000 and message channel with size 10
	const N = 1100
	resetTimeStr := "100s"
	retentionTimeInSecond, err := internal.ParseRelativeTimeInSeconds(resetTimeStr)
	assert.Nil(t, err)

	for i := 0; i < N; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
	}

	// Don't consume all messages so some stay in queues
	for i := 0; i < N-20; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("hello-%d", i), string(msg.Payload()))
		consumer.Ack(msg)
	}

	currentTimestamp := time.Now()
	err = consumer.SeekByTime(currentTimestamp.Add(-retentionTimeInSecond))
	assert.Nil(t, err)

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("hello-%d", i), string(msg.Payload()))
		consumer.Ack(msg)
	}
}

func TestConsumerMetadata(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	topic := newTopicName()
	props := map[string]string{
		"key1": "value1",
	}
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Properties:       props,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	stats, err := topicStats(topic)
	if err != nil {
		t.Fatal(err)
	}
	subs := stats["subscriptions"].(map[string]interface{})
	cons := subs["my-sub"].(map[string]interface{})["consumers"].([]interface{})[0].(map[string]interface{})
	meta := cons["metadata"].(map[string]interface{})
	assert.Equal(t, len(props), len(meta))
	for k, v := range props {
		mv := meta[k].(string)
		assert.Equal(t, v, mv)
	}
}

// Test for issue #140
// Don't block on receive if the consumer has been closed
func TestConsumerReceiveErrAfterClose(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	topicName := newTopicName()
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "my-sub",
	})
	if err != nil {
		t.Fatal(err)
	}
	consumer.Close()

	errorCh := make(chan error)
	go func() {
		_, err = consumer.Receive(context.Background())
		errorCh <- err
	}()
	select {
	case <-time.After(200 * time.Millisecond):
	case err = <-errorCh:
	}
	assert.Equal(t, ConsumerClosed, err.(*Error).result)
}

func TestDLQ(t *testing.T) {
	DLQWithProducerOptions(t, nil)
}

func TestDLQWithProducerOptions(t *testing.T) {
	DLQWithProducerOptions(t,
		&ProducerOptions{
			BatchingMaxPublishDelay: 100 * time.Millisecond,
			BatchingMaxSize:         64 * 1024,
			CompressionType:         ZLib,
		})
}

func DLQWithProducerOptions(t *testing.T, prodOpt *ProducerOptions) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	dlqTopic := newTopicName()
	// create consumer on the DLQ topic to verify the routing
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            dlqTopic,
		SubscriptionName: "dlq",
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	topic := newTopicName()
	ctx := context.Background()

	// create consumer
	dlqPolicy := DLQPolicy{
		MaxDeliveries:   3,
		DeadLetterTopic: dlqTopic,
	}
	if prodOpt != nil {
		dlqPolicy.ProducerOptions = *prodOpt
	}
	sub, consumerName := "my-sub", "my-consumer"

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topic,
		SubscriptionName:    sub,
		NackRedeliveryDelay: 1 * time.Second,
		Type:                Shared,
		DLQ:                 &dlqPolicy,
		Name:                consumerName,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send 10 messages
	eventTimeList := make([]time.Time, 10)
	msgIDList := make([]string, 10)
	msgKeyList := make([]string, 10)
	for i := 0; i < 10; i++ {
		eventTime := time.Now()
		eventTimeList[i] = eventTime
		msgKeyList[i] = fmt.Sprintf("key-%d", i)
		msgID, err := producer.Send(ctx, &ProducerMessage{
			Payload:     []byte(fmt.Sprintf("hello-%d", i)),
			Key:         fmt.Sprintf("key-%d", i),
			OrderingKey: fmt.Sprintf("key-%d", i),
			EventTime:   eventTime,
			Properties: map[string]string{
				"key": fmt.Sprintf("key-%d", i),
			},
		})
		if err != nil {
			log.Fatal(err)
		}
		msgIDList[i] = msgID.String()
	}

	// receive 10 messages and only ack half-of-them
	for i := 0; i < 10; i++ {
		msg, _ := consumer.Receive(context.Background())

		if i%2 == 0 {
			// ack message
			consumer.Ack(msg)
		} else {
			consumer.Nack(msg)
		}
	}

	// Receive the unacked messages other 2 times, failing at processing
	for i := 0; i < 2; i++ {
		for i := 0; i < 5; i++ {
			msg, _ := consumer.Receive(context.Background())
			consumer.Nack(msg)
		}
	}

	// 5 Messages should now be routed to the DLQ
	for i := 0; i < 5; i++ {
		ctx, canc := context.WithTimeout(context.Background(), 5*time.Second)
		defer canc()
		msg, err := dlqConsumer.Receive(ctx)
		assert.NoError(t, err)
		expectedMsgIdx := 2*i + 1

		expectMsg := fmt.Sprintf("hello-%d", expectedMsgIdx)
		assert.Equal(t, []byte(expectMsg), msg.Payload())

		// check dlq produceName
		regex := regexp.MustCompile(fmt.Sprintf("%s-%s-%s-[a-z]{5}-DLQ", topic, sub, consumerName))
		assert.True(t, regex.MatchString(msg.ProducerName()))

		// check original messageId
		assert.NotEmpty(t, msg.Properties()[PropertyOriginMessageID])
		assert.Equal(t, msgIDList[expectedMsgIdx], msg.Properties()[PropertyOriginMessageID])
		// the deprecated legacy key is still written for compatibility with older readers
		assert.Equal(t, msg.Properties()[PropertyOriginMessageID], msg.Properties()[SysPropertyOriginMessageID])

		// check original topic
		assert.Contains(t, msg.Properties()[SysPropertyRealTopic], topic)

		// check original key
		assert.NotEmpty(t, msg.Key())
		assert.Equal(t, msgKeyList[expectedMsgIdx], msg.Key())
		assert.NotEmpty(t, msg.OrderingKey())
		assert.Equal(t, msgKeyList[expectedMsgIdx], msg.OrderingKey())
		assert.NotEmpty(t, msg.Properties()["key"])
		assert.Equal(t, msg.Key(), msg.Properties()["key"])

		//	check original event time
		//	Broker will ignore event time microsecond(us) level precision,
		//	so that we need to check eventTime precision in millisecond level
		assert.NotEqual(t, 0, msg.EventTime())
		assert.True(t, eventTimeList[expectedMsgIdx].Sub(msg.EventTime()).Abs() < 2*time.Millisecond)
	}

	// No more messages on the DLQ
	ctx, canc := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer canc()
	msg, err := dlqConsumer.Receive(ctx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// No more messages on regular consumer
	ctx, canc = context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer canc()
	msg, err = consumer.Receive(ctx)
	assert.Error(t, err)
	assert.Nil(t, msg)
}
func TestDeadLetterTopicWithInitialSubscription(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/" + newTopicName()
	dlqSub, sub, consumerName := "init-sub", "my-sub", "my-consumer"
	dlqTopic := fmt.Sprintf("%s-%s-DLQ", topic, sub)
	ctx := context.Background()

	// create consumer
	maxRedeliveryCount, sendMessages := 1, 100

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topic,
		SubscriptionName:    sub,
		NackRedeliveryDelay: 1 * time.Second,
		Type:                Shared,
		DLQ: &DLQPolicy{
			MaxDeliveries:           uint32(maxRedeliveryCount),
			DeadLetterTopic:         dlqTopic,
			InitialSubscriptionName: dlqSub,
		},
		Name:              consumerName,
		ReceiverQueueSize: sendMessages,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send messages
	for i := 0; i < sendMessages; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		}); err != nil {
			log.Fatal(err)
		}
	}

	// nack all messages
	for i := 0; i < sendMessages*(maxRedeliveryCount+1); i++ {
		ctx, canc := context.WithTimeout(context.Background(), 3*time.Second)
		defer canc()
		msg, _ := consumer.Receive(ctx)
		if msg == nil {
			break
		}
		consumer.Nack(msg)
	}

	// create dlq consumer
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            dlqTopic,
		SubscriptionName: dlqSub,
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	for i := 0; i < sendMessages; i++ {
		ctx, canc := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer canc()
		msg, err := dlqConsumer.Receive(ctx)
		assert.Nil(t, err)
		assert.NotNil(t, msg)
		err = dlqConsumer.Ack(msg)
		assert.Nil(t, err)
	}

	// No more messages on the DLQ
	ctx, canc := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer canc()
	msg, err := dlqConsumer.Receive(ctx)
	assert.Error(t, err)
	assert.Nil(t, msg)

}

func TestWithoutDeadLetterTopicDeadLetterTopicProducerName(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/" + newTopicName()
	subscriptionName := "default"
	consumerName := "my-consumer"

	dlqTopic := fmt.Sprintf("%s-%s-DLQ", topic, subscriptionName)
	rlqTopic := fmt.Sprintf("%s-%s-RLQ", topic, subscriptionName)

	producerName := "producer-name"
	RLQProducerName := "rlq-producer-name"
	DLQProducerName := "dlq-producer-name"

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topic,
		SubscriptionName:    subscriptionName,
		NackRedeliveryDelay: 1 * time.Millisecond,
		Type:                Shared,
		DLQ: &DLQPolicy{
			MaxDeliveries:               1,
			RetryLetterTopic:            rlqTopic,
			DeadLetterTopic:             dlqTopic,
			DeadLetterTopicProducerName: DLQProducerName,
			ProducerOptions: ProducerOptions{
				Topic: rlqTopic,
				Name:  RLQProducerName,
			},
		},
		Name:        consumerName,
		RetryEnable: true,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Name:  producerName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	_, err = producer.Send(ctx, &ProducerMessage{
		Payload: []byte("hello-0"),
	})
	assert.Nil(t, err)

	// Validate the name of the original producer
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.NotNil(t, msg)
	assert.Equal(t, msg.ProducerName(), producerName)
	consumer.ReconsumeLater(msg, 0)

	// Validate the name of the RLQ producer
	msg, err = consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.NotNil(t, msg)
	assert.Equal(t, msg.ProducerName(), RLQProducerName)

	// Create the DLQ consumer before the nack, so that its subscription exists
	// when the message is routed to the DLQ.
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            dlqTopic,
		SubscriptionName: subscriptionName,
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	consumer.Nack(msg)

	// Validate the name of the DLQ producer
	msg, err = dlqConsumer.Receive(ctx)
	require.NoError(t, err)
	require.NotNil(t, msg)
	defer dlqConsumer.Nack(msg)

	assert.Equal(t, msg.ProducerName(), DLQProducerName)
}

func TestWithDeadLetterTopicDeadLetterTopicProducerName(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/" + newTopicName()
	subscriptionName := "default"
	consumerName := "my-consumer"

	dlqTopic := fmt.Sprintf("%s-%s-DLQ", topic, subscriptionName)
	rlqTopic := fmt.Sprintf("%s-%s-RLQ", topic, subscriptionName)

	producerName := "producer-name"
	RLQProducerName := "rlq-producer-name"

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topic,
		SubscriptionName:    subscriptionName,
		NackRedeliveryDelay: 1 * time.Millisecond,
		Type:                Shared,
		DLQ: &DLQPolicy{
			MaxDeliveries:    1,
			RetryLetterTopic: rlqTopic,
			DeadLetterTopic:  dlqTopic,
			// Set no producer name for the DLQ explicitly
			DeadLetterTopicProducerName: "",
			ProducerOptions: ProducerOptions{
				Topic: rlqTopic,
				Name:  RLQProducerName,
			},
		},
		Name:        consumerName,
		RetryEnable: true,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Name:  producerName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	_, err = producer.Send(ctx, &ProducerMessage{
		Payload: []byte("hello-0"),
	})
	assert.Nil(t, err)

	// Validate the name of the original producer
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.NotNil(t, msg)
	assert.Equal(t, msg.ProducerName(), producerName)
	consumer.ReconsumeLater(msg, 0)

	// Validate the name of the RLQ producer
	msg, err = consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.NotNil(t, msg)
	assert.Equal(t, msg.ProducerName(), RLQProducerName)

	// Create the DLQ consumer before the nack, so that its subscription exists
	// when the message is routed to the DLQ.
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            dlqTopic,
		SubscriptionName: subscriptionName,
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	consumer.Nack(msg)

	// Validate the name of the DLQ producer
	msg, err = dlqConsumer.Receive(ctx)
	require.NoError(t, err)
	require.NotNil(t, msg)
	defer dlqConsumer.Nack(msg)

	regex := regexp.MustCompile(fmt.Sprintf("%s-%s-%s-[a-z]{5}-DLQ", topic, subscriptionName, consumerName))
	assert.True(t, regex.MatchString(msg.ProducerName()))
}

func TestDLQMultiTopics(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	dlqTopic := newTopicName()
	// create consumer on the DLQ topic to verify the routing
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            dlqTopic,
		SubscriptionName: "dlq",
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	topicPrefix := newTopicName()
	topics := make([]string, 10)

	for i := 0; i < 10; i++ {
		topics[i] = fmt.Sprintf("%s-%d", topicPrefix, i)
	}

	ctx := context.Background()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topics:              topics,
		SubscriptionName:    "my-sub",
		NackRedeliveryDelay: 1 * time.Second,
		Type:                Shared,
		DLQ: &DLQPolicy{
			MaxDeliveries:   3,
			DeadLetterTopic: dlqTopic,
			ProducerOptions: ProducerOptions{
				BatchingMaxPublishDelay: 100 * time.Millisecond,
			},
		},
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create one producer for each topic
	producers := make([]Producer, 10)
	for i, topic := range topics {
		producer, err := client.CreateProducer(ProducerOptions{
			Topic: topic,
		})
		assert.Nil(t, err)

		producers[i] = producer
	}

	// send 10 messages
	for i := 0; i < 10; i++ {
		if _, err := producers[i].Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		}); err != nil {
			log.Fatal(err)
		}
	}

	// receive 10 messages and only ack half-of-them
	for i := 0; i < 10; i++ {
		msg, _ := consumer.Receive(context.Background())

		if i%2 == 0 {
			// ack message
			consumer.Ack(msg)
		} else {
			consumer.Nack(msg)
		}
	}

	// Receive the unacked messages other 2 times, failing at processing
	for i := 0; i < 2; i++ {
		for i := 0; i < 5; i++ {
			msg, _ := consumer.Receive(context.Background())
			consumer.Nack(msg)
		}
	}

	// 5 Messages should now be routed to the DLQ
	for i := 0; i < 5; i++ {
		ctx, canc := context.WithTimeout(context.Background(), 5*time.Second)
		defer canc()
		_, err := dlqConsumer.Receive(ctx)
		assert.NoError(t, err)
	}

	// No more messages on the DLQ
	ctx, canc := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer canc()
	msg, err := dlqConsumer.Receive(ctx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// No more messages on regular consumer
	ctx, canc = context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer canc()
	msg, err = consumer.Receive(ctx)
	assert.Error(t, err)
	assert.Nil(t, msg)
}

func TestRLQ(t *testing.T) {
	topic := newTopicName()
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/" + topic + "/partitions"
	makeHTTPCall(t, http.MethodPut, testURL, "3")

	subName := fmt.Sprintf("sub01-%d", time.Now().Unix())
	consumerName := "my-consumer"
	maxRedeliveries := 2
	N := 100
	ctx := context.Background()

	client, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer client.Close()

	// 1. Pre-produce N messages
	producer, err := client.CreateProducer(ProducerOptions{Topic: topic})
	assert.Nil(t, err)
	defer producer.Close()

	eventTimeList := make([]time.Time, N)
	msgIDList := make([]string, N)
	msgKeyList := make([]string, N)
	for i := 0; i < N; i++ {
		eventTime := time.Now()
		eventTimeList[i] = eventTime
		msgKeyList[i] = fmt.Sprintf("key-%d", i)
		msgID, err := producer.Send(ctx, &ProducerMessage{
			Payload:     []byte(fmt.Sprintf("MESSAGE_%d", i)),
			Key:         fmt.Sprintf("key-%d", i),
			OrderingKey: fmt.Sprintf("key-%d", i),
			EventTime:   eventTime,
			Properties: map[string]string{
				"key": fmt.Sprintf("key-%d", i),
			},
		})
		assert.Nil(t, err)
		msgIDList[i] = msgID.String()
	}

	// 2. Create consumer on the Retry Topic to reconsume N messages (maxRedeliveries+1) times
	rlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            subName,
		Name:                        consumerName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
		DLQ: &DLQPolicy{
			MaxDeliveries: uint32(maxRedeliveries),
		},
		RetryEnable:         true,
		NackRedeliveryDelay: 1 * time.Second,
	})
	assert.Nil(t, err)
	defer rlqConsumer.Close()

	rlqReceived := 0
	for rlqReceived < N*(maxRedeliveries+1) {
		msg, err := rlqConsumer.Receive(ctx)
		assert.Nil(t, err)
		if _, ok := msg.Properties()[SysPropertyReconsumeTimes]; ok {
			// retry messages carry the origin id under both the standard and the legacy key
			assert.Contains(t, msgIDList, msg.Properties()[PropertyOriginMessageID])
			assert.Equal(t, msg.Properties()[PropertyOriginMessageID], msg.Properties()[SysPropertyOriginMessageID])
		}
		rlqConsumer.ReconsumeLater(msg, 1*time.Second)
		rlqReceived++
	}
	fmt.Println("retry consumed:", rlqReceived) // 300

	// No more messages on the Retry Topic
	rlqCtx, rlqCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer rlqCancel()
	msg, err := rlqConsumer.Receive(rlqCtx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// 3. Create consumer on the DLQ topic to verify the routing
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "persistent://public/default/" + topic + "-" + subName + "-DLQ",
		SubscriptionName:            subName,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	dlqReceived := 0
	for dlqReceived < N {
		msg, err := dlqConsumer.Receive(ctx)
		//	check original messageId
		//	we create a topic with three partitions,
		//	so that messages maybe not be received as the same order as we produced
		assert.NotEmpty(t, msg.Properties()[PropertyOriginMessageID])
		assert.Contains(t, msgIDList, msg.Properties()[PropertyOriginMessageID])
		// the deprecated legacy key is still written for compatibility with older readers
		assert.Equal(t, msg.Properties()[PropertyOriginMessageID], msg.Properties()[SysPropertyOriginMessageID])

		// check original topic
		assert.Contains(t, msg.Properties()[SysPropertyRealTopic], topic)

		// check original key
		assert.NotEmpty(t, msg.Key())
		assert.Contains(t, msgKeyList, msg.Key())
		assert.NotEmpty(t, msg.OrderingKey())
		assert.Contains(t, msgKeyList, msg.OrderingKey())
		assert.NotEmpty(t, msg.Properties()["key"])
		assert.Equal(t, msg.Key(), msg.Properties()["key"])

		// check original event time
		assert.NotEqual(t, 0, msg.EventTime())
		//	check original event time
		//	Broker will ignore event time microsecond(us) level precision,
		//	so that we need to check eventTime precision in millisecond level
		assert.LessOrEqual(t, eventTimeList[0].Add(-2*time.Millisecond), msg.EventTime())
		assert.LessOrEqual(t, msg.EventTime(), eventTimeList[N-1].Add(2*time.Millisecond))

		// check dlq produceName
		regex := regexp.MustCompile(fmt.Sprintf("%s-%s-%s-[a-z]{5}-DLQ", topic, subName, consumerName))
		assert.True(t, regex.MatchString(msg.ProducerName()))

		assert.Nil(t, err)
		dlqConsumer.Ack(msg)
		dlqReceived++
	}
	fmt.Println("dlq received:", dlqReceived) // 100

	// No more messages on the DLQ Topic
	dlqCtx, dlqCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer dlqCancel()
	msg, err = dlqConsumer.Receive(dlqCtx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// 4. No more messages for same subscription
	checkConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            subName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer checkConsumer.Close()

	checkCtx, checkCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer checkCancel()
	checkMsg, err := checkConsumer.Receive(checkCtx)
	assert.Error(t, err)
	assert.Nil(t, checkMsg)
}

func TestRLQWithCustomProperties(t *testing.T) {
	topic := newTopicName()
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/" + topic + "/partitions"
	makeHTTPCall(t, http.MethodPut, testURL, "3")

	subName := fmt.Sprintf("sub01-%d", time.Now().Unix())
	maxRedeliveries := 2
	N := 100
	ctx := context.Background()

	client, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer client.Close()

	// 1. Pre-produce N messages
	producer, err := client.CreateProducer(ProducerOptions{Topic: topic})
	assert.Nil(t, err)
	defer producer.Close()

	for i := 0; i < N; i++ {
		_, err = producer.Send(ctx, &ProducerMessage{Payload: []byte(fmt.Sprintf("MESSAGE_%d", i))})
		assert.Nil(t, err)
	}

	// 2. Create consumer on the Retry Topic to reconsume N messages (maxRedeliveries+1) times
	rlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            subName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
		DLQ: &DLQPolicy{
			MaxDeliveries: uint32(maxRedeliveries),
		},
		RetryEnable:         true,
		NackRedeliveryDelay: 1 * time.Second,
	})
	assert.Nil(t, err)
	defer rlqConsumer.Close()

	rlqReceived := 0
	for rlqReceived < N*(maxRedeliveries+1) {
		msg, err := rlqConsumer.Receive(ctx)
		assert.Nil(t, err)

		if msg.RedeliveryCount() > 0 {
			msgProps := msg.Properties()

			value, ok := msgProps["custom-key-1"]
			assert.True(t, ok)
			if ok {
				assert.Equal(t, value, "custom-value-1")
			}

			rlqConsumer.ReconsumeLater(msg, 1*time.Second)
		} else {
			customProps := map[string]string{
				"custom-key-1": "custom-val-1",
			}
			rlqConsumer.ReconsumeLaterWithCustomProperties(msg, customProps, 1*time.Second)
		}

		rlqReceived++
	}
	fmt.Println("retry consumed:", rlqReceived) // 300

	// No more messages on the Retry Topic
	rlqCtx, rlqCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer rlqCancel()
	msg, err := rlqConsumer.Receive(rlqCtx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// 3. Create consumer on the DLQ topic to verify the routing
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "persistent://public/default/" + topic + "-" + subName + "-DLQ",
		SubscriptionName:            subName,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	dlqReceived := 0
	for dlqReceived < N {
		msg, err := dlqConsumer.Receive(ctx)
		assert.Nil(t, err)
		dlqConsumer.Ack(msg)
		dlqReceived++
	}
	fmt.Println("dlq received:", dlqReceived) // 100

	// No more messages on the DLQ Topic
	dlqCtx, dlqCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer dlqCancel()
	msg, err = dlqConsumer.Receive(dlqCtx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// 4. No more messages for same subscription
	checkConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            subName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer checkConsumer.Close()

	checkCtx, checkCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer checkCancel()
	checkMsg, err := checkConsumer.Receive(checkCtx)
	assert.Error(t, err)
	assert.Nil(t, checkMsg)
}

// Test function to test Retry Logic with Custom Properties and Event Time
func TestRLQWithCustomPropertiesEventTime(t *testing.T) {
	topic := newTopicName()
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/" + topic + "/partitions"
	makeHTTPCall(t, http.MethodPut, testURL, "3")

	subName := fmt.Sprintf("sub01-%d", time.Now().Unix())
	maxRedeliveries := 2
	ctx := context.Background()

	client, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer client.Close()

	// 1. Create producer and send a message with custom event time
	producer, err := client.CreateProducer(ProducerOptions{Topic: topic})
	assert.Nil(t, err)
	defer producer.Close()

	expectedEventTime := timeFromUnixTimestampMillis(uint64(1565161612000)) // Custom event time
	_, err = producer.Send(ctx, &ProducerMessage{
		Payload:   []byte("MESSAGE_WITH_EVENT_TIME"),
		EventTime: expectedEventTime,
	})
	assert.Nil(t, err)

	// 2. Create consumer on the Retry Topic
	rlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            subName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
		DLQ: &DLQPolicy{
			MaxDeliveries: uint32(maxRedeliveries),
		},
		RetryEnable:         true,
		NackRedeliveryDelay: 1 * time.Second,
	})
	assert.Nil(t, err)
	defer rlqConsumer.Close()

	// 3. Receive the original message and verify event time
	msg, err := rlqConsumer.Receive(ctx)
	assert.Nil(t, err)
	assert.Equal(t, expectedEventTime.Unix(), msg.EventTime().Unix(),
		"Original message should have the expected event time")

	// 4. ReconsumeLater with custom properties and verify event time is preserved
	customProps := map[string]string{
		"custom-key-1": "custom-value-1",
	}
	rlqConsumer.ReconsumeLaterWithCustomProperties(msg, customProps, 1*time.Second)

	// 5. Receive the reconsumed message and verify event time is preserved
	retryMsg, err := rlqConsumer.Receive(ctx)
	assert.Nil(t, err)
	assert.Equal(t, expectedEventTime.Unix(), retryMsg.EventTime().Unix(),
		"Reconsumed message should preserve the original event time")

	// 6. Verify custom properties are also preserved
	msgProps := retryMsg.Properties()
	value, ok := msgProps["custom-key-1"]
	assert.True(t, ok, "Custom property should be present")
	assert.Equal(t, "custom-value-1", value, "Custom property value should match")

	// 7. Clean up - ack the message to avoid further redeliveries
	rlqConsumer.Ack(retryMsg)
}

func TestAckWithResponse(t *testing.T) {
	now := time.Now().Unix()
	topic01 := fmt.Sprintf("persistent://public/default/topic-%d-01", now)
	ctx := context.Background()

	client, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer client.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic01,
		SubscriptionName:            "my-sub",
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
		AckWithResponse:             true,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	producer01, err := client.CreateProducer(ProducerOptions{Topic: topic01})
	assert.Nil(t, err)
	defer producer01.Close()
	for i := 0; i < 10; i++ {
		_, err = producer01.Send(ctx, &ProducerMessage{Payload: []byte(fmt.Sprintf("MSG_01_%d", i))})
		assert.Nil(t, err)
	}

	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		err = consumer.Ack(msg)
		assert.Nil(t, err)
	}
}

func TestCumulativeAckWithResponse(t *testing.T) {
	now := time.Now().Unix()
	topic01 := fmt.Sprintf("persistent://public/default/topic-%d-01", now)
	ctx := context.Background()

	client, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer client.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic01,
		SubscriptionName:            "my-sub",
		Type:                        Exclusive,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
		AckWithResponse:             true,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	producer01, err := client.CreateProducer(ProducerOptions{Topic: topic01})
	assert.Nil(t, err)
	defer producer01.Close()
	for i := 0; i < 10; i++ {
		_, err = producer01.Send(ctx, &ProducerMessage{Payload: []byte(fmt.Sprintf("MSG_01_%d", i))})
		assert.Nil(t, err)
	}

	var msg Message
	for i := 0; i < 10; i++ {
		msg, err = consumer.Receive(ctx)
		assert.Nil(t, err)
	}

	err = consumer.AckCumulative(msg)
	assert.Nil(t, err)
}

func TestRLQMultiTopics(t *testing.T) {
	now := time.Now().Unix()
	topic01 := fmt.Sprintf("persistent://public/default/topic-%d-1", now)
	topic02 := fmt.Sprintf("topic-%d-2", now)
	topics := []string{topic01, topic02}

	subName := fmt.Sprintf("sub01-%d", time.Now().Unix())
	consumerName := "my-consumer"
	maxRedeliveries := 2
	N := 100
	ctx := context.Background()

	client, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer client.Close()

	// subscribe multi topics with Retry Topics
	rlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topics:                      topics,
		SubscriptionName:            subName,
		Name:                        consumerName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
		DLQ:                         &DLQPolicy{MaxDeliveries: uint32(maxRedeliveries)},
		RetryEnable:                 true,
		NackRedeliveryDelay:         1 * time.Second,
	})
	assert.Nil(t, err)
	defer rlqConsumer.Close()

	// subscribe DLQ Topic
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topics[0] + "-" + subName + "-DLQ",
		SubscriptionName:            subName,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	// create multi producers
	producer01, err := client.CreateProducer(ProducerOptions{Topic: topic01})
	assert.Nil(t, err)
	defer producer01.Close()

	producer02, err := client.CreateProducer(ProducerOptions{Topic: topic02})
	assert.Nil(t, err)
	defer producer02.Close()

	// 1. Pre-produce N messages for every topic
	for i := 0; i < N; i++ {
		_, err = producer01.Send(ctx, &ProducerMessage{Payload: []byte(fmt.Sprintf("MSG_01_%d", i))})
		assert.Nil(t, err)
		_, err = producer02.Send(ctx, &ProducerMessage{Payload: []byte(fmt.Sprintf("MSG_02_%d", i))})
		assert.Nil(t, err)
	}

	// 2. Create consumer on the Retry Topics to reconsume 2*N messages (maxRedeliveries+1) times
	rlqReceived := 0
	for rlqReceived < 2*N*(maxRedeliveries+1) {
		msg, err := rlqConsumer.Receive(ctx)
		assert.Nil(t, err)
		rlqConsumer.ReconsumeLater(msg, 1*time.Second)
		rlqReceived++
	}
	fmt.Println("retry consumed:", rlqReceived) // 600

	// No more messages on the Retry Topic
	rlqCtx, rlqCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer rlqCancel()
	msg, err := rlqConsumer.Receive(rlqCtx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// 3. Create consumer on the DLQ topic to verify the routing
	dlqReceived := 0
	// check dlq produceName
	regex := regexp.MustCompile(fmt.Sprintf("%s-%s-%s-[a-z]{5}-DLQ", "", subName, consumerName))
	for dlqReceived < 2*N {
		msg, err := dlqConsumer.Receive(ctx)
		assert.Nil(t, err)
		assert.True(t, regex.MatchString(msg.ProducerName()))
		dlqConsumer.Ack(msg)
		dlqReceived++
	}
	fmt.Println("dlq received:", dlqReceived) // 200

	// No more messages on the DLQ Topic
	dlqCtx, dlqCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer dlqCancel()
	msg, err = dlqConsumer.Receive(dlqCtx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// 4. No more messages for same subscription
	checkConsumer, err := client.Subscribe(ConsumerOptions{
		Topics:                      []string{topic01, topic02},
		SubscriptionName:            subName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer checkConsumer.Close()

	timeoutCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	checkMsg, err := checkConsumer.Receive(timeoutCtx)
	assert.Error(t, err)
	assert.Nil(t, checkMsg)
}

func TestRLQSpecifiedPartitionTopic(t *testing.T) {
	topic := newTopicName()
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/" + topic + "/partitions"
	makeHTTPCall(t, http.MethodPut, testURL, "1")

	normalTopic := "persistent://public/default/" + topic
	partitionTopic := normalTopic + "-partition-0"

	subName := fmt.Sprintf("sub01-%d", time.Now().Unix())
	maxRedeliveries := 2
	N := 100
	ctx := context.Background()

	client, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer client.Close()

	// subscribe topic with partition
	rlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       partitionTopic,
		SubscriptionName:            subName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
		DLQ:                         &DLQPolicy{MaxDeliveries: uint32(maxRedeliveries)},
		RetryEnable:                 true,
		NackRedeliveryDelay:         1 * time.Second,
	})
	assert.Nil(t, err)
	defer rlqConsumer.Close()

	// subscribe DLQ Topic
	dlqConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       normalTopic + "-" + subName + "-DLQ",
		SubscriptionName:            subName,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer dlqConsumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{Topic: normalTopic})
	assert.Nil(t, err)
	defer producer.Close()

	// 1. Pre-produce N messages
	for i := 0; i < N; i++ {
		_, err = producer.Send(ctx, &ProducerMessage{Payload: []byte(fmt.Sprintf("MSG_01_%d", i))})
		assert.Nil(t, err)
	}

	// 2. Create consumer on the Retry Topics to reconsume N messages (maxRedeliveries+1) times
	rlqReceived := 0
	for rlqReceived < N*(maxRedeliveries+1) {
		msg, err := rlqConsumer.Receive(ctx)
		assert.Nil(t, err)
		rlqConsumer.ReconsumeLater(msg, 1*time.Second)
		rlqReceived++
	}
	fmt.Println("retry consumed:", rlqReceived) // 300

	// No more messages on the Retry Topic
	rlqCtx, rlqCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer rlqCancel()
	msg, err := rlqConsumer.Receive(rlqCtx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// 3. Create consumer on the DLQ topic to verify the routing
	dlqReceived := 0
	for dlqReceived < N {
		msg, err := dlqConsumer.Receive(ctx)
		assert.Nil(t, err)
		dlqConsumer.Ack(msg)
		dlqReceived++
	}
	fmt.Println("dlq received:", dlqReceived) // 100

	// No more messages on the DLQ Topic
	dlqCtx, dlqCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer dlqCancel()
	msg, err = dlqConsumer.Receive(dlqCtx)
	assert.Error(t, err)
	assert.Nil(t, msg)

	// 4. No more messages for same subscription
	checkConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       normalTopic,
		SubscriptionName:            subName,
		Type:                        Shared,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer checkConsumer.Close()

	timeoutCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	checkMsg, err := checkConsumer.Receive(timeoutCtx)
	assert.Error(t, err)
	assert.Nil(t, checkMsg)
}

func TestGetDeliveryCount(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topic,
		SubscriptionName:    "my-sub",
		NackRedeliveryDelay: 1 * time.Second,
		Type:                Shared,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send 10 messages
	for i := 0; i < 10; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		}); err != nil {
			log.Fatal(err)
		}
	}

	// receive 10 messages and only ack half-of-them
	for i := 0; i < 10; i++ {
		msg, _ := consumer.Receive(context.Background())

		if i%2 == 0 {
			// ack message
			consumer.Ack(msg)
		} else {
			consumer.Nack(msg)
		}
	}

	// Receive the unacked messages other 2 times, failing at processing
	for i := 0; i < 2; i++ {
		var msg Message
		for i := 0; i < 5; i++ {
			msg, err = consumer.Receive(context.Background())
			assert.Nil(t, err)
			consumer.Nack(msg)
		}
		assert.Equal(t, uint32(i+1), msg.RedeliveryCount())
	}

	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	assert.Equal(t, uint32(3), msg.RedeliveryCount())
}

func TestConsumerAddTopicPartitions(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	testURL := adminURL + "/" + "admin/v2/persistent/public/default/" + topic + "/partitions"
	makeHTTPCall(t, http.MethodPut, testURL, "3")

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		MessageRouter: func(msg *ProducerMessage, _ TopicMetadata) int {
			// The message key will contain the partition id where to route
			i, err := strconv.Atoi(msg.Key)
			assert.NoError(t, err)
			return i
		},
		PartitionsAutoDiscoveryInterval: 100 * time.Millisecond,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// Increase number of partitions to 10
	makeHTTPCall(t, http.MethodPost, testURL, "10")

	// Wait for the producer/consumers to pick up the change
	time.Sleep(1 * time.Second)

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topic,
		SubscriptionName:    "my-sub",
		AutoDiscoveryPeriod: 100 * time.Millisecond,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// Publish messages ensuring that they will go to all the partitions
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Key:     fmt.Sprintf("%d", i),
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
	}

	msgs := make([]string, 0)

	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		msgs = append(msgs, string(msg.Payload()))

		t.Logf("Received message msgId: %#v -- content: '%s'\n",
			msg.ID(), string(msg.Payload()))

		consumer.Ack(msg)
	}

	assert.Equal(t, len(msgs), 10)
}

func TestConsumerNegativeReceiverQueueSize(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:             topic,
		SubscriptionName:  "my-sub",
		ReceiverQueueSize: -1,
	})
	defer func() {
		if consumer != nil {
			consumer.Close()
		}
	}()

	assert.Nil(t, err)
}

func TestProducerName(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	producerName := "test-producer-name"

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Name:  producerName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
	})

	assert.Nil(t, err)
	defer consumer.Close()

	// publish 10 messages to topic
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
	}

	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)

		assert.Equal(t, msg.ProducerName(), producerName)
		consumer.Ack(msg)
	}
}

type noopConsumerInterceptor struct{}

func (noopConsumerInterceptor) BeforeConsume(_ ConsumerMessage) {}

func (noopConsumerInterceptor) OnAcknowledge(_ Consumer, _ MessageID) {}

func (noopConsumerInterceptor) OnNegativeAcksSend(_ Consumer, _ []MessageID) {}

// copyPropertyInterceptor copy all keys in message properties map and add a suffix
type copyPropertyInterceptor struct {
	suffix string
}

func (x copyPropertyInterceptor) BeforeConsume(message ConsumerMessage) {
	properties := message.Properties()
	cp := make(map[string]string, len(properties))
	for k, v := range properties {
		cp[k+x.suffix] = v
	}
	for ck, v := range cp {
		properties[ck] = v
	}
}

func (copyPropertyInterceptor) OnAcknowledge(_ Consumer, _ MessageID) {}

func (copyPropertyInterceptor) OnNegativeAcksSend(_ Consumer, _ []MessageID) {}

type metricConsumerInterceptor struct {
	ackn  int32
	nackn int32
}

func (x *metricConsumerInterceptor) BeforeConsume(_ ConsumerMessage) {}

func (x *metricConsumerInterceptor) OnAcknowledge(_ Consumer, _ MessageID) {
	atomic.AddInt32(&x.ackn, 1)
}

func (x *metricConsumerInterceptor) OnNegativeAcksSend(_ Consumer, msgIDs []MessageID) {
	atomic.AddInt32(&x.nackn, int32(len(msgIDs)))
}

func TestConsumerWithInterceptors(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()

	metric := &metricConsumerInterceptor{}

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:               topic,
		SubscriptionName:    "my-sub",
		Type:                Exclusive,
		NackRedeliveryDelay: time.Second, // for testing nack
		Interceptors: ConsumerInterceptors{
			noopConsumerInterceptor{},
			copyPropertyInterceptor{suffix: "-copy"},
			metric,
		},
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send 10 messages
	for i := 0; i < 10; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
			Key:     "pulsar",
			Properties: map[string]string{
				"key-1": "pulsar-1",
			},
		}); err != nil {
			log.Fatal(err)
		}
	}

	var nackIDs []MessageID
	// receive 10 messages
	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(context.Background())
		if err != nil {
			log.Fatal(err)
		}

		expectMsg := fmt.Sprintf("hello-%d", i)
		expectProperties := map[string]string{
			"key-1":      "pulsar-1",
			"key-1-copy": "pulsar-1", // check properties copy by interceptor
		}
		assert.Equal(t, []byte(expectMsg), msg.Payload())
		assert.Equal(t, "pulsar", msg.Key())
		assert.Equal(t, expectProperties, msg.Properties())

		// ack message
		if i%2 == 0 {
			consumer.Ack(msg)
		} else {
			nackIDs = append(nackIDs, msg.ID())
		}
	}
	assert.Equal(t, int32(5), atomic.LoadInt32(&metric.ackn))

	for i := range nackIDs {
		consumer.NackID(nackIDs[i])
	}

	// receive 5 nack messages
	for i := 0; i < 5; i++ {
		msg, err := consumer.Receive(context.Background())
		if err != nil {
			log.Fatal(err)
		}

		expectMsg := fmt.Sprintf("hello-%d", i*2+1)
		expectProperties := map[string]string{
			"key-1":      "pulsar-1",
			"key-1-copy": "pulsar-1", // check properties copy by interceptor
		}
		assert.Equal(t, []byte(expectMsg), msg.Payload())
		assert.Equal(t, "pulsar", msg.Key())
		assert.Equal(t, expectProperties, msg.Properties())

		// ack message
		consumer.Ack(msg)
	}

	assert.Equal(t, int32(5), atomic.LoadInt32(&metric.nackn))
}

func TestConsumerName(t *testing.T) {
	assert := assert.New(t)

	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(err)
	defer client.Close()

	topic := newTopicName()

	// create consumer
	consumerName := "test-consumer-name"
	consumer, err := client.Subscribe(ConsumerOptions{
		Name:             consumerName,
		Topic:            topic,
		SubscriptionName: "my-sub",
	})

	assert.Nil(err)
	defer consumer.Close()

	assert.Equal(consumerName, consumer.Name())
}

func TestKeyBasedBatchProducerConsumerKeyShared(t *testing.T) {
	const MsgBatchCount = 100
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/test-key-based-batch-with-key-shared"

	consumer1, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "sub-1",
		Type:             KeyShared,
	})
	assert.Nil(t, err)
	defer consumer1.Close()

	consumer2, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "sub-1",
		Type:             KeyShared,
	})
	assert.Nil(t, err)
	defer consumer2.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:               topic,
		DisableBatching:     false,
		BatcherBuilderType:  KeyBasedBatchBuilder,
		BatchingMaxMessages: 10,
	})
	assert.Nil(t, err)
	defer producer.Close()

	ctx := context.Background()
	keys := []string{"key1", "key2", "key3"}
	for i := 0; i < MsgBatchCount; i++ {
		for _, k := range keys {
			producer.SendAsync(ctx, &ProducerMessage{
				Key:     k,
				Payload: []byte(fmt.Sprintf("value-%d", i)),
			}, func(_ MessageID, _ *ProducerMessage, err error) {
				assert.Nil(t, err)
			},
			)
		}
	}

	receivedConsumer1 := 0
	receivedConsumer2 := 0
	consumer1Keys := make(map[string]int)
	consumer2Keys := make(map[string]int)
	for (receivedConsumer1 + receivedConsumer2) < 300 {
		select {
		case cm, ok := <-consumer1.Chan():
			if !ok {
				break
			}
			receivedConsumer1++
			cnt := 0
			if _, has := consumer1Keys[cm.Key()]; has {
				cnt = consumer1Keys[cm.Key()]
			}
			assert.Equal(
				t, fmt.Sprintf("value-%d", cnt),
				string(cm.Payload()),
			)
			consumer1Keys[cm.Key()] = cnt + 1
			consumer1.Ack(cm.Message)
		case cm, ok := <-consumer2.Chan():
			if !ok {
				break
			}
			receivedConsumer2++
			cnt := 0
			if _, has := consumer2Keys[cm.Key()]; has {
				cnt = consumer2Keys[cm.Key()]
			}
			assert.Equal(
				t, fmt.Sprintf("value-%d", cnt),
				string(cm.Payload()),
			)
			consumer2Keys[cm.Key()] = cnt + 1
			consumer2.Ack(cm.Message)
		}
	}

	assert.NotEqual(t, 0, receivedConsumer1)
	assert.NotEqual(t, 0, receivedConsumer2)
	assert.Equal(t, len(consumer1Keys)*MsgBatchCount, receivedConsumer1)
	assert.Equal(t, len(consumer2Keys)*MsgBatchCount, receivedConsumer2)

	t.Logf("TestKeyBasedBatchProducerConsumerKeyShared received messages consumer1: %d consumer2: %d\n",
		receivedConsumer1, receivedConsumer2)
	assert.Equal(t, 300, receivedConsumer1+receivedConsumer2)

	t.Logf("TestKeyBasedBatchProducerConsumerKeyShared received messages keys consumer1: %v consumer2: %v\n",
		consumer1Keys, consumer2Keys)
}

func TestOrderingOfKeyBasedBatchProducerConsumerKeyShared(t *testing.T) {
	const MsgBatchCount = 10
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/test-ordering-of-key-based-batch-with-key-shared"

	consumer1, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "sub-1",
		Type:             KeyShared,
	})
	assert.Nil(t, err)
	defer consumer1.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:                   topic,
		DisableBatching:         false,
		BatcherBuilderType:      KeyBasedBatchBuilder,
		BatchingMaxMessages:     30,
		BatchingMaxPublishDelay: time.Second * 5,
	})
	assert.Nil(t, err)
	defer producer.Close()

	ctx := context.Background()
	keys := []string{"key1", "key2", "key3"}
	for i := 0; i < MsgBatchCount; i++ {
		for _, k := range keys {
			producer.SendAsync(ctx, &ProducerMessage{
				Key:     k,
				Payload: []byte(fmt.Sprintf("value-%d", i)),
			}, func(_ MessageID, _ *ProducerMessage, err error) {
				assert.Nil(t, err)
			},
			)
		}
	}

	var receivedKey string
	var receivedMessageIndex int
	for i := 0; i < len(keys)*MsgBatchCount; i++ {
		cm, ok := <-consumer1.Chan()
		if !ok {
			break
		}
		if receivedKey != cm.Key() {
			receivedKey = cm.Key()
			receivedMessageIndex = 0
		}
		assert.Equal(
			t, fmt.Sprintf("value-%d", receivedMessageIndex%10),
			string(cm.Payload()),
		)
		consumer1.Ack(cm.Message)
		receivedMessageIndex++
	}

	// Test OrderingKey
	for i := 0; i < MsgBatchCount; i++ {
		for _, k := range keys {
			u := uuid.New()
			producer.SendAsync(ctx, &ProducerMessage{
				Key:         u.String(),
				OrderingKey: k,
				Payload:     []byte(fmt.Sprintf("value-%d", i)),
			}, func(_ MessageID, _ *ProducerMessage, err error) {
				assert.Nil(t, err)
			},
			)
		}
	}

	receivedKey = ""
	receivedMessageIndex = 0
	for i := 0; i < len(keys)*MsgBatchCount; i++ {
		cm, ok := <-consumer1.Chan()
		if !ok {
			break
		}
		if receivedKey != cm.OrderingKey() {
			receivedKey = cm.OrderingKey()
			receivedMessageIndex = 0
		}
		assert.Equal(
			t, fmt.Sprintf("value-%d", receivedMessageIndex%10),
			string(cm.Payload()),
		)
		consumer1.Ack(cm.Message)
		receivedMessageIndex++
	}

}

func TestConsumerKeySharedWithOrderingKey(t *testing.T) {
	client, err := NewClient(
		ClientOptions{
			URL: lookupURL,
		},
	)
	assert.Nil(t, err)
	defer client.Close()

	topic := "persistent://public/default/test-key-shared-with-ordering-key"

	consumer1, err := client.Subscribe(
		ConsumerOptions{
			Topic:            topic,
			SubscriptionName: "sub-1",
			Type:             KeyShared,
		},
	)
	assert.Nil(t, err)
	defer consumer1.Close()

	consumer2, err := client.Subscribe(
		ConsumerOptions{
			Topic:            topic,
			SubscriptionName: "sub-1",
			Type:             KeyShared,
		},
	)
	assert.Nil(t, err)
	defer consumer2.Close()

	// create producer
	producer, err := client.CreateProducer(
		ProducerOptions{
			Topic:           topic,
			DisableBatching: true,
		},
	)
	assert.Nil(t, err)
	defer producer.Close()

	ctx := context.Background()
	for i := 0; i < 100; i++ {
		u := uuid.New()
		_, err := producer.Send(
			ctx, &ProducerMessage{
				Key:         u.String(),
				OrderingKey: fmt.Sprintf("key-shared-%d", i%3),
				Payload:     []byte(fmt.Sprintf("value-%d", i)),
			},
		)
		assert.Nil(t, err)
	}

	receivedConsumer1 := 0
	receivedConsumer2 := 0
	for (receivedConsumer1 + receivedConsumer2) < 100 {
		select {
		case cm, ok := <-consumer1.Chan():
			if !ok {
				break
			}
			receivedConsumer1++
			consumer1.Ack(cm.Message)
		case cm, ok := <-consumer2.Chan():
			if !ok {
				break
			}
			receivedConsumer2++
			consumer2.Ack(cm.Message)
		}
	}

	assert.NotEqual(t, 0, receivedConsumer1)
	assert.NotEqual(t, 0, receivedConsumer2)

	t.Logf(
		"TestConsumerKeySharedWithOrderingKey received messages consumer1: %d consumer2: %d\n",
		receivedConsumer1, receivedConsumer2,
	)
	assert.Equal(t, 100, receivedConsumer1+receivedConsumer2)
}

func TestProducerConsumerRSAEncryption(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := fmt.Sprintf("my-topic-enc-%v", time.Now().Nanosecond())

	cryptoConsumer, err := client.Subscribe(ConsumerOptions{
		Topic: topic,
		Decryption: &MessageDecryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			ConsumerCryptoFailureAction: crypto.ConsumerCryptoFailureActionFail,
		},
		SubscriptionName: "crypto-subscription",
		Schema:           NewStringSchema(nil),
	})

	assert.Nil(t, err)

	normalConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "normal-subscription",
		Schema:           NewStringSchema(nil),
	})

	assert.Nil(t, err)

	cryptoProducer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"client-rsa.pem"},
		},
		Schema: NewStringSchema(nil),
	})

	assert.Nil(t, err)

	msgFormat := "my-message-%v"

	totalMessages := 10

	ctx := context.Background()

	for i := 0; i < totalMessages; i++ {
		_, err := cryptoProducer.Send(ctx, &ProducerMessage{
			Value: fmt.Sprintf(msgFormat, i),
		})

		assert.Nil(t, err)
	}

	// try to consume with normal consumer
	normalConsumerCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	msg, err := normalConsumer.Receive(normalConsumerCtx)
	// msg should be null as the consumer will not be able to decrypt
	assert.NotNil(t, err)
	assert.Nil(t, msg)

	// try to consume the message by crypto consumer
	// consumer should be able to read all the messages
	var actualMessage *string
	for i := 0; i < totalMessages; i++ {
		msg, err := cryptoConsumer.Receive(ctx)
		fmt.Println(msg)
		assert.Nil(t, err)
		expectedMsg := fmt.Sprintf(msgFormat, i)
		err = msg.GetSchemaValue(&actualMessage)
		assert.Nil(t, err)
		assert.Equal(t, expectedMsg, *actualMessage)
		cryptoConsumer.Ack(msg)
	}
}

func TestProducerConsumerRSAEncryptionWithCompression(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := fmt.Sprintf("my-topic-enc-%v", time.Now().Nanosecond())

	cryptoConsumer, err := client.Subscribe(ConsumerOptions{
		Topic: topic,
		Decryption: &MessageDecryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
		},
		SubscriptionName: "crypto-subscription",
		Schema:           NewStringSchema(nil),
	})

	assert.Nil(t, err)

	normalConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "normal-subscription",
		Schema:           NewStringSchema(nil),
	})

	assert.Nil(t, err)

	cryptoProducer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"client-rsa.pem"},
		},
		Schema:          NewStringSchema(nil),
		CompressionType: LZ4,
	})

	assert.Nil(t, err)

	msgFormat := "my-message-%v"

	totalMessages := 10

	ctx := context.Background()

	for i := 0; i < totalMessages; i++ {
		_, err := cryptoProducer.Send(ctx, &ProducerMessage{
			Value: fmt.Sprintf(msgFormat, i),
		})

		assert.Nil(t, err)
	}

	// try to consume with normal consumer
	normalConsumerCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	msg, err := normalConsumer.Receive(normalConsumerCtx)
	// msg should be null as the consumer will not be able to decrypt
	assert.NotNil(t, err)
	assert.Nil(t, msg)

	// try to consume the message by crypto consumer
	// consumer should be able to read all the messages
	var actualMessage *string
	for i := 0; i < totalMessages; i++ {
		msg, err := cryptoConsumer.Receive(ctx)
		assert.Nil(t, err)
		expectedMsg := fmt.Sprintf(msgFormat, i)
		err = msg.GetSchemaValue(&actualMessage)
		assert.Nil(t, err)
		assert.Equal(t, expectedMsg, *actualMessage)
		cryptoConsumer.Ack(msg)
	}
}

func TestBatchProducerConsumerRSAEncryptionWithCompression(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := fmt.Sprintf("my-topic-enc-%v", time.Now().Nanosecond())

	cryptoConsumer, err := client.Subscribe(ConsumerOptions{
		Topic: topic,
		Decryption: &MessageDecryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
		},
		SubscriptionName: "crypto-subscription",
		Schema:           NewStringSchema(nil),
	})

	assert.Nil(t, err)

	normalConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "normal-subscription",
		Schema:           NewStringSchema(nil),
	})

	assert.Nil(t, err)
	batchSize := 2
	cryptoProducer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"client-rsa.pem"},
		},
		Schema:              NewStringSchema(nil),
		CompressionType:     LZ4,
		DisableBatching:     false,
		BatchingMaxMessages: uint(batchSize),
	})

	assert.Nil(t, err)

	msgFormat := "my-message-%v"

	totalMessages := 10

	ctx := context.Background()

	for i := 0; i < totalMessages; i++ {
		_, err := cryptoProducer.Send(ctx, &ProducerMessage{
			Value: fmt.Sprintf(msgFormat, i),
		})

		assert.Nil(t, err)
	}

	// try to consume with normal consumer
	normalConsumerCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	msg, err := normalConsumer.Receive(normalConsumerCtx)
	// msg should be null as the consumer will not be able to decrypt
	assert.NotNil(t, err)
	assert.Nil(t, msg)

	// try to consume the message by crypto consumer
	// consumer should be able to read all the messages
	var actualMessage *string
	for i := 0; i < totalMessages; i++ {
		msg, err := cryptoConsumer.Receive(ctx)
		assert.Nil(t, err)
		expectedMsg := fmt.Sprintf(msgFormat, i)
		err = msg.GetSchemaValue(&actualMessage)
		assert.Nil(t, err)
		assert.Equal(t, expectedMsg, *actualMessage)
		cryptoConsumer.Ack(msg)
	}
}

func TestBatchProducerConsumerRSAEncryptionWithoutCompression(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := fmt.Sprintf("my-topic-enc-no-comp-%v", time.Now().Nanosecond())

	cryptoConsumer, err := client.Subscribe(ConsumerOptions{
		Topic: topic,
		Decryption: &MessageDecryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
		},
		SubscriptionName: "crypto-subscription",
		Schema:           NewStringSchema(nil),
	})

	assert.Nil(t, err)

	normalConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "normal-subscription",
		Schema:           NewStringSchema(nil),
	})

	assert.Nil(t, err)
	batchSize := 2
	cryptoProducer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"client-rsa.pem"},
		},
		Schema:              NewStringSchema(nil),
		CompressionType:     NoCompression,
		DisableBatching:     false,
		BatchingMaxMessages: uint(batchSize),
	})

	assert.Nil(t, err)

	msgFormat := "my-message-%v"

	totalMessages := 10

	ctx := context.Background()

	for i := 0; i < totalMessages; i++ {
		_, err := cryptoProducer.Send(ctx, &ProducerMessage{
			Value: fmt.Sprintf(msgFormat, i),
		})

		assert.Nil(t, err)
	}

	// try to consume with normal consumer
	normalConsumerCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	msg, err := normalConsumer.Receive(normalConsumerCtx)
	// msg should be null as the consumer will not be able to decrypt
	assert.NotNil(t, err)
	assert.Nil(t, msg)

	// try to consume the message by crypto consumer
	// consumer should be able to read all the messages
	var actualMessage *string
	for i := 0; i < totalMessages; i++ {
		msg, err := cryptoConsumer.Receive(ctx)
		assert.Nil(t, err)
		expectedMsg := fmt.Sprintf(msgFormat, i)
		err = msg.GetSchemaValue(&actualMessage)
		assert.Nil(t, err)
		assert.Equal(t, expectedMsg, *actualMessage)
		cryptoConsumer.Ack(msg)
	}
}

func TestProducerConsumerRedeliveryOfFailedEncryptedMessages(t *testing.T) {
	// create new client instance for each producer and consumer
	client, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	clientCryptoConsumer, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	assert.Nil(t, err)
	defer clientCryptoConsumer.Close()

	clientCryptoConsumerInvalidKeyReader, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	assert.Nil(t, err)
	defer clientCryptoConsumerInvalidKeyReader.Close()

	clientcryptoConsumerNoKeyReader, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	assert.Nil(t, err)
	defer clientcryptoConsumerNoKeyReader.Close()

	topic := fmt.Sprintf("my-topic-enc-%v", time.Now().Nanosecond())

	cryptoProducer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"client-rsa.pem"},
		},
		CompressionType: LZ4,
		Schema:          NewStringSchema(nil),
	})
	assert.Nil(t, err)

	sharedSubscription := "crypto-shared-subscription"

	cryptoConsumer, err := clientCryptoConsumer.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sharedSubscription,
		Decryption: &MessageDecryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
		},
		Schema:              NewStringSchema(nil),
		Type:                Shared,
		NackRedeliveryDelay: 1 * time.Second,
	})
	assert.Nil(t, err)

	cryptoConsumerInvalidKeyReader, err := clientCryptoConsumerInvalidKeyReader.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sharedSubscription,
		Decryption: &MessageDecryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa_invalid.pem"),
		},
		Schema:              NewStringSchema(nil),
		Type:                Shared,
		NackRedeliveryDelay: 1 * time.Second,
	})
	assert.Nil(t, err)

	cryptoConsumerNoKeyReader, err := clientcryptoConsumerNoKeyReader.Subscribe(ConsumerOptions{
		Topic:               topic,
		SubscriptionName:    sharedSubscription,
		Schema:              NewStringSchema(nil),
		Type:                Shared,
		NackRedeliveryDelay: 1 * time.Second,
	})
	assert.Nil(t, err)

	totalMessages := 5
	message := "my-message-%v"
	// since messages can be in random order
	// map can be used to check if all the messages are received
	messageMap := map[string]struct{}{}

	// producer messages
	for i := 0; i < totalMessages; i++ {
		mid, err := cryptoProducer.Send(context.Background(), &ProducerMessage{
			Value: fmt.Sprintf(message, i),
		})
		assert.Nil(t, err)
		t.Logf("Sent : %v\n", mid)
	}

	// Consuming from consumer 2 and 3
	// no message should be returned since they can't decrypt the message
	ctxWithTimeOut1, c1 := context.WithTimeout(context.Background(), 2*time.Second)
	defer c1()

	ctxWithTimeOut2, c2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer c2()

	// try to consume messages
	msg, err := cryptoConsumerInvalidKeyReader.Receive(ctxWithTimeOut1)
	assert.NotNil(t, err)
	assert.Nil(t, msg)

	msg, err = cryptoConsumerNoKeyReader.Receive(ctxWithTimeOut2)
	assert.NotNil(t, err)
	assert.Nil(t, msg)

	cryptoConsumerInvalidKeyReader.Close()
	cryptoConsumerNoKeyReader.Close()

	// try to consume by consumer1
	// all the messages would by received by it
	var receivedMsg *string
	for i := 0; i < totalMessages; i++ {
		m, err := cryptoConsumer.Receive(context.Background())
		assert.Nil(t, err)
		err = m.GetSchemaValue(&receivedMsg)
		assert.Nil(t, err)
		messageMap[*receivedMsg] = struct{}{}
		cryptoConsumer.Ack(m)
		t.Logf("Received : %v\n", m.ID())
	}

	// check if all messages were received
	for i := 0; i < totalMessages; i++ {
		key := fmt.Sprintf(message, i)
		_, ok := messageMap[key]
		assert.True(t, ok)
	}
}

func TestRSAEncryptionFailure(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := fmt.Sprintf("my-topic-enc-%v", time.Now().Nanosecond())

	// 1. invalid key name
	// create producer with invalid key
	// producer creation succeeds but message sending should fail with an error
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa_invalid.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"client-rsa.pem"},
		},
		Schema:          NewStringSchema(nil),
		DisableBatching: true,
	})
	assert.Nil(t, err)
	assert.NotNil(t, producer)

	// sending of message should fail with an error, since invalid rsa keys are configured
	mid, err := producer.Send(context.Background(), &ProducerMessage{
		Value: "some-message",
	})

	assert.Nil(t, mid)
	assert.NotNil(t, err)
	producer.Close()

	// 2. Producer with valid key name
	producer, err = client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"client-rsa.pem"},
		},
		Schema:          NewStringSchema(nil),
		DisableBatching: true,
	})
	assert.Nil(t, err)
	assert.NotNil(t, producer)

	subscriptionName := "enc-failure-subcription"
	totalMessages := 10

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subscriptionName,
	})
	assert.Nil(t, err)

	messageFormat := "my-message-%v"
	for i := 0; i < totalMessages; i++ {
		_, err := producer.Send(context.Background(), &ProducerMessage{
			Value: fmt.Sprintf(messageFormat, i),
		})
		assert.Nil(t, err)
	}

	// 3. KeyReader is not set by the consumer
	// Receive should fail since KeyReader is not setup
	// because default behaviour of consumer is fail receiving message if error in decryption
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	msg, err := consumer.Receive(ctx)
	assert.NotNil(t, err)
	assert.Nil(t, msg, "Receive should have failed with no keyreader")

	// 4. Set consumer config to consume even if decryption fails
	consumer.Close()
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subscriptionName,
		Decryption: &MessageDecryptionInfo{
			ConsumerCryptoFailureAction: crypto.ConsumerCryptoFailureActionConsume,
		},
		Schema: NewStringSchema(nil),
	})
	assert.Nil(t, err)
	assert.NotNil(t, consumer)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()

	for i := 0; i < totalMessages-1; i++ {
		expectedMessage := fmt.Sprintf(messageFormat, i)
		msg, err = consumer.Receive(ctx2)
		assert.Nil(t, err)
		assert.NotNil(t, msg)

		receivedMsg := string(msg.Payload())
		assert.NotEqual(t, expectedMessage, receivedMsg, fmt.Sprintf(`Received encrypted message [%v]
	should not match the expected message  [%v]`, expectedMessage, receivedMsg))
		// verify the message contains Encryption context
		assert.NotEmpty(t, msg.GetEncryptionContext(),
			"Encrypted message which is failed to decrypt must contain EncryptionContext")
		consumer.Ack(msg)
	}

	// 5. discard action on decryption failure
	consumer.Close()
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subscriptionName,
		Decryption: &MessageDecryptionInfo{
			ConsumerCryptoFailureAction: crypto.ConsumerCryptoFailureActionDiscard,
		},
		Schema: NewStringSchema(nil),
	})
	assert.Nil(t, err)
	assert.NotNil(t, consumer)

	ctx3, cancel3 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel3()

	msg, err = consumer.Receive(ctx3)
	assert.NotNil(t, err)
	assert.Nil(t, msg, "Message received even aftet ConsumerCryptoFailureAction.Discard is set.")
}

func TestConsumerCompressionWithRSAEncryption(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topicName,
		CompressionType: LZ4,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"enc-compress-app.key"},
		},
	})

	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Decryption: &MessageDecryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
		},
	})

	assert.Nil(t, err)
	defer consumer.Close()

	const N = 100

	for i := 0; i < N; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-content-%d", i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))
		consumer.Ack(msg)
	}
}

func TestBatchMessageReceiveWithCompressionAndRSAEcnryption(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := "persistent://public/default/receive-batch-comp-enc"
	subName := "subscription-name"
	prefix := "msg-batch-"
	ctx := context.Background()

	// Enable batching on producer side
	batchSize, numOfMessages := 2, 100

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:               topicName,
		BatchingMaxMessages: uint(batchSize),
		DisableBatching:     false,
		CompressionType:     LZ4,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"batch-encryption-app.key"},
		},
	})
	assert.Nil(t, err)
	assert.Equal(t, topicName, producer.Topic())
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: subName,
		Decryption: &MessageDecryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
		},
	})

	assert.Nil(t, err)
	defer consumer.Close()

	count := 0
	for i := 0; i < numOfMessages; i++ {
		messageContent := prefix + fmt.Sprintf("%d", i)
		msg := &ProducerMessage{
			Payload: []byte(messageContent),
		}
		_, err := producer.Send(ctx, msg)
		assert.Nil(t, err)
	}

	for i := 0; i < numOfMessages; i++ {
		msg, err := consumer.Receive(ctx)
		t.Logf("received : %v\n", string(msg.Payload()))
		assert.Nil(t, err)
		consumer.Ack(msg)
		count++
	}

	assert.Equal(t, count, numOfMessages)
}

type EncKeyReader struct {
	publicKeyPath  string
	privateKeyPath string
	metaMap        map[string]string
}

func NewEncKeyReader(publicKeyPath, privateKeyPath string) *EncKeyReader {
	metaMap := map[string]string{
		"version": "1.0",
	}

	return &EncKeyReader{
		publicKeyPath:  publicKeyPath,
		privateKeyPath: privateKeyPath,
		metaMap:        metaMap,
	}
}

// GetPublicKey read public key from the given path
func (d *EncKeyReader) PublicKey(keyName string, _ map[string]string) (*crypto.EncryptionKeyInfo, error) {
	return readKey(keyName, d.publicKeyPath, d.metaMap)
}

// GetPrivateKey read private key from the given path
func (d *EncKeyReader) PrivateKey(keyName string, _ map[string]string) (*crypto.EncryptionKeyInfo, error) {
	return readKey(keyName, d.privateKeyPath, d.metaMap)
}

func readKey(keyName, path string, keyMeta map[string]string) (*crypto.EncryptionKeyInfo, error) {
	key, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return crypto.NewEncryptionKeyInfo(keyName, key, keyMeta), nil
}

func TestConsumerEncryptionWithoutKeyReader(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	encryptionKeyName := "client-rsa.pem"

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: NewEncKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{encryptionKeyName},
		},
		CompressionType: LZ4,
		Schema:          NewStringSchema(nil),
	})

	assert.Nil(t, err)
	assert.NotNil(t, producer)

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-subscription-name",
		Decryption: &MessageDecryptionInfo{
			ConsumerCryptoFailureAction: crypto.ConsumerCryptoFailureActionConsume,
		},
		Schema: NewStringSchema(nil),
	})
	assert.Nil(t, err)

	message := "my-message"

	_, err = producer.Send(context.Background(), &ProducerMessage{
		Value: message,
	})
	assert.Nil(t, err)

	// consume encrypted message
	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	assert.NotNil(t, msg)

	// try to decrypt message
	encCtx := msg.GetEncryptionContext()
	assert.NotEmpty(t, encCtx)

	keys := encCtx.Keys
	assert.Equal(t, 1, len(keys))

	encryptionKey, ok := keys[encryptionKeyName]
	assert.True(t, ok)

	encDataKey := encryptionKey.KeyValue
	assert.NotNil(t, encDataKey)

	metadata := encryptionKey.Metadata
	assert.NotNil(t, metadata)

	version := metadata["version"]
	assert.Equal(t, "1.0", version)

	compressionType := encCtx.CompressionType
	uncompressedSize := uint32(encCtx.UncompressedSize)
	encParam := encCtx.Param
	encAlgo := encCtx.Algorithm
	batchSize := encCtx.BatchSize

	// try to decrypt using default MessageCrypto
	msgCrypto, err := crypto.NewDefaultMessageCrypto("testing", false, plog.DefaultNopLogger())
	assert.Nil(t, err)

	producerName := "test"
	sequenceID := uint64(123)
	publishTime := uint64(12333453454)

	messageMetaData := pb.MessageMetadata{
		EncryptionParam:  encParam,
		ProducerName:     &producerName,
		SequenceId:       &sequenceID,
		PublishTime:      &publishTime,
		UncompressedSize: &uncompressedSize,
		EncryptionAlgo:   &encAlgo,
	}

	if compressionType == LZ4 {
		messageMetaData.Compression = pb.CompressionType_LZ4.Enum()
	}

	messageMetaData.EncryptionKeys = []*pb.EncryptionKeys{{
		Key:   &encryptionKeyName,
		Value: encDataKey,
	}}

	decryptedPayload, err := msgCrypto.Decrypt(crypto.NewMessageMetadataSupplier(&messageMetaData),
		msg.Payload(),
		NewEncKeyReader("crypto/testdata/pub_key_rsa.pem",
			"crypto/testdata/pri_key_rsa.pem"))
	assert.Nil(t, err)
	assert.NotNil(t, decryptedPayload)

	// try to uncompress payload
	uncompressedPayload := make([]byte, uncompressedSize)
	s, err := lz4.UncompressBlock(decryptedPayload, uncompressedPayload)
	assert.Nil(t, err)
	assert.Equal(t, uncompressedSize, uint32(s))

	buffer := internal.NewBufferWrapper(uncompressedPayload)

	if batchSize > 0 {
		size := buffer.ReadUint32()
		var meta pb.SingleMessageMetadata
		if err := proto.Unmarshal(buffer.Read(size), &meta); err != nil {
			fmt.Println(err)
		}
		d := buffer.Read(uint32(meta.GetPayloadSize()))
		assert.Equal(t, message, string(d))
	}
}

// TestEncryptDecryptRedeliveryOnFailure test redelivery failed messages
func TestEncryptDecryptRedeliveryOnFailure(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	assert.Nil(t, err)

	topic := newTopicName()
	subcription := "test-subscription-redelivery"

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subcription,
		Decryption: &MessageDecryptionInfo{
			KeyReader: NewEncKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_invalid_rsa.pem"),
		},
	})
	assert.Nil(t, err)

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: NewEncKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"new-enc-key"},
		},
	})
	assert.Nil(t, err)

	producer.Send(context.Background(), &ProducerMessage{
		Payload: []byte("new-test-message"),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 1000*time.Millisecond)
	defer cancel()

	// message receive should fail due to decryption error
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, msg)
	assert.NotNil(t, err)

	consumer.Close()

	// create consumer with same subscription and proper rsa key pairs
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subcription,
		Decryption: &MessageDecryptionInfo{
			KeyReader: NewEncKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
		},
	})
	assert.Nil(t, err)

	// previous message should be redelivered
	msg, err = consumer.Receive(context.Background())
	assert.Nil(t, err)
	assert.NotNil(t, msg)
	consumer.Ack(msg)
}

// TestConsumerSeekByTimeOnPartitionedTopic test seek by time on partitioned topic.
// It is based on existing test case [TestConsumerSeekByTime] but for partitioned topic.
func TestConsumerSeekByTimeOnPartitionedTopic(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	// Create topic with 5 partitions
	topicAdminURL := "admin/v2/persistent/public/default/TestSeekByTimeOnPartitionedTopic/partitions"
	err = httpPut(topicAdminURL, 5)
	defer httpDelete(topicAdminURL)
	assert.Nil(t, err)

	topicName := "persistent://public/default/TestSeekByTimeOnPartitionedTopic"

	partitions, err := client.TopicPartitions(topicName)
	assert.Nil(t, err)
	assert.Equal(t, len(partitions), 5)
	for i := 0; i < 5; i++ {
		assert.Equal(t, partitions[i],
			fmt.Sprintf("%s-partition-%d", topicName, i))
	}

	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topicName,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "my-sub",
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// Use value bigger than 1000 to full-fill queue channel with size 1000 and message channel with size 10
	const N = 1100
	resetTimeStr := "100s"
	retentionTimeInSecond, err := internal.ParseRelativeTimeInSeconds(resetTimeStr)
	assert.Nil(t, err)

	for i := 0; i < N; i++ {
		_, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
	}

	// Don't consume all messages so some stay in queues
	for i := 0; i < N-20; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		consumer.Ack(msg)
	}

	currentTimestamp := time.Now()
	err = consumer.SeekByTime(currentTimestamp.Add(-retentionTimeInSecond))
	assert.Nil(t, err)

	// should be able to consume all messages once again
	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		consumer.Ack(msg)
	}
}

func TestAvailablePermitsLeak(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := fmt.Sprintf("my-topic-test-ap-leak-%v", time.Now().Nanosecond())

	// 1. Producer with valid key name
	p1, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
				"crypto/testdata/pri_key_rsa.pem"),
			Keys: []string{"client-rsa.pem"},
		},
		Schema:          NewStringSchema(nil),
		DisableBatching: true,
	})
	assert.Nil(t, err)
	assert.NotNil(t, p1)

	subscriptionName := "enc-failure-subcription"
	totalMessages := 1000

	// 2. KeyReader is not set by the consumer
	// Receive should fail since KeyReader is not setup
	// because default behaviour of consumer is fail receiving message if error in decryption
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subscriptionName,
	})
	assert.Nil(t, err)

	messageFormat := "my-message-%v"
	for i := 0; i < totalMessages; i++ {
		_, err := p1.Send(context.Background(), &ProducerMessage{
			Value: fmt.Sprintf(messageFormat, i),
		})
		assert.Nil(t, err)
	}

	// 2. Set another producer that send message without crypto.
	// The consumer can receive it correct.
	p2, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		Schema:          NewStringSchema(nil),
		DisableBatching: true,
	})
	assert.Nil(t, err)
	assert.NotNil(t, p2)

	_, err = p2.Send(context.Background(), &ProducerMessage{
		Value: fmt.Sprintf(messageFormat, totalMessages),
	})
	assert.Nil(t, err)

	// 3. Discard action on decryption failure. Create a availablePermits leak scenario
	consumer.Close()

	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subscriptionName,
		Decryption: &MessageDecryptionInfo{
			ConsumerCryptoFailureAction: crypto.ConsumerCryptoFailureActionDiscard,
		},
		Schema: NewStringSchema(nil),
	})
	assert.Nil(t, err)
	assert.NotNil(t, consumer)

	// 4. If availablePermits does not leak, consumer can get the last message which is no crypto.
	// The ctx3 will not exceed deadline.
	ctx3, cancel3 := context.WithTimeout(context.Background(), 15*time.Second)
	_, err = consumer.Receive(ctx3)
	cancel3()
	assert.NotEqual(t, true, errors.Is(err, context.DeadlineExceeded),
		"This means the resource is exhausted. consumer.Receive() will block forever.")
}

func TestConsumerWithBackoffPolicy(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: serviceURL,
	})
	require.NoError(t, err)
	defer client.Close()

	topicName := newTopicName()

	bo := newTestBackoffPolicy(1*time.Second, 4*time.Second)
	_consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Shared,
		BackOffPolicyFunc: func() backoff.Policy {
			return bo
		},
	})
	require.NoError(t, err)
	defer _consumer.Close()

	requireConsumerReconnectBackoff(t, _consumer.(*consumer).partitionConsumers()[0], bo)
}

func requireConsumerReconnectBackoff(t *testing.T, pc *partitionConsumer, bo *testBackoffPolicy) {
	t.Helper()

	for i, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second} {
		// Close only the broker-side consumer before timing the synchronous reconnect.
		// Otherwise the duplicate consumer ID can force an extra backoff and retry.
		requestID := pc.client.rpcClient.NewRequestID()
		_, err := pc.client.rpcClient.RequestOnCnx(t.Context(), pc._getConn(), requestID,
			pb.BaseCommand_CLOSE_CONSUMER, &pb.CommandCloseConsumer{
				ConsumerId: proto.Uint64(pc.consumerID),
				RequestId:  proto.Uint64(requestID),
			})
		require.NoError(t, err)

		start := time.Now()
		pc.reconnectToBroker(nil)
		elapsed := time.Since(start)

		require.Equal(t, i+1, bo.retryTime, "expected one backoff per reconnect")
		require.Equal(t, want, bo.curBackoff)
		require.GreaterOrEqual(t, elapsed, want)
		require.LessOrEqual(t, elapsed, want+time.Second)
	}
}

func TestAckWithMessageID(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Type:             Exclusive,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send messages
	if _, err := producer.Send(context.Background(), &ProducerMessage{
		Payload: []byte("hello"),
	}); err != nil {
		log.Fatal(err)
	}

	message, err := consumer.Receive(context.Background())
	assert.Nil(t, err)

	id := message.ID()
	newID := NewMessageID(id.LedgerID(), id.EntryID(), id.BatchIdx(), id.PartitionIdx())
	err = consumer.AckID(newID)
	assert.Nil(t, err)
}

func TestBatchIndexAck(t *testing.T) {
	type config struct {
		ackWithResponse    bool
		cumulative         bool
		ackGroupingOptions *AckGroupingOptions
	}
	configs := make([]config, 0, 12)
	for _, option := range []*AckGroupingOptions{
		nil, // MaxSize: 1000, MaxTime: 10ms
		{MaxSize: 0, MaxTime: 0},
		{MaxSize: 1000, MaxTime: 0},
	} {
		configs = append(configs, config{true, true, option})
		configs = append(configs, config{true, false, option})
		configs = append(configs, config{false, true, option})
		configs = append(configs, config{false, false, option})
	}

	for _, params := range configs {
		option := params.ackGroupingOptions
		if option == nil {
			option = &AckGroupingOptions{1000, 10 * time.Millisecond}
		}

		t.Run(fmt.Sprintf("TestBatchIndexAck_WithResponse_%v_Cumulative_%v_AckGroupingOption_%v_%v",
			params.ackWithResponse, params.cumulative, option.MaxSize, option.MaxTime.Milliseconds()),
			func(t *testing.T) {
				runBatchIndexAckTest(t, params.ackWithResponse, params.cumulative, params.ackGroupingOptions)
			})
	}
}

// Go adaptation of testAckedBatchMessageNotSentToDeadLetterTopicOnFinalRedeliveryRound
// from apache/pulsar (DeadLetterTopicTest): messages of a partially-acked batch that are
// acked on their final redelivery round must not be routed to the DLQ.
//
// The final-round acks go through a consumer WITHOUT batch index ack. Such a consumer can
// only ack a batch as a whole entry, once its ack tracker reports every index as acked (a
// consumer with batch index ack would ack each index at the broker directly, and would not
// depend on the tracker completing). If the tracker of a redelivered batch is not
// initialized from the broker-provided ack set, it wrongly counts the already-acked indexes
// as outstanding, so acking all remaining messages on their final redelivery round never
// completes it: the acks are silently dropped, the broker redelivers the messages to the
// next consumer session, and once their redeliveries are exhausted they are routed to the
// DLQ -- even though the application acked every one of them in time.
func TestAckedBatchMessageNotSentToDeadLetterTopicWithoutBatchIndexAck(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	require.NoError(t, err)
	defer client.Close()

	topic := newTopicName()
	maxRedeliveryCount := 3
	batchSize := 5
	subscriptionName := "my-subscription"
	dlqTopic := topic + "-" + subscriptionName + "-DLQ"

	subscribe := func(batchIndexAck bool) Consumer {
		consumer, err := client.Subscribe(ConsumerOptions{
			Topic:                          topic,
			SubscriptionName:               subscriptionName,
			Type:                           Shared,
			SubscriptionInitialPosition:    SubscriptionPositionEarliest,
			EnableBatchIndexAcknowledgment: batchIndexAck,
			AckWithResponse:                true,
			NackRedeliveryDelay:            1 * time.Second,
			DLQ: &DLQPolicy{
				MaxDeliveries:   uint32(maxRedeliveryCount),
				DeadLetterTopic: dlqTopic,
			},
		})
		require.NoError(t, err)
		return consumer
	}

	receive := func(consumer Consumer, timeout time.Duration) (Message, error) {
		receiveCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return consumer.Receive(receiveCtx)
	}

	deadLetterConsumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       dlqTopic,
		SubscriptionName:            subscriptionName,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	require.NoError(t, err)
	defer deadLetterConsumer.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:                   topic,
		DisableBatching:         false,
		BatchingMaxMessages:     uint(batchSize),
		BatchingMaxPublishDelay: time.Hour,
	})
	require.NoError(t, err)
	defer producer.Close()

	ctx := context.Background()
	sendErrCh := make(chan error, batchSize)
	for i := 0; i < batchSize; i++ {
		producer.SendAsync(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("message-%d", i)),
		}, func(_ MessageID, _ *ProducerMessage, err error) {
			sendErrCh <- err
		})
	}
	require.NoError(t, producer.FlushWithCtx(ctx))
	for i := 0; i < batchSize; i++ {
		require.NoError(t, <-sendErrCh)
	}

	// Ack batch indexes 0, 3 and 4 with batch index ack enabled, so that the broker keeps a
	// partial ack set for the batch, then close the consumer to get 1 and 2 redelivered.
	consumer := subscribe(true)
	messagesByBatchIdx := make(map[int32]Message)
	for i := 0; i < batchSize; i++ {
		message, err := receive(consumer, 5*time.Second)
		require.NoError(t, err)
		messagesByBatchIdx[message.ID().BatchIdx()] = message
	}
	require.Len(t, messagesByBatchIdx, batchSize)
	for _, batchIndex := range []int32{0, 3, 4} {
		require.NoError(t, consumer.Ack(messagesByBatchIdx[batchIndex]))
	}
	consumer.Close()

	// Indexes 1 and 2 are redelivered to a consumer without batch index ack, along with the
	// broker ack set. Nack them on every round but the final one (redeliveryCount ==
	// maxRedeliveryCount-1; one more redelivery would route them to the DLQ instead of the
	// application), where they are explicitly acked. Note that redelivery caused by closing
	// a consumer does not increment redeliveryCount, only nacks do.
	consumer = subscribe(false)
	for acked := 0; acked < 2; {
		message, err := receive(consumer, 5*time.Second)
		require.NoError(t, err)
		require.Contains(t, []string{"message-1", "message-2"}, string(message.Payload()))
		if message.RedeliveryCount() < uint32(maxRedeliveryCount-1) {
			// Let it be redelivered instead of acking.
			consumer.Nack(message)
			continue
		}
		require.NoError(t, consumer.Ack(message))
		acked++
	}
	consumer.Close()

	// Every message of the batch has been acked at or before its final allowed redelivery
	// round, so a new consumer session must not receive anything. If the final-round acks
	// were lost, the broker redelivers messages 1 and 2 here; the application cannot tell
	// them apart from any other redelivered message, and nacking them exhausts their
	// redeliveries and routes them to the DLQ.
	consumer = subscribe(false)
	defer consumer.Close()
	for {
		message, err := receive(consumer, 3*time.Second)
		if err != nil {
			break
		}
		consumer.Nack(message)
	}

	// No message should ever be routed to the DLQ.
	receiveCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	deadLetterMessage, err := deadLetterConsumer.Receive(receiveCtx)
	require.Error(t, err, "no message should have been routed to the DLQ, but received: %v", deadLetterMessage)
}

func runBatchIndexAckTest(t *testing.T, ackWithResponse bool, cumulative bool, option *AckGroupingOptions) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)

	topic := newTopicName()
	createConsumer := func() Consumer {
		consumer, err := client.Subscribe(ConsumerOptions{
			Topic:                          topic,
			SubscriptionName:               "my-sub",
			AckWithResponse:                ackWithResponse,
			EnableBatchIndexAcknowledgment: true,
			AckGroupingOptions:             option,
		})
		assert.Nil(t, err)
		return consumer
	}

	consumer := createConsumer()

	duration, err := time.ParseDuration("1h")
	assert.Nil(t, err)

	const BatchingMaxSize int = 2 * 5
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:                   topic,
		DisableBatching:         false,
		BatchingMaxMessages:     uint(BatchingMaxSize),
		BatchingMaxSize:         uint(1024 * 1024 * 10),
		BatchingMaxPublishDelay: duration,
	})
	assert.Nil(t, err)
	for i := 0; i < BatchingMaxSize; i++ {
		producer.SendAsync(context.Background(), &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-%d", i)),
		}, func(id MessageID, _ *ProducerMessage, err error) {
			assert.Nil(t, err)
			log.Printf("Sent to %v:%d:%d", id, id.BatchIdx(), id.BatchSize())
		})
	}
	assert.Nil(t, producer.FlushWithCtx(context.Background()))

	msgIDs := make([]MessageID, BatchingMaxSize)
	for i := 0; i < BatchingMaxSize; i++ {
		message, err := consumer.Receive(context.Background())
		assert.Nil(t, err)
		msgIDs[i] = message.ID()
		log.Printf("Received %v from %v:%d:%d", string(message.Payload()), message.ID(),
			message.ID().BatchIdx(), message.ID().BatchSize())
	}

	// Acknowledge half of the messages
	if cumulative {
		msgID := msgIDs[BatchingMaxSize/2-1]
		err := consumer.AckIDCumulative(msgID)
		assert.Nil(t, err)
		log.Printf("Acknowledge %v:%d cumulatively\n", msgID, msgID.BatchIdx())
	} else {
		for i := 0; i < BatchingMaxSize; i++ {
			msgID := msgIDs[i]
			if i%2 == 0 {
				consumer.AckID(msgID)
				log.Printf("Acknowledge %v:%d\n", msgID, msgID.BatchIdx())
			}
		}
	}
	consumer.Close()
	consumer = createConsumer()

	for i := 0; i < BatchingMaxSize/2; i++ {
		message, err := consumer.Receive(context.Background())
		assert.Nil(t, err)
		log.Printf("Received %v from %v:%d:%d", string(message.Payload()), message.ID(),
			message.ID().BatchIdx(), message.ID().BatchSize())
		index := i*2 + 1
		if cumulative {
			index = i + BatchingMaxSize/2
		}
		assert.Equal(t, []byte(fmt.Sprintf("msg-%d", index)), message.Payload())
		assert.Equal(t, msgIDs[index].BatchIdx(), message.ID().BatchIdx())
		// We should not acknowledge message.ID() here because message.ID() shares a different
		// tracker with msgIds
		if !cumulative {
			msgID := msgIDs[index]
			consumer.AckID(msgID)
			log.Printf("Acknowledge %v:%d\n", msgID, msgID.BatchIdx())
		}
	}
	if cumulative {
		msgID := msgIDs[BatchingMaxSize-1]
		err := consumer.AckIDCumulative(msgID)
		assert.Nil(t, err)
		log.Printf("Acknowledge %v:%d cumulatively\n", msgID, msgID.BatchIdx())
	}
	consumer.Close()
	consumer = createConsumer()
	_, err = producer.Send(context.Background(), &ProducerMessage{Payload: []byte("end-marker")})
	assert.Nil(t, err)
	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	assert.Equal(t, "end-marker", string(msg.Payload()))

	client.Close()
}

func TestConsumerWithAutoScaledQueueReceive(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()

	// create consumer
	c, err := client.Subscribe(ConsumerOptions{
		Topic:                             topic,
		SubscriptionName:                  "my-sub",
		Type:                              Exclusive,
		ReceiverQueueSize:                 3,
		EnableAutoScaledReceiverQueueSize: true,
	})
	assert.Nil(t, err)
	pc := c.(*consumer).partitionConsumers()[0]
	assert.Equal(t, int32(1), pc.currentQueueSize.Load())
	defer c.Close()

	// create p
	p, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer p.Close()

	// send message, it will update scaleReceiverQueueHint from false to true
	_, err = p.Send(context.Background(), &ProducerMessage{
		Payload: []byte("hello"),
	})
	assert.NoError(t, err)

	// this will trigger receiver queue size expanding to 2 because we have prefetched 1 message >= currentSize 1.
	_, err = c.Receive(context.Background())
	assert.Nil(t, err)

	// currentQueueSize should be doubled in size
	retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, 2, int(pc.currentQueueSize.Load()))
	})

	for i := 0; i < 5; i++ {
		_, err = p.Send(context.Background(), &ProducerMessage{
			Payload: []byte("hello"),
		})
		assert.NoError(t, err)

		// waiting for prefetched message passing from queueCh to messageCh
		retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
			return assert.Equal(t, 1, len(pc.messageCh))
		})

		_, err = p.Send(context.Background(), &ProducerMessage{
			Payload: []byte("hello"),
		})
		assert.NoError(t, err)

		// wait all the messages has been prefetched
		_, err = c.Receive(context.Background())
		assert.Nil(t, err)
		_, err = c.Receive(context.Background())
		assert.Nil(t, err)
		// this will not trigger receiver queue size expanding because we have prefetched 2 message < currentSize 4.
		assert.Equal(t, int32(2), pc.currentQueueSize.Load())
	}

	for i := 0; i < 5; i++ {
		p.SendAsync(
			context.Background(),
			&ProducerMessage{Payload: []byte("hello")},
			func(_ MessageID, _ *ProducerMessage, _ error) {
			},
		)
	}

	retryAssert(t, 3, 300, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, 3, int(pc.currentQueueSize.Load()))
	})
}

func TestConsumerNonDurable(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topicName := newTopicName()
	ctx := context.Background()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topicName,
	})
	assert.Nil(t, err)
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Shared,
		SubscriptionMode: NonDurable,
	})
	assert.Nil(t, err)

	i := 1
	if _, err := producer.Send(ctx, &ProducerMessage{
		Payload: []byte(fmt.Sprintf("msg-content-%d", i)),
	}); err != nil {
		t.Fatal(err)
	}

	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))
	consumer.Ack(msg)

	consumer.Close()

	i++

	// send a message. Pulsar should delete it as there is no active subscription
	if _, err := producer.Send(ctx, &ProducerMessage{
		Payload: []byte(fmt.Sprintf("msg-content-%d", i)),
	}); err != nil {
		t.Fatal(err)
	}

	i++

	// Subscribe again
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Shared,
		SubscriptionMode: NonDurable,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	if _, err := producer.Send(ctx, &ProducerMessage{
		Payload: []byte(fmt.Sprintf("msg-content-%d", i)),
	}); err != nil {
		t.Fatal(err)
	}

	msg, err = consumer.Receive(ctx)
	assert.Nil(t, err)
	assert.Equal(t, fmt.Sprintf("msg-content-%d", i), string(msg.Payload()))
	consumer.Ack(msg)
}

func TestConsumerBatchIndexAckDisabled(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
	})
	assert.Nil(t, err)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)

	for i := 0; i < 5; i++ {
		producer.SendAsync(context.Background(), &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-%d", i)),
		}, nil)
	}
	for i := 0; i < 5; i++ {
		message, err := consumer.Receive(context.Background())
		assert.Nil(t, err)
		consumer.Ack(message)
	}
	consumer.Close()
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
	})
	assert.Nil(t, err)
	producer.Send(context.Background(), &ProducerMessage{Payload: []byte("done")})
	message, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	assert.Equal(t, []byte("done"), message.Payload())
}

func TestConsumerMemoryLimit(t *testing.T) {
	// Create client 1 without memory limit
	cli1, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer cli1.Close()

	// Create client 1 with memory limit
	cli2, err := NewClient(ClientOptions{
		URL:              lookupURL,
		MemoryLimitBytes: 10 * 1024,
	})

	assert.Nil(t, err)
	defer cli2.Close()

	topic := newTopicName()

	// Use client 1 to create producer p1
	p1, err := cli1.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer p1.Close()

	// Use mem-limited client 2 to create consumer c1
	c1, err := cli2.Subscribe(ConsumerOptions{
		Topic:                             topic,
		SubscriptionName:                  "my-sub-1",
		Type:                              Exclusive,
		EnableAutoScaledReceiverQueueSize: true,
	})
	assert.Nil(t, err)
	defer c1.Close()
	pc1 := c1.(*consumer).partitionConsumers()[0]

	// Fill up the messageCh of c1
	for i := 0; i < 10; i++ {
		p1.SendAsync(
			context.Background(),
			&ProducerMessage{Payload: createTestMessagePayload(1)},
			func(_ MessageID, _ *ProducerMessage, _ error) {
			},
		)
	}

	retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, 10, len(pc1.messageCh))
	})

	// Get current receiver queue size of c1
	prevQueueSize := pc1.currentQueueSize.Load()

	// Make the client 1 exceed the memory limit
	_, err = p1.Send(context.Background(), &ProducerMessage{
		Payload: createTestMessagePayload(10*1024 + 1),
	})
	assert.NoError(t, err)

	// c1 should shrink it's receiver queue size
	retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, prevQueueSize/2, pc1.currentQueueSize.Load())
	})

	// Use mem-limited client 2 to create consumer c2
	c2, err := cli2.Subscribe(ConsumerOptions{
		Topic:                             topic,
		SubscriptionName:                  "my-sub-2",
		Type:                              Exclusive,
		SubscriptionInitialPosition:       SubscriptionPositionEarliest,
		EnableAutoScaledReceiverQueueSize: true,
	})
	assert.Nil(t, err)
	defer c2.Close()
	pc2 := c2.(*consumer).partitionConsumers()[0]

	// Try to induce c2 receiver queue size expansion
	for i := 0; i < 10; i++ {
		p1.SendAsync(
			context.Background(),
			&ProducerMessage{Payload: createTestMessagePayload(1)},
			func(_ MessageID, _ *ProducerMessage, _ error) {
			},
		)
	}

	retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, 10, len(pc1.messageCh))
	})

	// c2 receiver queue size should not expansion because client 1 has exceeded the memory limit
	assert.Equal(t, 1, int(pc2.currentQueueSize.Load()))

	// Use mem-limited client 2 to create producer p2
	p2, err := cli2.CreateProducer(ProducerOptions{
		Topic:                   topic,
		DisableBatching:         false,
		DisableBlockIfQueueFull: true,
	})
	assert.Nil(t, err)
	defer p2.Close()

	_, err = p2.Send(context.Background(), &ProducerMessage{
		Payload: createTestMessagePayload(1),
	})
	// Producer can't send message
	assert.Equal(t, true, errors.Is(err, ErrMemoryBufferIsFull))
}

func TestMultiConsumerMemoryLimit(t *testing.T) {
	// Create client 1 without memory limit
	cli1, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer cli1.Close()

	// Create client 1 with memory limit
	cli2, err := NewClient(ClientOptions{
		URL:              lookupURL,
		MemoryLimitBytes: 10 * 1024,
	})

	assert.Nil(t, err)
	defer cli2.Close()

	topic := newTopicName()

	// Use client 1 to create producer p1
	p1, err := cli1.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer p1.Close()

	// Use mem-limited client 2 to create consumer c1
	c1, err := cli2.Subscribe(ConsumerOptions{
		Topic:                             topic,
		SubscriptionName:                  "my-sub-1",
		Type:                              Exclusive,
		EnableAutoScaledReceiverQueueSize: true,
	})
	assert.Nil(t, err)
	defer c1.Close()
	pc1 := c1.(*consumer).partitionConsumers()[0]

	// Use mem-limited client 2 to create consumer c1
	c2, err := cli2.Subscribe(ConsumerOptions{
		Topic:                             topic,
		SubscriptionName:                  "my-sub-2",
		Type:                              Exclusive,
		EnableAutoScaledReceiverQueueSize: true,
	})
	assert.Nil(t, err)
	defer c2.Close()
	pc2 := c2.(*consumer).partitionConsumers()[0]

	// Fill up the messageCh of c1 nad c2
	for i := 0; i < 10; i++ {
		p1.SendAsync(
			context.Background(),
			&ProducerMessage{Payload: createTestMessagePayload(1)},
			func(_ MessageID, _ *ProducerMessage, _ error) {
			},
		)
	}

	retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, 10, len(pc1.messageCh))
	})

	retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, 10, len(pc2.messageCh))
	})

	// Get current receiver queue size of c1 and c2
	pc1PrevQueueSize := pc1.currentQueueSize.Load()
	pc2PrevQueueSize := pc2.currentQueueSize.Load()

	// Make the client 1 exceed the memory limit
	_, err = p1.Send(context.Background(), &ProducerMessage{
		Payload: createTestMessagePayload(10*1024 + 1),
	})
	assert.NoError(t, err)

	// c1 should shrink it's receiver queue size
	retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, pc1PrevQueueSize/2, pc1.currentQueueSize.Load())
	})

	// c2 should shrink it's receiver queue size too
	retryAssert(t, 5, 200, func() {}, func(t assert.TestingT) bool {
		return assert.Equal(t, pc2PrevQueueSize/2, pc2.currentQueueSize.Load())
	})
}

func TestConsumerAckCumulativeOnSharedSubShouldFailed(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)
	defer producer.Close()

	_, err = producer.Send(context.Background(), &ProducerMessage{
		Payload: []byte("hello"),
	})
	assert.Nil(t, err)

	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)

	err = consumer.AckIDCumulative(msg.ID())
	assert.NotNil(t, err)
	assert.ErrorIs(t, err, ErrInvalidAck)
}

func TestConsumerUnSubscribe(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := "my-topic"
	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Type:             Exclusive,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	err = consumer.Unsubscribe()
	assert.Nil(t, err)

	err = consumer.Unsubscribe()
	assert.Error(t, err)

}
func TestConsumerForceUnSubscribe(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := "my-topic"
	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Type:             Exclusive,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	err = consumer.UnsubscribeForce()
	assert.Nil(t, err)

	err = consumer.UnsubscribeForce()
	assert.Error(t, err)

}

func TestConsumerUnsubscribeThenCloseReleasesGoroutines(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	subscribeUnsubscribeClose := func() {
		c, err := client.Subscribe(ConsumerOptions{
			Topic:            topic,
			SubscriptionName: "unsub-then-close",
		})
		if !assert.Nil(t, err) {
			return
		}
		pc := c.(*consumer).partitionConsumers()[0]
		assert.Nil(t, c.Unsubscribe())
		c.Close()

		select {
		case <-pc.closeCh:
		case <-time.After(5 * time.Second):
			t.Fatal("partition consumer closeCh not closed after Unsubscribe and Close")
		}
	}

	// warm up the connection so its goroutines are part of the baseline
	subscribeUnsubscribeClose()
	time.Sleep(100 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	const cycles = 20
	for i := 0; i < cycles; i++ {
		subscribeUnsubscribeClose()
	}

	// each leaked partition consumer held at least 3 goroutines: the events loop,
	// the dispatcher and the ack grouping timer
	assert.Eventually(t, func() bool {
		return runtime.NumGoroutine() < baseline+cycles
	}, 5*time.Second, 100*time.Millisecond,
		"goroutines grew from %d to %d over %d unsubscribe+close cycles", baseline, runtime.NumGoroutine(), cycles)
}

// TestFailedSubscribeClosesRouterGoroutines verifies that a Subscribe failing
// after the DLQ and retry routers were created does not leave their run()
// goroutines behind. newConsumer creates the routers before it knows the
// consumer can be created, and a failed consumer is never registered in
// client.handlers, so nothing else ever closes them. The trigger is the topic
// lookup of client.TopicPartitions failing inside newInternalConsumer for a
// single-topic consumer.
func TestFailedSubscribeClosesRouterGoroutines(t *testing.T) {
	const topic = "persistent://public/default/router-leak-topic"
	dlqPolicy := func() *DLQPolicy {
		return &DLQPolicy{
			MaxDeliveries:    3,
			DeadLetterTopic:  topic + "-DLQ",
			RetryLetterTopic: topic + "-RETRY",
		}
	}

	tests := []struct {
		name    string
		options ConsumerOptions
	}{
		{
			name: "dlq",
			options: ConsumerOptions{
				Topic:            topic,
				SubscriptionName: "router-leak-sub",
				DLQ:              dlqPolicy(),
			},
		},
		{
			// RetryEnable turns the single topic into two topics, so this goes through newMultiTopicConsumer
			// and starts both the DLQ and the retry router.
			name: "dlq and retry",
			options: ConsumerOptions{
				Topic:            topic,
				SubscriptionName: "router-leak-sub",
				DLQ:              dlqPolicy(),
				RetryEnable:      true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The lookup service fails every topic lookup, so the consumer creation fails right after
			// newConsumer created the routers and started their run() goroutines.
			c := &client{
				lookupService: &failingTopicLookup{},
				log:           plog.DefaultNopLogger(),
			}

			// Each failed Subscribe must not leak the router goroutines it started.
			const attempts = 20
			baseline := runtime.NumGoroutine()
			for i := 0; i < attempts; i++ {
				consumer, err := newConsumer(c, tt.options)
				require.Error(t, err, "Subscribe must fail when the topic lookup fails")
				require.Nil(t, consumer)
			}

			// Poll in this goroutine: assert.Eventually runs its condition in goroutines of its own, which
			// would be counted by runtime.NumGoroutine.
			deadline := time.Now().Add(5 * time.Second)
			for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
				time.Sleep(50 * time.Millisecond)
			}
			assert.LessOrEqual(t, runtime.NumGoroutine(), baseline,
				"failed Subscribe leaked router goroutines over %d attempts", attempts)
		})
	}
}

// failingTopicLookup fails every GetPartitionedTopicMetadata call.
type failingTopicLookup struct {
	internal.LookupService
}

func (l *failingTopicLookup) GetPartitionedTopicMetadata(_ string) (*internal.PartitionedTopicMetadata, error) {
	return nil, errors.New("topic lookup failed")
}

func TestConsumerGetLastMessageIDs(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	partition := 1
	topic := "my-topic"
	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer producer.Close()

	ctx := context.Background()
	// send messages
	totalMessage := 10
	for i := 0; i < totalMessage; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		}); err != nil {
			assert.Nil(t, err)
		}
	}

	// create admin
	admin, err := pulsaradmin.NewClient(&config.Config{})
	assert.Nil(t, err)

	messageIDs, err := consumer.GetLastMessageIDs()
	assert.Nil(t, err)
	assert.Equal(t, partition, len(messageIDs))

	id := messageIDs[0]
	topicName, err := utils.GetTopicName(id.Topic())
	assert.Nil(t, err)
	messages, err := admin.Subscriptions().GetMessagesByID(*topicName, id.LedgerID(), id.EntryID())
	assert.Nil(t, err)
	assert.Equal(t, 1, len(messages))

}

func TestPartitionConsumerGetLastMessageIDs(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	partition := 3
	err = createPartitionedTopic(topic, partition)
	assert.Nil(t, err)

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	ctx := context.Background()
	totalMessage := 30
	// send messages
	for i := 0; i < totalMessage; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		}); err != nil {
			assert.Nil(t, err)
		}
	}

	// create admin
	admin, err := pulsaradmin.NewClient(&config.Config{})
	assert.Nil(t, err)

	topicMessageIDs, err := consumer.GetLastMessageIDs()
	assert.Nil(t, err)
	assert.Equal(t, partition, len(topicMessageIDs))
	for _, id := range topicMessageIDs {
		assert.Equal(t, int(id.EntryID()), totalMessage/partition-1)

		topicName, err := utils.GetTopicName(id.Topic())
		assert.Nil(t, err)
		messages, err := admin.Subscriptions().GetMessagesByID(*topicName, id.LedgerID(), id.EntryID())
		assert.Nil(t, err)
		assert.Equal(t, 1, len(messages))

	}

}

func TestLookupConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
		LookupProperties: map[string]string{
			"broker.id": "1",
		},
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "my-sub",
		Type:             Exclusive,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send 10 messages
	for i := 0; i < 10; i++ {
		if _, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		}); err != nil {
			log.Fatal(err)
		}
	}

	// receive 10 messages
	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(context.Background())
		if err != nil {
			log.Fatal(err)
		}

		expectMsg := fmt.Sprintf("hello-%d", i)
		assert.Equal(t, []byte(expectMsg), msg.Payload())
		// ack message
		consumer.Ack(msg)
	}
}

func TestAckIDList(t *testing.T) {
	for _, params := range []bool{true, false} {
		t.Run(fmt.Sprintf("TestAckIDList_%v", params), func(t *testing.T) {
			runAckIDListTest(t, params)
		})
	}
}

func getAckCount(registry *prometheus.Registry) (int, error) {
	metrics, err := registry.Gather()
	if err != nil {
		return 0, err
	}

	var ackCount float64
	for _, metric := range metrics {
		if metric.GetName() == "pulsar_client_consumer_acks" {
			for _, m := range metric.GetMetric() {
				ackCount += m.GetCounter().GetValue()
			}
		}
	}
	return int(ackCount), nil
}

func runAckIDListTest(t *testing.T, enableBatchIndexAck bool) {
	// Create a custom metrics registry
	registry := prometheus.NewRegistry()
	client, err := NewClient(ClientOptions{
		URL:               lookupURL,
		MetricsRegisterer: registry,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := fmt.Sprintf("test-ack-id-list-%v", time.Now().Nanosecond())

	consumer := createSharedConsumer(t, client, topic, enableBatchIndexAck)
	sendMessages(t, client, topic, 0, 5, true)  // entry 0: [0, 1, 2, 3, 4]
	sendMessages(t, client, topic, 5, 3, false) // entry 2: [5], 3: [6], 4: [7]
	sendMessages(t, client, topic, 8, 2, true)  // entry 5: [8, 9]

	msgs := receiveMessages(t, consumer, 10)
	originalMsgIDs := make([]MessageID, 0)
	for i := 0; i < 10; i++ {
		originalMsgIDs = append(originalMsgIDs, msgs[i].ID())
		assert.Equal(t, fmt.Sprintf("msg-%d", i), string(msgs[i].Payload()))
	}

	ackedIndexes := []int{0, 2, 3, 6, 8, 9}
	unackedIndexes := []int{1, 4, 5, 7}
	if !enableBatchIndexAck {
		// [0, 4] is the first batch range but only partial of it is acked
		unackedIndexes = []int{0, 1, 2, 3, 4, 5, 7}
	}
	msgIDs := make([]MessageID, len(ackedIndexes))
	for i := 0; i < len(ackedIndexes); i++ {
		msgIDs[i] = msgs[ackedIndexes[i]].ID()
	}
	assert.Nil(t, consumer.AckIDList(msgIDs))
	ackCnt, err := getAckCount(registry)
	expectedAckCnt := len(msgIDs)
	assert.NoError(t, err)
	assert.Equal(t, expectedAckCnt, ackCnt)
	consumer.Close()

	consumer = createSharedConsumer(t, client, topic, enableBatchIndexAck)
	msgs = receiveMessages(t, consumer, len(unackedIndexes))
	for i := 0; i < len(unackedIndexes); i++ {
		assert.Equal(t, fmt.Sprintf("msg-%d", unackedIndexes[i]), string(msgs[i].Payload()))
	}

	if !enableBatchIndexAck {
		msgIDs = make([]MessageID, 0)
		for i := 0; i < 5; i++ {
			msgIDs = append(msgIDs, originalMsgIDs[i])
		}
		assert.Nil(t, consumer.AckIDList(msgIDs))
		expectedAckCnt = expectedAckCnt + len(msgIDs)
		ackCnt, err = getAckCount(registry)
		assert.NoError(t, err)
		assert.Equal(t, expectedAckCnt, ackCnt)
		consumer.Close()

		consumer = createSharedConsumer(t, client, topic, enableBatchIndexAck)
		msgs = receiveMessages(t, consumer, 2)
		assert.Equal(t, "msg-5", string(msgs[0].Payload()))
		assert.Equal(t, "msg-7", string(msgs[1].Payload()))
		consumer.Close()
	}
	consumer.Close()
	err = consumer.AckIDList(msgIDs)
	assert.NotNil(t, err)
	if ackError := err.(AckError); ackError != nil {
		assert.Equal(t, len(msgIDs), len(ackError))
		for _, id := range msgIDs {
			assert.Contains(t, ackError, id)
			assert.Equal(t, "consumer state is closed", ackError[id].Error())
		}
	} else {
		assert.Fail(t, "AckIDList should return AckError")
	}

	ackCnt, err = getAckCount(registry)
	assert.NoError(t, err)
	assert.Equal(t, expectedAckCnt, ackCnt) // The Ack Counter shouldn't be increased.
}

func createSharedConsumer(t *testing.T, client Client, topic string, enableBatchIndexAck bool) Consumer {
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                          topic,
		SubscriptionName:               "my-sub",
		SubscriptionInitialPosition:    SubscriptionPositionEarliest,
		Type:                           Shared,
		EnableBatchIndexAcknowledgment: enableBatchIndexAck,
		AckWithResponse:                true,
	})
	assert.Nil(t, err)
	return consumer
}

func sendMessages(t *testing.T, client Client, topic string, startIndex int, numMessages int, batching bool) {
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:                   topic,
		DisableBatching:         !batching,
		BatchingMaxMessages:     uint(numMessages),
		BatchingMaxSize:         1024 * 1024 * 10,
		BatchingMaxPublishDelay: 1 * time.Hour,
	})
	assert.Nil(t, err)
	defer producer.Close()

	ctx := context.Background()
	for i := 0; i < numMessages; i++ {
		msg := &ProducerMessage{Payload: []byte(fmt.Sprintf("msg-%d", startIndex+i))}
		if batching {
			producer.SendAsync(ctx, msg, func(_ MessageID, _ *ProducerMessage, err error) {
				if err != nil {
					t.Logf("Failed to send message: %v", err)
				}
			})
		} else {
			if _, err := producer.Send(ctx, msg); err != nil {
				assert.Fail(t, "Failed to send message: %v", err)
			}
		}
	}
	assert.Nil(t, producer.FlushWithCtx(ctx))
}

func receiveMessages(t *testing.T, consumer Consumer, numMessages int) []Message {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msgs := make([]Message, 0)
	for i := 0; i < numMessages; i++ {
		if msg, err := consumer.Receive(ctx); err == nil {
			msgs = append(msgs, msg)
		} else {
			t.Logf("Failed to receive message: %v", err)
			break
		}
	}
	assert.Equal(t, numMessages, len(msgs))
	return msgs
}

func TestAckResponseNotBlocked(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL:              lookupURL,
		OperationTimeout: 5 * time.Second,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := fmt.Sprintf("test-ack-response-not-blocked-%v", time.Now().Nanosecond())
	assert.Nil(t, createPartitionedTopic(topic, 10))

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)

	ctx := context.Background()
	numMessages := 1000
	for i := 0; i < numMessages; i++ {
		producer.SendAsync(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("value-%d", i)),
		}, func(_ MessageID, _ *ProducerMessage, err error) {
			if err != nil {
				t.Fatal(err)
			}
		})
		if i%100 == 99 {
			assert.Nil(t, producer.FlushWithCtx(ctx))
		}
	}
	producer.FlushWithCtx(ctx)
	producer.Close()

	// Set a small receiver queue size to trigger ack response blocking if the internal `queueCh`
	// is a channel with the same size
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                          topic,
		SubscriptionName:               "my-sub",
		SubscriptionInitialPosition:    SubscriptionPositionEarliest,
		Type:                           KeyShared,
		EnableBatchIndexAcknowledgment: true,
		AckWithResponse:                true,
		ReceiverQueueSize:              5,
	})
	assert.Nil(t, err)
	msgIDs := make([]MessageID, 0)
	for i := 0; i < numMessages; i++ {
		if msg, err := consumer.Receive(context.Background()); err != nil {
			t.Fatal(err)
		} else {
			msgIDs = append(msgIDs, msg.ID())
			if len(msgIDs) >= 10 {
				if err := consumer.AckIDList(msgIDs); err != nil {
					t.Fatal("Failed to acked messages: ", msgIDs, " ", err)
				} else {
					t.Log("Acked messages: ", msgIDs)
				}
				msgIDs = msgIDs[:0]
			}
		}
	}
}

func TestConsumerKeepReconnectingAndThenCallClose(t *testing.T) {
	req := testcontainers.ContainerRequest{
		Image:        getPulsarTestImage(),
		ExposedPorts: []string{"6650/tcp", "8080/tcp"},
		WaitingFor:   wait.ForExposedPort(),
		Cmd:          []string{"bin/pulsar", "standalone", "-nfw", "--advertised-address", "localhost"},
	}
	c, err := testcontainers.GenericContainer(context.Background(), testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	require.NoError(t, err, "Failed to start the pulsar container")
	endpoint, err := c.PortEndpoint(context.Background(), "6650", "pulsar")
	require.NoError(t, err, "Failed to get the pulsar endpoint")

	client, err := NewClient(ClientOptions{
		URL:               endpoint,
		ConnectionTimeout: 5 * time.Second,
		OperationTimeout:  5 * time.Second,
	})
	require.NoError(t, err)
	defer client.Close()

	var testConsumer Consumer
	require.Eventually(t, func() bool {
		testConsumer, err = client.Subscribe(ConsumerOptions{
			Topic:            newTopicName(),
			Schema:           NewBytesSchema(nil),
			SubscriptionName: "test-sub",
		})
		return err == nil
	}, 30*time.Second, 1*time.Second)
	_ = c.Terminate(context.Background())
	require.Eventually(t, func() bool {
		testConsumer.Close()
		return true
	}, 30*time.Second, 1*time.Second)
}

func TestClientVersion(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	cfg := &config.Config{}
	admin, err := admin.New(cfg)
	assert.NoError(t, err)
	assert.NotNil(t, admin)

	topicName, err := utils.GetTopicName(topic)
	assert.Nil(t, err)
	topicState, err := admin.Topics().GetStats(*topicName)
	assert.Nil(t, err)
	publisher := topicState.Publishers[0]
	assert.True(t, strings.HasPrefix(publisher.ClientVersion, "Pulsar-Go-version"))
	assert.NotContains(t, publisher.ClientVersion, " ")

	topic = newTopicName()
	client, err = NewClient(ClientOptions{
		URL:         lookupURL,
		Description: "test-client",
	})
	assert.Nil(t, err)
	producer, err = client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)
	topicName, err = utils.GetTopicName(topic)
	assert.Nil(t, err)
	topicState, err = admin.Topics().GetStats(*topicName)
	assert.Nil(t, err)
	publisher = topicState.Publishers[0]
	assert.True(t, strings.HasPrefix(publisher.ClientVersion, "Pulsar-Go-version"))
	assert.True(t, strings.HasSuffix(publisher.ClientVersion, "-test-client"))
	assert.NotContains(t, publisher.ClientVersion, " ")
}

func TestSelectConnectionForSameConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL:                     serviceURL,
		MaxConnectionsPerBroker: 10,
	})
	assert.NoError(t, err)
	defer client.Close()

	topicName := newTopicName()

	_consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topicName,
		SubscriptionName: "sub-1",
		Type:             Shared,
	})
	assert.NoError(t, err)
	defer _consumer.Close()

	partitionConsumerImpl := _consumer.(*consumer).partitionConsumers()[0]
	conn := partitionConsumerImpl._getConn()

	for i := 0; i < 5; i++ {
		grabConnRetryingServiceNotReady(t, partitionConsumerImpl)
		assert.Equal(t, conn.ID(), partitionConsumerImpl._getConn().ID(),
			"The consumer uses a different connection when reconnecting")
	}
}

// grabConnRetryingServiceNotReady re-subscribes the partition consumer like a reconnect does.
// A broker that already has a consumer with the same id on the connection may answer
// ServiceNotReady instead of success: it closes the existing consumer so that the messages
// dispatched to it are redelivered, and the client has to subscribe again. The reconnect loop
// retries on this error, so the helper does the same. Older brokers succeed on the first attempt.
func grabConnRetryingServiceNotReady(t *testing.T, pc *partitionConsumer) {
	t.Helper()
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		err = pc.grabConn(assignedBrokerTarget{})
		if err == nil || !strings.Contains(err.Error(), "ServiceNotReady") {
			break
		}
	}
	require.NoError(t, err)
}

func TestInternalTopicSubscribeToPartitionsDoesNotBlockExistingPartitionLookup(t *testing.T) {
	lookupURL, err := url.Parse("pulsar://localhost:6650")
	require.NoError(t, err)

	allowSubscribe := make(chan struct{})
	subscribeStarted := make(chan struct{})
	var releaseSubscribe sync.Once

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	log := plog.NewLoggerWithSlog(logger)

	rpcClient := &blockingSubscribeRPCClient{
		lookupResult:     &internal.LookupResult{LogicalAddr: lookupURL, PhysicalAddr: lookupURL},
		subscribeStarted: subscribeStarted,
		allowSubscribe:   allowSubscribe,
		subscribeErr:     errors.New("stop subscribe after lookup check"),
		nextConsumerID:   1,
	}

	c := newInternalTopicPartitionTestConsumer(internalTopicPartitionTestConsumerOptions{
		conn:             dummyConnection{},
		rpcClient:        rpcClient,
		partitions:       2,
		log:              log,
		consumerOptions:  ConsumerOptions{SubscriptionName: "test-sub", NackPrecisionBit: ptr(defaultNackPrecisionBit)},
		initialConsumers: []*partitionConsumer{{topic: "persistent://public/default/test-topic-partition-0"}},
	})

	go func() {
		c.internalTopicSubscribeToPartitions()
	}()

	select {
	case <-subscribeStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for partition discovery to start subscribing the new partition")
	}

	lookupErrCh := make(chan error, 1)
	go func() {
		_, err := findPartitionConsumer(c.partitionConsumers(), &messageID{partitionIdx: 0})
		lookupErrCh <- err
	}()

	select {
	case err := <-lookupErrCh:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		releaseSubscribe.Do(func() { close(allowSubscribe) })
		select {
		case <-lookupErrCh:
		case <-time.After(time.Second):
			t.Fatal("existing partition lookup stayed blocked even after partition discovery stopped")
		}
		t.Fatal("existing partition lookup blocked while a new partition was being added")
	}

	releaseSubscribe.Do(func() { close(allowSubscribe) })
}

func TestInternalTopicSubscribeToPartitionsPublishesConsumersBeforeDispatchingMessages(t *testing.T) {
	lookupURL, err := url.Parse("pulsar://localhost:6650")
	require.NoError(t, err)

	partitionOneSubscribed := make(chan struct{})
	partitionOneFlowed := make(chan struct{})
	partitionTwoBlocked := make(chan struct{})
	allowPartitionTwo := make(chan struct{})
	cnx := newPartitionExpansionRaceConnection()
	rpcClient := &partitionExpansionRaceRPCClient{
		lookupResult:           &internal.LookupResult{LogicalAddr: lookupURL, PhysicalAddr: lookupURL},
		cnx:                    cnx,
		partitionOneSubscribed: partitionOneSubscribed,
		partitionOneFlowed:     partitionOneFlowed,
		partitionTwoBlocked:    partitionTwoBlocked,
		allowPartitionTwo:      allowPartitionTwo,
	}

	c := newInternalTopicPartitionTestConsumer(internalTopicPartitionTestConsumerOptions{
		conn:       cnx,
		rpcClient:  rpcClient,
		partitions: 3,
		log:        plog.DefaultNopLogger(),
		consumerOptions: ConsumerOptions{
			SubscriptionName:  "test-sub",
			ReceiverQueueSize: 1,
			NackPrecisionBit:  ptr(defaultNackPrecisionBit),
			AckWithResponse:   true,
		},
		initialConsumers: []*partitionConsumer{{topic: "persistent://public/default/test-topic-partition-0"}},
		dlq:              &dlqRouter{},
	})

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.internalTopicSubscribeToPartitions()
	}()

	select {
	case <-partitionOneSubscribed:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for partition 1 to subscribe")
	}

	select {
	case <-partitionTwoBlocked:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for partition 2 subscribe to block")
	}

	require.Len(t, c.partitionConsumers(), 1)
	select {
	case <-partitionOneFlowed:
		t.Fatal("new partition dispatcher requested permits before c.consumers contained the new partition")
	case <-time.After(200 * time.Millisecond):
	}

	close(allowPartitionTwo)

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for partition discovery to finish")
	}
	require.Len(t, c.partitionConsumers(), 3)

	select {
	case <-partitionOneFlowed:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for partition 1 dispatcher to request permits")
	}

	handler := cnx.handler(rpcClient.partitionOneConsumerID.Load())
	require.NotNil(t, handler)
	err = handler.MessageReceived(&pb.CommandMessage{
		MessageId: &pb.MessageIdData{
			LedgerId: proto.Uint64(1),
			EntryId:  proto.Uint64(1),
		},
	}, internal.NewBufferWrapper(rawCompatSingleMessage))
	require.NoError(t, err)

	var cm ConsumerMessage
	select {
	case cm = <-c.messageCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the queued partition 1 message to dispatch")
	}
	require.Equal(t, int32(1), cm.Message.ID().PartitionIdx())
	require.NoError(t, c.AckID(cm.Message.ID()))

	for _, pc := range c.partitionConsumers()[1:] {
		pc.Close()
	}
}

// partitionUpdateFailsRPCClient makes the SUBSCRIBE for a newly added partition fail,
// simulating a transient lookup/subscribe error while partitions are being added to an
// existing consumer. It also answers the id and CLOSE_CONSUMER requests that creating and
// closing partition consumers send.
type partitionUpdateFailsRPCClient struct {
	internal.RPCClient
	lookupResult *internal.LookupResult
	subscribeErr error
	requestID    atomic.Uint64
	consumerID   atomic.Uint64
}

func (r *partitionUpdateFailsRPCClient) NewRequestID() uint64 { return r.requestID.Add(1) }

func (r *partitionUpdateFailsRPCClient) NewProducerID() uint64 { return r.requestID.Add(1) }

func (r *partitionUpdateFailsRPCClient) NewConsumerID() uint64 { return r.consumerID.Add(1) }

func (r *partitionUpdateFailsRPCClient) RequestOnCnxNoWait(
	_ context.Context, _ internal.Connection, _ pb.BaseCommand_Type, _ proto.Message,
) error {
	return nil
}

func (r *partitionUpdateFailsRPCClient) RequestOnCnx(
	_ context.Context, _ internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
) (*internal.RPCResult, error) {
	switch cmdType {
	case pb.BaseCommand_SUBSCRIBE:
		return nil, r.subscribeErr
	case pb.BaseCommand_CLOSE_CONSUMER:
		return nil, nil
	default:
		return nil, fmt.Errorf("unexpected command type %v", cmdType)
	}
}

func (r *partitionUpdateFailsRPCClient) LookupService(_ string) (internal.LookupService, error) {
	return &grabConnMockLookup{result: r.lookupResult}, nil
}

// TestFailedPartitionUpdateDoesNotCloseRunningPartitionConsumers verifies that when
// internalTopicSubscribeToPartitions fails to create the consumer for a new partition, the
// cleanup closes only the consumers created in that call and leaves the partition consumers
// that were already running untouched. Closing the existing consumers would leave the parent
// consumer holding closed partition consumers in c.consumers and stop delivery from them,
// because the error path returns before c.consumers is updated and background discovery does
// not recreate them (the stored partition count has not changed).
// See https://github.com/apache/pulsar-client-go/issues/1741
func TestFailedPartitionUpdateDoesNotCloseRunningPartitionConsumers(t *testing.T) {
	brokerURL, err := url.Parse("pulsar://localhost:6650")
	require.NoError(t, err)

	rpcClient := &partitionUpdateFailsRPCClient{
		lookupResult: &internal.LookupResult{LogicalAddr: brokerURL, PhysicalAddr: brokerURL},
		subscribeErr: errors.New("subscribe timed out"),
	}

	// An already-running partition consumer for partition 0. It is fully set up so that
	// Close() completes (a running events loop) and closing it is observable through its state.
	oldPC := &partitionConsumer{
		client: &client{
			rpcClient: rpcClient,
			log:       plog.DefaultNopLogger(),
		},
		topic:                "persistent://public/default/test-topic-partition-0",
		name:                 "test-consumer",
		consumerID:           100,
		options:              &partitionConsumerOpts{subscription: "test-sub"},
		log:                  plog.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		metrics:              newTestMetrics(),
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 10),
		connectClosedCh:      make(chan *connectionClosed, 1),
		closeCh:              make(chan struct{}),
		eventsLoopDone:       make(chan struct{}),
		ackGroupingTracker:   newNonPersistentAckGroupingTracker(),
	}
	oldPC.chunkedMsgCtxMap = newChunkedMsgCtxMap(1, oldPC)
	oldPC.ctx, oldPC.cancelFunc = context.WithCancel(context.Background())
	oldPC._setConn(dummyConnection{})
	oldPC.setConsumerState(consumerReady)
	go oldPC.runEventsLoop()
	t.Cleanup(oldPC.Close)

	// The topic grows from 1 to 2 partitions; creating the consumer for partition 1 fails.
	c := newInternalTopicPartitionTestConsumer(internalTopicPartitionTestConsumerOptions{
		conn:             dummyConnection{},
		rpcClient:        rpcClient,
		partitions:       2,
		log:              plog.DefaultNopLogger(),
		consumerOptions:  ConsumerOptions{SubscriptionName: "test-sub", NackPrecisionBit: ptr(defaultNackPrecisionBit)},
		initialConsumers: []*partitionConsumer{oldPC},
		dlq:              &dlqRouter{},
	})

	err = c.internalTopicSubscribeToPartitions()
	require.Error(t, err, "creating the consumer for the new partition must fail")

	// The failed update must not have closed the already-running partition consumer.
	require.Equal(t, consumerState(consumerReady), oldPC.getConsumerState(),
		"a failed partition update must not close the partition consumers that are already running")
}

type internalTopicPartitionTestConsumerOptions struct {
	conn             internal.Connection
	rpcClient        internal.RPCClient
	partitions       int
	log              plog.Logger
	consumerOptions  ConsumerOptions
	initialConsumers []*partitionConsumer
	dlq              *dlqRouter
}

func newInternalTopicPartitionTestConsumer(opts internalTopicPartitionTestConsumerOptions) *consumer {
	var consumers atomic.Value
	consumers.Store(append([]*partitionConsumer(nil), opts.initialConsumers...))

	return &consumer{
		topic: "persistent://public/default/test-topic",
		client: &client{
			cnxPool:       &blockingConnPool{cnx: opts.conn},
			rpcClient:     opts.rpcClient,
			lookupService: &partitionMetadataLookup{partitions: opts.partitions},
			log:           opts.log,
		},
		options:      opts.consumerOptions,
		consumers:    consumers,
		messageCh:    make(chan ConsumerMessage, 1),
		closeCh:      make(chan struct{}),
		errorCh:      make(chan error, 1),
		consumerName: "test-consumer",
		dlq:          opts.dlq,
		log:          opts.log,
		metrics:      newTestMetrics(),
	}
}

type partitionMetadataLookup struct {
	internal.LookupService
	partitions int
}

func (l *partitionMetadataLookup) GetPartitionedTopicMetadata(_ string) (*internal.PartitionedTopicMetadata, error) {
	return &internal.PartitionedTopicMetadata{Partitions: l.partitions}, nil
}

type blockingConnPool struct {
	internal.ConnectionPool
	cnx internal.Connection
}

func (p *blockingConnPool) GetConnection(_ *url.URL, _ *url.URL, _ int32) (internal.Connection, error) {
	return p.cnx, nil
}

func (p *blockingConnPool) GetConnections() map[string]internal.Connection {
	return map[string]internal.Connection{}
}

func (p *blockingConnPool) GenerateRoundRobinIndex() int32 {
	return 0
}

func (p *blockingConnPool) Close() {}

type partitionExpansionRaceConnection struct {
	dummyConnection
	mu       sync.Mutex
	handlers map[uint64]internal.ConsumerHandler
}

func newPartitionExpansionRaceConnection() *partitionExpansionRaceConnection {
	return &partitionExpansionRaceConnection{handlers: make(map[uint64]internal.ConsumerHandler)}
}

func (c *partitionExpansionRaceConnection) AddConsumeHandler(id uint64, handler internal.ConsumerHandler) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[id] = handler
	return nil
}

func (c *partitionExpansionRaceConnection) DeleteConsumeHandler(id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.handlers, id)
}

func (c *partitionExpansionRaceConnection) handler(id uint64) internal.ConsumerHandler {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.handlers[id]
}

type partitionExpansionRaceRPCClient struct {
	internal.RPCClient
	lookupResult           *internal.LookupResult
	cnx                    *partitionExpansionRaceConnection
	partitionOneSubscribed chan struct{}
	partitionOneFlowed     chan struct{}
	partitionTwoBlocked    chan struct{}
	allowPartitionTwo      chan struct{}
	requestID              atomic.Uint64
	consumerID             atomic.Uint64
	partitionOneConsumerID atomic.Uint64
	partitionOneOnce       sync.Once
	partitionOneFlowOnce   sync.Once
	partitionTwoOnce       sync.Once
}

func (r *partitionExpansionRaceRPCClient) NewRequestID() uint64 {
	return r.requestID.Add(1)
}

func (r *partitionExpansionRaceRPCClient) NewProducerID() uint64 {
	return r.requestID.Add(1)
}

func (r *partitionExpansionRaceRPCClient) NewConsumerID() uint64 {
	return r.consumerID.Add(1)
}

func (r *partitionExpansionRaceRPCClient) RequestOnCnxNoWait(
	_ context.Context, _ internal.Connection, cmdType pb.BaseCommand_Type, msg proto.Message,
) error {
	if cmdType == pb.BaseCommand_FLOW {
		flow := msg.(*pb.CommandFlow)
		if flow.GetConsumerId() == r.partitionOneConsumerID.Load() {
			r.partitionOneFlowOnce.Do(func() { close(r.partitionOneFlowed) })
		}
	}
	return nil
}

func (r *partitionExpansionRaceRPCClient) RequestOnCnx(
	_ context.Context, _ internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, msg proto.Message,
) (*internal.RPCResult, error) {
	switch cmdType {
	case pb.BaseCommand_SUBSCRIBE:
		return r.handleSubscribe(msg.(*pb.CommandSubscribe))
	case pb.BaseCommand_ACK, pb.BaseCommand_CLOSE_CONSUMER:
		return r.success(), nil
	default:
		return nil, fmt.Errorf("unexpected command type %v", cmdType)
	}
}

func (r *partitionExpansionRaceRPCClient) handleSubscribe(cmd *pb.CommandSubscribe) (*internal.RPCResult, error) {
	switch {
	case strings.HasSuffix(cmd.GetTopic(), "-partition-1"):
		r.partitionOneConsumerID.Store(cmd.GetConsumerId())
		r.partitionOneOnce.Do(func() { close(r.partitionOneSubscribed) })
		return r.success(), nil
	case strings.HasSuffix(cmd.GetTopic(), "-partition-2"):
		r.partitionTwoOnce.Do(func() { close(r.partitionTwoBlocked) })
		<-r.allowPartitionTwo
		return r.success(), nil
	default:
		return nil, fmt.Errorf("unexpected subscribe topic %s", cmd.GetTopic())
	}
}

func (r *partitionExpansionRaceRPCClient) success() *internal.RPCResult {
	successType := pb.BaseCommand_SUCCESS
	return &internal.RPCResult{
		Response: &pb.BaseCommand{Type: &successType},
		Cnx:      r.cnx,
	}
}

func (r *partitionExpansionRaceRPCClient) LookupService(_ string) (internal.LookupService, error) {
	return &grabConnMockLookup{result: r.lookupResult}, nil
}

type blockingSubscribeRPCClient struct {
	internal.RPCClient
	lookupResult     *internal.LookupResult
	subscribeStarted chan struct{}
	allowSubscribe   chan struct{}
	subscribeErr     error
	nextConsumerID   uint64
	startOnce        sync.Once
}

func (r *blockingSubscribeRPCClient) NewRequestID() uint64 {
	return 1
}

func (r *blockingSubscribeRPCClient) NewProducerID() uint64 {
	return 1
}

func (r *blockingSubscribeRPCClient) NewConsumerID() uint64 {
	id := r.nextConsumerID
	r.nextConsumerID++
	return id
}

func (r *blockingSubscribeRPCClient) RequestOnCnxNoWait(
	_ context.Context, _ internal.Connection, _ pb.BaseCommand_Type, _ proto.Message) error {
	return nil
}

func (r *blockingSubscribeRPCClient) RequestOnCnx(
	_ context.Context, _ internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
) (*internal.RPCResult, error) {
	switch cmdType {
	case pb.BaseCommand_SUBSCRIBE:
		r.startOnce.Do(func() { close(r.subscribeStarted) })
		<-r.allowSubscribe
		return nil, r.subscribeErr
	case pb.BaseCommand_CLOSE_CONSUMER:
		return nil, nil
	default:
		return nil, fmt.Errorf("unexpected command type %v", cmdType)
	}
}

func (r *blockingSubscribeRPCClient) LookupService(_ string) (internal.LookupService, error) {
	return &grabConnMockLookup{result: r.lookupResult}, nil
}

// closeInterceptor captures the (consumer, err) pair delivered to
// ConsumerCloseInterceptor.OnConsumerClose and signals via fired.
type closeInterceptor struct {
	fired    chan struct{}
	consumer Consumer
	err      error
	once     sync.Once
}

func (c *closeInterceptor) BeforeConsume(_ ConsumerMessage)              {}
func (c *closeInterceptor) OnAcknowledge(_ Consumer, _ MessageID)        {}
func (c *closeInterceptor) OnNegativeAcksSend(_ Consumer, _ []MessageID) {}
func (c *closeInterceptor) OnConsumerClose(consumer Consumer, err error) {
	c.once.Do(func() {
		c.consumer = consumer
		c.err = err
		close(c.fired)
	})
}

func TestConsumerOnCloseInterceptorOnMaxReconnect(t *testing.T) {
	req := testcontainers.ContainerRequest{
		Image:        getPulsarTestImage(),
		ExposedPorts: []string{"6650/tcp", "8080/tcp"},
		WaitingFor:   wait.ForExposedPort(),
		Cmd:          []string{"bin/pulsar", "standalone", "-nfw", "--advertised-address", "localhost"},
	}
	c, err := testcontainers.GenericContainer(context.Background(), testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := c.Terminate(context.Background()); err != nil {
			t.Logf("container terminate (cleanup) returned: %v", err)
		}
	})
	endpoint, err := c.PortEndpoint(context.Background(), "6650", "pulsar")
	require.NoError(t, err)

	pulsarClient, err := NewClient(ClientOptions{
		URL:               endpoint,
		ConnectionTimeout: 3 * time.Second,
		OperationTimeout:  5 * time.Second,
	})
	require.NoError(t, err)
	defer pulsarClient.Close()

	maxRetry := uint(1)
	interceptor := &closeInterceptor{fired: make(chan struct{})}

	topic := newTopicName()
	var testConsumer Consumer
	require.Eventually(t, func() bool {
		testConsumer, err = pulsarClient.Subscribe(ConsumerOptions{
			Topic:                topic,
			SubscriptionName:     "test-on-close-interceptor",
			MaxReconnectToBroker: &maxRetry,
			BackOffPolicyFunc: func() backoff.Policy {
				return newTestBackoffPolicy(100*time.Millisecond, 1*time.Second)
			},
			Interceptors: ConsumerInterceptors{interceptor},
		})
		return err == nil
	}, 30*time.Second, 1*time.Second)
	defer testConsumer.Close()

	require.NoError(t, c.Terminate(context.Background()))

	select {
	case <-interceptor.fired:
	case <-time.After(30 * time.Second):
		t.Fatal("OnConsumerClose was not called within timeout")
	}

	assert.NotNil(t, interceptor.err, "interceptor should receive the cause of the close")
	assert.Equal(t, testConsumer, interceptor.consumer, "interceptor should receive the parent consumer")

	pc := testConsumer.(*consumer).partitionConsumers()[0]
	require.Eventually(t, func() bool {
		return pc.getConsumerState() == consumerClosed
	}, 30*time.Second, 100*time.Millisecond, "consumer should be closed after exhausting max reconnect retries")
}

func TestConsumerOnCloseInterceptorOnUserClose(t *testing.T) {
	aClient, err := NewClient(ClientOptions{URL: serviceURL})
	require.NoError(t, err)
	defer aClient.Close()

	interceptor := &closeInterceptor{fired: make(chan struct{})}
	aConsumer, err := aClient.Subscribe(ConsumerOptions{
		Topic:            newTopicName(),
		SubscriptionName: "test-on-close-user",
		Interceptors:     ConsumerInterceptors{interceptor},
	})
	require.NoError(t, err)

	aConsumer.Close()

	select {
	case <-interceptor.fired:
	case <-time.After(5 * time.Second):
		t.Fatal("OnConsumerClose was not called within timeout")
	}

	assert.Nil(t, interceptor.err, "user-initiated close should report nil cause")
	assert.Equal(t, aConsumer, interceptor.consumer)
}

func TestIsNonRetriableSubscribeError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"topic not found", errors.New("TopicNotFound: topic does not exist"), true},
		{"topic terminated", errors.New("TopicTerminatedError: topic was terminated"), true},
		{"subscription not found", errors.New("SubscriptionNotFound: sub does not exist"), true},
		{"authorization", errors.New("AuthorizationError: not authorized"), true},
		{"consumer busy", errors.New("ConsumerBusy: another consumer attached"), true},
		{"invalid topic name", errors.New("InvalidTopicName: bad name"), true},
		{"incompatible schema", errors.New("IncompatibleSchema: schema mismatch"), true},
		{"consumer assign error", errors.New("ConsumerAssignError: dispatcher assign failed"), true},
		{"not allowed", errors.New("NotAllowedError: action not permitted"), true},
		{"service not ready (retriable)", errors.New("ServiceNotReady: please retry"), false},
		{"metadata error (retriable)", errors.New("MetadataError: zk timeout"), false},
		{"plain network error (retriable)", errors.New("dial tcp: i/o timeout"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isNonRetriableSubscribeError(tc.err))
		})
	}
}

// lookupServiceWrapper embeds the original LookupService and only overrides
// GetPartitionedTopicMetadata to record the topics that were queried.
type lookupServiceWrapper struct {
	internal.LookupService
	mu           sync.Mutex
	calledTopics []string
}

func (w *lookupServiceWrapper) GetPartitionedTopicMetadata(topic string) (*internal.PartitionedTopicMetadata, error) {
	w.mu.Lock()
	w.calledTopics = append(w.calledTopics, topic)
	w.mu.Unlock()
	return &internal.PartitionedTopicMetadata{Partitions: 0}, nil
}

// TestConsumerWithDLQRetryTopicNoGetPartitionedTopicMetadata verifies that when custom DLQ and Retry
// topics are provided in DLQPolicy, the resolveTopic function should NOT call GetPartitionedTopicMetadata
// to check old-format DLQ/Retry topics. This ensures the optimization path works correctly.
func TestConsumerWithDLQRetryTopicNoGetPartitionedTopicMetadata(t *testing.T) {
	// Create a real client with a short operation timeout so that the subsequent
	// consumer creation (which requires a broker connection) fails quickly.
	c, err := NewClient(ClientOptions{
		URL:                     serviceURL,
		MaxConnectionsPerBroker: 10,
		OperationTimeout:        1 * time.Second,
	})
	assert.NoError(t, err)
	defer c.Close()

	// Replace the client's internal lookupService with our wrapper to intercept
	// and record all GetPartitionedTopicMetadata calls.
	realClient := c.(*client)
	wrapper := &lookupServiceWrapper{LookupService: realClient.lookupService}
	realClient.lookupService = wrapper

	// Subscribe with custom DLQ and Retry topics specified.
	// The Subscribe call will fail due to no broker connection, but the
	// resolveTopic logic executes before the connection attempt.
	_, _ = c.Subscribe(ConsumerOptions{
		Topic:            "persistent://public/default/test-topic",
		SubscriptionName: "test-subscription",
		RetryEnable:      true,
		DLQ: &DLQPolicy{
			MaxDeliveries:    3,
			DeadLetterTopic:  "persistent://public/default/my-dlq-topic",
			RetryLetterTopic: "persistent://public/default/my-retry-topic",
		},
	})

	// These are the old-format topics that resolveTopic would check via
	// GetPartitionedTopicMetadata if no custom topics were provided.
	oldDlqTopic := "persistent://public/default/test-subscription" + DlqTopicSuffix
	oldRetryTopic := "persistent://public/default/test-subscription" + RetryTopicSuffix

	// Verify that GetPartitionedTopicMetadata was never called with old-format topics.
	// When custom DLQ/Retry topics are provided, resolveTopic should return them directly
	// without checking whether old-format topics exist.
	wrapper.mu.Lock()
	defer wrapper.mu.Unlock()
	for _, topic := range wrapper.calledTopics {
		assert.NotEqual(t, oldDlqTopic, topic,
			"GetPartitionedTopicMetadata should not be called with old DLQ topic when custom DLQ topic is provided")
		assert.NotEqual(t, oldRetryTopic, topic,
			"GetPartitionedTopicMetadata should not be called with old Retry topic when custom Retry topic is provided")
	}
}

func drainUntilTimeout(t *testing.T, consumer Consumer, perMsgTimeout time.Duration) int {
	t.Helper()
	count := 0
	for {
		ctx, cancel := context.WithTimeout(context.Background(), perMsgTimeout)
		msg, err := consumer.Receive(ctx)
		cancel()
		if err != nil {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			return count
		}

		require.NoError(t, consumer.Ack(msg))

		count++
	}
}

func drainExactly(t *testing.T, consumer Consumer, want int) {
	t.Helper()
	for i := 0; i < want; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		msg, err := consumer.Receive(ctx)
		cancel()
		require.NoError(t, err)
		require.NoError(t, consumer.Ack(msg))
	}
}

func TestConsumerPauseResume(t *testing.T) {
	aClient, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer aClient.Close()

	topic := newTopicName()
	const numMsg = 20

	aProducer, err := aClient.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer aProducer.Close()

	for i := 0; i < numMsg; i++ {
		_, err := aProducer.Send(context.Background(), &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-%d", i)),
		})
		assert.Nil(t, err)
	}

	aConsumer, err := aClient.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            "pause-resume-sub",
		Type:                        Exclusive,
		ReceiverQueueSize:           5,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer aConsumer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	first, err := aConsumer.Receive(ctx)
	cancel()
	assert.Nil(t, err)
	if err == nil {
		assert.NoError(t, aConsumer.Ack(first))
	}
	received := 1

	aConsumer.Pause()
	aConsumer.Pause()
	assert.True(t, aConsumer.Paused())

	received += drainUntilTimeout(t, aConsumer, 3*time.Second)
	assert.Less(t, received, numMsg, "pause must stop delivery before all messages arrive")

	aConsumer.Resume()
	aConsumer.Resume()
	assert.False(t, aConsumer.Paused())

	drainExactly(t, aConsumer, numMsg-received)
}

func TestPartitionedConsumerPauseResume(t *testing.T) {
	aClient, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer aClient.Close()

	topic := newTopicName()
	makeHTTPCall(t, http.MethodPut, adminURL+"/admin/v2/persistent/public/default/"+topic+"/partitions", "3")

	const numMsg = 30
	aProducer, err := aClient.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer aProducer.Close()

	for i := 0; i < numMsg; i++ {
		_, sendErr := aProducer.Send(context.Background(), &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-%d", i)),
		})
		assert.Nil(t, sendErr)
	}

	aConsumer, err := aClient.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            "pause-resume-partitioned-sub",
		Type:                        Exclusive,
		ReceiverQueueSize:           5,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer aConsumer.Close()

	aConsumer.Pause()
	assert.True(t, aConsumer.Paused())

	receivedWhilePaused := drainUntilTimeout(t, aConsumer, 3*time.Second)
	assert.Less(t, receivedWhilePaused, numMsg, "pause must stop delivery before all messages arrive")

	aConsumer.Resume()
	assert.False(t, aConsumer.Paused())

	drainExactly(t, aConsumer, numMsg-receivedWhilePaused)
}

func TestZeroQueueConsumerPauseResume(t *testing.T) {
	aClient, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer aClient.Close()

	topic := newTopicName()
	aProducer, err := aClient.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer aProducer.Close()

	aConsumer, err := aClient.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "zq-pause-sub",
		Type:                    Exclusive,
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, err)
	defer aConsumer.Close()

	_, err = aProducer.Send(context.Background(), &ProducerMessage{Payload: []byte("hello")})
	assert.Nil(t, err)

	aConsumer.Pause()
	assert.True(t, aConsumer.Paused())

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	msg, err := aConsumer.Receive(ctx)
	cancel()
	assert.Nil(t, msg)
	assert.NotNil(t, err)

	aConsumer.Resume()
	assert.False(t, aConsumer.Paused())

	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	msg, err = aConsumer.Receive(ctx)
	cancel()
	assert.Nil(t, err)
	if assert.NotNil(t, msg) {
		assert.Equal(t, "hello", string(msg.Payload()))
		ackErr := aConsumer.Ack(msg)
		require.NoError(t, ackErr)
	}
}

func TestRegexConsumerPauseResumeInheritsNewTopics(t *testing.T) {
	aClient, err := NewClient(ClientOptions{URL: lookupURL})
	assert.Nil(t, err)
	defer aClient.Close()

	prefix := fmt.Sprintf("persistent://public/default/pause-regex-%d", time.Now().UnixNano())
	aConsumer, err := aClient.Subscribe(ConsumerOptions{
		TopicsPattern:               prefix + "-.*",
		SubscriptionName:            "regex-pause-sub",
		Type:                        Exclusive,
		ReceiverQueueSize:           5,
		AutoDiscoveryPeriod:         1 * time.Second,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	defer aConsumer.Close()

	aConsumer.Pause()
	assert.True(t, aConsumer.Paused())

	const numMsg = 20
	aProducer, err := aClient.CreateProducer(ProducerOptions{
		Topic:           prefix + "-new",
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer aProducer.Close()
	for i := 0; i < numMsg; i++ {
		_, sendErr := aProducer.Send(context.Background(), &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-%d", i)),
		})
		assert.Nil(t, sendErr)
	}

	time.Sleep(3 * time.Second)

	receivedWhilePaused := drainUntilTimeout(t, aConsumer, 3*time.Second)
	assert.Less(t, receivedWhilePaused, numMsg, "newly discovered topic must inherit paused state")

	aConsumer.Resume()
	assert.False(t, aConsumer.Paused())

	drainExactly(t, aConsumer, numMsg-receivedWhilePaused)
}

func TestConsumerSeekWithoutPartitionIndexOnSinglePartitionConsumer(t *testing.T) {
	eventsCh := make(chan interface{}, 1)
	pc := &partitionConsumer{
		topic:                      "persistent://public/default/test-topic",
		eventsCh:                   eventsCh,
		dispatcherSeekingControlCh: make(chan bool, 1),
		log:                        plog.DefaultNopLogger(),
	}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0}, nil, nil, nil)

	c := &consumer{
		topic:     "persistent://public/default/test-topic",
		messageCh: make(chan ConsumerMessage, 1),
	}
	c.consumers.Store([]*partitionConsumer{pc})

	for _, msgID := range []MessageID{EarliestMessageID(), LatestMessageID()} {
		errCh := make(chan error, 1)
		go func() {
			errCh <- c.Seek(msgID)
		}()

		select {
		case event := <-eventsCh:
			req, ok := event.(*seekRequest)
			require.True(t, ok, "expected a seek request, got %T", event)
			assert.Equal(t, msgID.LedgerID(), req.msgID.LedgerID())
			assert.Equal(t, msgID.EntryID(), req.msgID.EntryID())
			close(req.doneCh)
		case err := <-errCh:
			t.Fatalf("Seek(%v) did not reach the partition consumer: %v", msgID, err)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for the seek request for %v", msgID)
		}

		require.NoError(t, <-errCh)
		// Drain the pause signal sent by Seek so that the next Seek does not block.
		<-pc.dispatcherSeekingControlCh
	}

	// A partition index that does not exist is still rejected.
	assert.Error(t, c.Seek(NewMessageID(1, 2, -1, 3)))

	// Ack paths keep rejecting IDs without a partition index.
	assert.Error(t, c.AckID(EarliestMessageID()))
	assert.Error(t, c.AckIDCumulative(LatestMessageID()))
}

// Use real partition dispatchers on a shared channel, with a spy connection
// for the seek requests and a buffered DLQ input we can inspect.
func newSharedChannelConsumer(t *testing.T, ch chan ConsumerMessage, zeroQueue bool) Consumer {
	t.Helper()
	brokerURL, err := url.Parse("pulsar://localhost:6650")
	require.NoError(t, err)
	cnx := newSpyConnection()
	c := &client{
		cnxPool: &grabConnMockPool{cnx: cnx},
		rpcClient: &grabConnSpyRPCClient{
			cnx:          cnx,
			lookupResult: &internal.LookupResult{LogicalAddr: brokerURL, PhysicalAddr: brokerURL},
		},
		lookupService: &partitionMetadataLookup{},
		handlers:      internal.NewClientHandlers(),
		metrics:       internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()),
		log:           plog.DefaultNopLogger(),
	}
	opts := ConsumerOptions{
		Topic:                   "persistent://public/default/test-topic",
		SubscriptionName:        "sub",
		Type:                    Shared,
		MessageChannel:          ch,
		EnableZeroQueueConsumer: zeroQueue,
		NackPrecisionBit:        ptr(defaultNackPrecisionBit),
		DLQ:                     &DLQPolicy{MaxDeliveries: 1, DeadLetterTopic: "test-dlq"},
	}
	if !zeroQueue {
		opts.ReceiverQueueSize = 10
	}
	dlq := &dlqRouter{policy: opts.DLQ, messageCh: make(chan ConsumerMessage, 1), log: c.log}
	sub, err := newInternalConsumer(c, opts, opts.Topic, ch, dlq, &retryRouter{}, false)
	require.NoError(t, err)
	t.Cleanup(sub.Close)
	return sub
}

// With MaxDeliveries=1 even one Nack would route an unseen message to the DLQ
// on redelivery. The application must get the original messages, in order.
func TestConsumerSeekKeepsMessagesOfOtherConsumersSharingChannel(t *testing.T) {
	for _, tc := range []struct {
		name      string
		zeroQueue bool
		byTime    bool
	}{
		{"Seek", false, false},
		{"SeekByTime", false, true},
		{"ZeroQueueSeek", true, false},
		{"ZeroQueueSeekByTime", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := make(chan ConsumerMessage, 4)
			a := newSharedChannelConsumer(t, ch, tc.zeroQueue)
			b := newSharedChannelConsumer(t, ch, false).(*consumer)
			pc := b.partitionConsumers()[0]
			// The initial connection event clears the dispatcher's local batch.
			require.Eventually(t, func() bool {
				pc.permitMu.Lock()
				defer pc.permitMu.Unlock()
				return pc.permitsInitialized
			}, time.Second, time.Millisecond)

			// Fill the channel and leave more messages waiting in B's dispatcher.
			// Restoring B's messages must not wait for the application to read.
			ch <- ConsumerMessage{Consumer: a, Message: &message{}}
			want := make([]*message, cap(ch)+1)
			for i := range want {
				want[i] = &message{msgID: newMessageID(1, int64(i), -1, 0, 0)}
			}
			pc.queueCh <- append([]*message(nil), want...)
			require.Eventually(t, func() bool { return len(ch) == cap(ch) }, time.Second, time.Millisecond)

			done := make(chan error, 1)
			go func() {
				if tc.byTime {
					done <- a.SeekByTime(time.Now())
				} else {
					done <- a.Seek(EarliestMessageID())
				}
			}()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(3 * time.Second):
				t.Fatal("seek blocked on a full shared channel")
			}

			pc.nackTracker.Lock()
			nacks := pc.nackTracker.negativeAcks.Size()
			pc.nackTracker.Unlock()
			assert.Zero(t, nacks)
			for i, msg := range want {
				select {
				case cm := <-ch:
					require.Same(t, b, cm.Consumer)
					require.Same(t, msg, cm.Message, "message %d", i)
					assert.Zero(t, cm.RedeliveryCount())
				case <-time.After(time.Second):
					t.Fatalf("missing message %d", i)
				}
			}
			assert.Empty(t, ch)
			assert.Empty(t, b.dlq.Chan())
		})
	}
}

func TestConcurrentSeeksOnSharedChannel(t *testing.T) {
	ch := make(chan ConsumerMessage, 300)
	a := newSharedChannelConsumer(t, ch, false)
	b := newSharedChannelConsumer(t, ch, true)
	closing := newSharedChannelConsumer(t, ch, false)
	other := &nackRecordingConsumer{}
	for i := 0; i < cap(ch)/3; i++ {
		ch <- ConsumerMessage{Consumer: a, Message: &message{}}
		ch <- ConsumerMessage{Consumer: b, Message: &message{}}
		ch <- ConsumerMessage{Consumer: other, Message: &message{msgID: newMessageID(1, int64(i), -1, 0, 0)}}
	}

	// A dispatcher exiting while either seek drains the channel must
	// release the seek even if it no longer services its control channel.
	done := make(chan error, 3)
	go func() { done <- a.Seek(EarliestMessageID()) }()
	go func() { done <- b.SeekByTime(time.Now()) }()
	go func() {
		closing.Close()
		done <- nil
	}()
	for i := 0; i < 3; i++ {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("concurrent seeks and close blocked each other")
		}
	}

	require.Len(t, ch, cap(ch)/3)
	for i := 0; i < cap(ch)/3; i++ {
		cm := <-ch
		require.Same(t, other, cm.Consumer)
		assert.Equal(t, int64(i), cm.ID().EntryID())
	}
	assert.Empty(t, other.nacked)
}

// Close permits the application to close its channel. A later seek must
// neither drain another consumer's messages nor try to put them back.
func TestSeekAfterCloseLeavesSharedChannelAlone(t *testing.T) {
	ch := make(chan ConsumerMessage, 1)
	c := newSharedChannelConsumer(t, ch, false)
	other := &nackRecordingConsumer{}
	ch <- ConsumerMessage{Consumer: other, Message: &message{}}
	c.Close()
	close(ch)

	require.Error(t, c.Seek(EarliestMessageID()))
	require.Error(t, c.SeekByTime(time.Now()))
	require.Len(t, ch, 1)
	assert.Same(t, other, (<-ch).Consumer)
	assert.Empty(t, other.nacked)
}

// TestConsumerSeekDoesNotBlockWhenReceiverEmptiesMessageCh verifies that Seek does not hang
// when another goroutine receives from the consumer at the same time. The drain loop in
// consumer.Seek checks len(c.messageCh) and then receives from it; if the receiver goroutine
// takes the last buffered message between the two operations, the receive blocks on the
// emptied channel. Since pauseDispatchMessage has put the dispatcher into seeking mode,
// nothing sends to messageCh anymore and Seek never returns.
// See https://github.com/apache/pulsar-client-go/issues/1667.
func TestConsumerSeekDoesNotBlockWhenReceiverEmptiesMessageCh(t *testing.T) {
	const iterations = 80
	blocked := 0
	for i := 0; i < iterations; i++ {
		eventsCh := make(chan interface{}, 1)
		pc := &partitionConsumer{
			topic:                      "persistent://public/default/test-topic",
			eventsCh:                   eventsCh,
			dispatcherSeekingControlCh: make(chan bool, 1),
			log:                        plog.DefaultNopLogger(),
		}
		pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0}, nil, nil, nil)

		c := &consumer{
			topic:     "persistent://public/default/test-topic",
			messageCh: make(chan ConsumerMessage, 1000),
		}
		c.consumers.Store([]*partitionConsumer{pc})

		// Fill the consumer's message channel so the drain loop has work to do while
		// the receiver goroutine races it for the buffered messages.
		for j := 0; j < cap(c.messageCh); j++ {
			c.messageCh <- ConsumerMessage{}
		}

		// A goroutine standing in for the application's receive loop
		// (for m := range consumer.Chan() or a Receive() call).
		recvDone := make(chan struct{})
		go func() {
			for {
				select {
				case _, ok := <-c.messageCh:
					if !ok {
						return
					}
				case <-recvDone:
					return
				}
			}
		}()

		// A goroutine standing in for the dispatcher's events loop: it takes the
		// seek request off eventsCh and completes it.
		go func() {
			if event, ok := <-eventsCh; ok {
				if req, isSeek := event.(*seekRequest); isSeek {
					close(req.doneCh)
				}
			}
		}()

		seekDone := make(chan error, 1)
		go func() {
			seekDone <- c.Seek(EarliestMessageID())
		}()

		select {
		case <-seekDone:
			// Seek completed as expected.
		case <-time.After(500 * time.Millisecond):
			// Seek is stuck in the drain loop waiting on the emptied messageCh.
			// Nothing will ever send to messageCh again while the dispatcher is
			// paused for the seek, so it can never return.
			blocked++
		}
		close(recvDone)
	}
	assert.Equal(t, 0, blocked,
		"Seek was blocked in the drain loop in %d of %d iterations", blocked, iterations)
}

// TestDrainMessageChClosedChannel verifies that drainMessageCh returns on a closed channel
// instead of spinning on its always-ready receive.
func TestDrainMessageChClosedChannel(t *testing.T) {
	ch := make(chan ConsumerMessage, 10)
	for i := 0; i < 5; i++ {
		ch <- ConsumerMessage{}
	}
	close(ch)

	done := make(chan struct{})
	go func() {
		drainMessageCh(ch)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("drainMessageCh did not return on a closed channel")
	}
	assert.Equal(t, 0, len(ch))
}

// TestSeekFailureKeepsMessagesQueuedForApplication verifies that a failed
// Seek does not discard the messages the dispatcher already placed into the
// shared messageCh: when Seek returns an error without a reconnection, the
// application must still receive the messages that were queued before the
// seek (apache/pulsar-client-go#1712).
func TestSeekFailureKeepsMessagesQueuedForApplication(t *testing.T) {
	eventsCh := make(chan interface{}, 1)
	pc := &partitionConsumer{
		topic:                      "persistent://public/default/test-topic",
		eventsCh:                   eventsCh,
		dispatcherSeekingControlCh: make(chan bool, 2),
		log:                        plog.DefaultNopLogger(),
	}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0}, nil, nil, nil)

	c := &consumer{
		topic:     "persistent://public/default/test-topic",
		messageCh: make(chan ConsumerMessage, 4),
	}
	c.consumers.Store([]*partitionConsumer{pc})

	// The dispatcher has already delivered two messages into the shared
	// channel and the application has not called Receive yet.
	for _, payload := range []string{"m1", "m2"} {
		c.messageCh <- ConsumerMessage{Message: &message{payLoad: []byte(payload)}}
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.Seek(EarliestMessageID())
	}()

	// The SEEK request fails without closing the connection (for example a
	// RequestOnCnx timeout), so no reconnection happens.
	select {
	case event := <-eventsCh:
		req, ok := event.(*seekRequest)
		require.True(t, ok, "expected a seek request, got %T", event)
		req.err = internal.ErrRequestTimeOut
		close(req.doneCh)
	case err := <-errCh:
		t.Fatalf("Seek did not reach the partition consumer: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for the seek request")
	}

	// Seek reports the failure to the application.
	require.ErrorIs(t, <-errCh, internal.ErrRequestTimeOut)

	// The failed seek paused the dispatcher and then resumed it, as no reconnection follows.
	assert.True(t, <-pc.dispatcherSeekingControlCh, "expected the pause signal first")
	assert.False(t, <-pc.dispatcherSeekingControlCh, "expected the resume signal after the failed seek")

	// The dispatcher keeps delivering into the same channel.
	c.messageCh <- ConsumerMessage{Message: &message{payLoad: []byte("m4")}}

	// The messages that were queued before the failed seek must still be
	// delivered to the application, in order, before the new message.
	for _, want := range []string{"m1", "m2", "m4"} {
		select {
		case cm := <-c.messageCh:
			assert.Equal(t, want, string(cm.Payload()),
				"message lost or reordered after the failed seek")
		case <-time.After(3 * time.Second):
			t.Fatalf("message %q was never delivered after the failed seek", want)
		}
	}
}

// TestSeekByTimeFailureKeepsMessagesQueuedForApplication is the SeekByTime
// counterpart of TestSeekFailureKeepsMessagesQueuedForApplication: a failed
// SeekByTime must not discard the messages already queued for the application
// (apache/pulsar-client-go#1712).
func TestSeekByTimeFailureKeepsMessagesQueuedForApplication(t *testing.T) {
	eventsCh := make(chan interface{}, 1)
	pc := &partitionConsumer{
		topic:                      "persistent://public/default/test-topic",
		eventsCh:                   eventsCh,
		dispatcherSeekingControlCh: make(chan bool, 2),
		log:                        plog.DefaultNopLogger(),
	}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0}, nil, nil, nil)

	c := &consumer{
		topic:     "persistent://public/default/test-topic",
		messageCh: make(chan ConsumerMessage, 4),
	}
	c.consumers.Store([]*partitionConsumer{pc})

	// The dispatcher has already delivered two messages into the shared
	// channel and the application has not called Receive yet.
	for _, payload := range []string{"m1", "m2"} {
		c.messageCh <- ConsumerMessage{Message: &message{payLoad: []byte(payload)}}
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.SeekByTime(time.Now())
	}()

	// The SEEK request fails without closing the connection (for example a
	// RequestOnCnx timeout), so no reconnection happens.
	select {
	case event := <-eventsCh:
		req, ok := event.(*seekByTimeRequest)
		require.True(t, ok, "expected a seek-by-time request, got %T", event)
		req.err = internal.ErrRequestTimeOut
		close(req.doneCh)
	case err := <-errCh:
		t.Fatalf("SeekByTime did not reach the partition consumer: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for the seek-by-time request")
	}

	// SeekByTime reports the failure to the application.
	require.Error(t, <-errCh)

	// The failed seek paused the dispatcher and then resumed it, as no reconnection follows.
	assert.True(t, <-pc.dispatcherSeekingControlCh, "expected the pause signal first")
	assert.False(t, <-pc.dispatcherSeekingControlCh, "expected the resume signal after the failed seek")

	// The dispatcher keeps delivering into the same channel.
	c.messageCh <- ConsumerMessage{Message: &message{payLoad: []byte("m4")}}

	// The messages that were queued before the failed seek must still be
	// delivered to the application, in order, before the new message.
	for _, want := range []string{"m1", "m2", "m4"} {
		select {
		case cm := <-c.messageCh:
			assert.Equal(t, want, string(cm.Payload()),
				"message lost or reordered after the failed seek")
		case <-time.After(3 * time.Second):
			t.Fatalf("message %q was never delivered after the failed seek", want)
		}
	}
}

// TestSeekSuccessDiscardsMessagesQueuedForApplication verifies that the messages queued before a
// successful Seek are still discarded: they belong to the old position.
func TestSeekSuccessDiscardsMessagesQueuedForApplication(t *testing.T) {
	eventsCh := make(chan interface{}, 1)
	pc := &partitionConsumer{
		topic:                      "persistent://public/default/test-topic",
		eventsCh:                   eventsCh,
		dispatcherSeekingControlCh: make(chan bool, 1),
		log:                        plog.DefaultNopLogger(),
	}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0}, nil, nil, nil)

	c := &consumer{
		topic:     "persistent://public/default/test-topic",
		messageCh: make(chan ConsumerMessage, 4),
	}
	c.consumers.Store([]*partitionConsumer{pc})
	for _, payload := range []string{"m1", "m2"} {
		c.messageCh <- ConsumerMessage{Message: &message{payLoad: []byte(payload)}}
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.Seek(EarliestMessageID())
	}()
	select {
	case event := <-eventsCh:
		req, ok := event.(*seekRequest)
		require.True(t, ok, "expected a seek request, got %T", event)
		close(req.doneCh)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for the seek request")
	}
	require.NoError(t, <-errCh)

	assert.Empty(t, c.messageCh, "the messages queued before a successful seek must be discarded")
}

// TestSeekByTimePartialFailureKeepsMessagesOfFailedPartition verifies that when SeekByTime fails on
// some partitions only, the messages queued by those partitions are kept, while the messages of the
// partitions that were sought are discarded.
func TestSeekByTimePartialFailureKeepsMessagesOfFailedPartition(t *testing.T) {
	const topic = "persistent://public/default/test-topic"
	var pcs []*partitionConsumer
	for i := 0; i < 2; i++ {
		pc := &partitionConsumer{
			topic:                      topic,
			partitionIdx:               int32(i),
			eventsCh:                   make(chan interface{}, 1),
			dispatcherSeekingControlCh: make(chan bool, 2),
			log:                        plog.DefaultNopLogger(),
		}
		pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0}, nil, nil, nil)
		pcs = append(pcs, pc)
	}

	c := &consumer{
		topic:     topic,
		messageCh: make(chan ConsumerMessage, 5),
	}
	c.consumers.Store(pcs)
	// Another consumer's partition 0 must survive even though ours succeeds.
	other := &nackRecordingConsumer{}
	c.messageCh <- ConsumerMessage{Consumer: other, Message: &message{
		payLoad: []byte("other"), msgID: newMessageID(1, 1, 0, 0, 0),
	}}
	for _, m := range []struct {
		payload   string
		partition int32
	}{{"p0-1", 0}, {"p1-1", 1}, {"p0-2", 0}, {"p1-2", 1}} {
		c.messageCh <- ConsumerMessage{Consumer: c, Message: &message{
			payLoad: []byte(m.payload),
			msgID:   newMessageID(1, 1, 0, m.partition, 0),
		}}
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.SeekByTime(time.Now())
	}()
	// partition 0 is sought, partition 1 fails
	for i, pc := range pcs {
		select {
		case event := <-pc.eventsCh:
			req, ok := event.(*seekByTimeRequest)
			require.True(t, ok, "expected a seek-by-time request, got %T", event)
			if i == 1 {
				req.err = internal.ErrRequestTimeOut
			}
			close(req.doneCh)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for the seek-by-time request of partition %d", i)
		}
	}
	require.Error(t, <-errCh)

	var got []string
	for len(c.messageCh) > 0 {
		got = append(got, string((<-c.messageCh).Payload()))
	}
	assert.Equal(t, []string{"other", "p1-1", "p1-2"}, got)
	assert.Empty(t, other.nacked)
}

// nackRecordingConsumer is a Consumer stub that only records the messages passed to Nack.
type nackRecordingConsumer struct {
	Consumer
	nacked []string
}

func (n *nackRecordingConsumer) Nack(msg Message) {
	n.nacked = append(n.nacked, string(msg.Payload()))
}

// TestRestoreMessageChNacksMessagesThatNoLongerFit verifies that when the shared channel was refilled
// by another consumer while the seek was in flight, the messages that do not fit back are negatively
// acknowledged instead of being dropped or blocking the caller.
func TestRestoreMessageChNacksMessagesThatNoLongerFit(t *testing.T) {
	c := &consumer{
		topic:     "persistent://public/default/test-topic",
		messageCh: make(chan ConsumerMessage, 2),
	}
	c.messageCh <- ConsumerMessage{Message: &message{payLoad: []byte("pre-existing")}}

	owner := &nackRecordingConsumer{}
	msgs := make([]ConsumerMessage, 0, 3)
	for _, payload := range []string{"a", "b", "c"} {
		msgs = append(msgs, ConsumerMessage{Consumer: owner, Message: &message{payLoad: []byte(payload)}})
	}

	c.restoreMessageCh(msgs)

	var got []string
	for len(c.messageCh) > 0 {
		got = append(got, string((<-c.messageCh).Payload()))
	}
	assert.Equal(t, []string{"pre-existing", "a"}, got)
	assert.Equal(t, []string{"b", "c"}, owner.nacked)
}

// TestRestoreMessageChAfterCloseDoesNotSend verifies that restoring the messages of a failed seek does not
// send to the application channel once the consumer is closed: after Close returns the application may close
// its own MessageChannel, and a send then would panic.
func TestRestoreMessageChAfterCloseDoesNotSend(t *testing.T) {
	c := &consumer{
		topic:     "persistent://public/default/test-topic",
		messageCh: make(chan ConsumerMessage, 2),
		closeCh:   make(chan struct{}),
	}
	owner := &nackRecordingConsumer{}
	msgs := []ConsumerMessage{
		{Consumer: owner, Message: &message{payLoad: []byte("a")}},
		{Consumer: owner, Message: &message{payLoad: []byte("b")}},
	}

	// Close has returned, and the application closed the channel it supplied.
	close(c.closeCh)
	close(c.messageCh)

	assert.NotPanics(t, func() { c.restoreMessageCh(msgs) })
	assert.Empty(t, owner.nacked)
}

func TestConsumerNonPersistentTopicReceiveAfterAck(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	assert.Nil(t, err)
	defer client.Close()

	topic := "non-persistent://public/default/test-np-receive-after-ack"

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: "np-receive-after-ack",
		Type:             Shared,
	})
	assert.Nil(t, err)
	defer consumer.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: topic,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// Non-persistent messages all carry the placeholder MessageID (0,0); after
	// the first ack, the remaining messages must not be treated as duplicates
	// of it.
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		_, err = producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("msg-%d", i)),
		})
		assert.Nil(t, err)

		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		msg, err := consumer.Receive(rctx)
		cancel()
		if !assert.Nil(t, err, "message %d not received", i) {
			return
		}
		assert.Equal(t, fmt.Sprintf("msg-%d", i), string(msg.Payload()))
		assert.Nil(t, consumer.Ack(msg))
	}
}

// A non-partitioned topic has a single partition consumer with index 0, but message ids from the
// Java client carry partition index -1 for such topics. Those ids must still be routed to that consumer.
func TestFindPartitionConsumerWithNegativeOnePartitionIndexOnSinglePartition(t *testing.T) {
	pc := &partitionConsumer{topic: "persistent://public/default/test-topic"}

	found, err := findPartitionConsumer([]*partitionConsumer{pc}, NewMessageID(1, 2, -1, -1))
	require.NoError(t, err)
	assert.Same(t, pc, found)

	_, err = findPartitionConsumer([]*partitionConsumer{pc, {topic: "persistent://public/default/test-topic"}},
		NewMessageID(1, 2, -1, -1))
	assert.Error(t, err, "a negative partition index is only valid for a single partition consumer")
}

func newSinglePartitionConsumerForAckTest(t *testing.T, ackWithResponse bool) (*consumer, *partitionConsumer) {
	t.Helper()
	return newSinglePartitionConsumerForAckTestWithTopic(t, "persistent://public/default/test-topic", ackWithResponse)
}

func newSinglePartitionConsumerForAckTestWithTopic(t *testing.T, topic string,
	ackWithResponse bool) (*consumer, *partitionConsumer) {
	t.Helper()
	pc := &partitionConsumer{
		topic:    topic,
		eventsCh: make(chan interface{}, 1),
		log:      plog.DefaultNopLogger(),
		metrics:  newTestMetrics(),
		options:  &partitionConsumerOpts{ackWithResponse: ackWithResponse},
	}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0}, nil, nil, nil)
	pc.nackTracker = newNegativeAcksTracker(pc, time.Hour, nil, pc.log, ptr(defaultNackPrecisionBit))
	t.Cleanup(pc.nackTracker.Close)

	c := &consumer{
		topic:     topic,
		messageCh: make(chan ConsumerMessage, 1),
		options:   ConsumerOptions{AckWithResponse: ackWithResponse},
		log:       plog.DefaultNopLogger(),
	}
	c.consumers.Store([]*partitionConsumer{pc})
	return c, pc
}

func TestAckIDWithNegativeOnePartitionIndexOnSinglePartition(t *testing.T) {
	c, pc := newSinglePartitionConsumerForAckTest(t, false)
	var acked []MessageID
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { acked = append(acked, id) }, nil, nil)

	require.NoError(t, c.AckID(NewMessageID(1, 2, -1, -1)))
	require.Len(t, acked, 1)
	assert.Equal(t, int64(1), acked[0].LedgerID())
	assert.Equal(t, int64(2), acked[0].EntryID())
}

func TestNackIDWithNegativeOnePartitionIndexOnSinglePartition(t *testing.T) {
	c, pc := newSinglePartitionConsumerForAckTest(t, false)

	c.NackID(NewMessageID(1, 2, -1, -1))
	pc.nackTracker.Lock()
	size := pc.nackTracker.negativeAcks.Size()
	pc.nackTracker.Unlock()
	assert.Equal(t, 1, size, "NackID must not silently drop a message id with partition index -1")
}

func TestAckIDListWithResponseAndNegativeOnePartitionIndexOnSinglePartition(t *testing.T) {
	c, pc := newSinglePartitionConsumerForAckTest(t, true)

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.AckIDList([]MessageID{NewMessageID(1, 2, -1, -1)})
	}()

	select {
	case event := <-pc.eventsCh:
		req, ok := event.(*ackListRequest)
		require.True(t, ok, "expected an ack list request, got %T", event)
		require.Len(t, req.msgIDs, 1, "the message id with partition index -1 must be acked")
		assert.Equal(t, uint64(1), req.msgIDs[0].GetLedgerId())
		assert.Equal(t, uint64(2), req.msgIDs[0].GetEntryId())
		req.errCh <- nil
	case <-time.After(3 * time.Second):
		t.Fatal("ack list request did not reach the partition consumer")
	}
	require.NoError(t, <-errCh)
}

// A message id with partition index -1 does not belong to a partitioned topic, so a consumer of a
// single partition of a partitioned topic must not accept it, even though it has partition index 0.
func TestNegativeOnePartitionIndexRejectedOnPartitionOfPartitionedTopic(t *testing.T) {
	const topic = "persistent://public/default/test-topic-partition-0"
	msgID := NewMessageID(1, 2, -1, -1)

	_, err := findPartitionConsumer([]*partitionConsumer{{topic: topic}}, msgID)
	assert.Error(t, err)

	c, pc := newSinglePartitionConsumerForAckTestWithTopic(t, topic, false)
	var acked []MessageID
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { acked = append(acked, id) }, nil, nil)
	assert.Error(t, c.AckID(msgID))
	assert.Empty(t, acked)

	c.NackID(msgID)
	pc.nackTracker.Lock()
	size := pc.nackTracker.negativeAcks.Size()
	pc.nackTracker.Unlock()
	assert.Equal(t, 0, size)
}

// A namespace or local name may contain the "-partition-" token without the topic being a partition.
// Only a terminal "-partition-<index>" suffix names a partition, so a consumer of such a non-partitioned
// topic must accept a message id with partition index -1.
func TestNegativeOnePartitionIndexAcceptedOnNonPartitionedTopicWithPartitionTokenInName(t *testing.T) {
	const topic = "persistent://public/team-partition-rollouts/orders-2026"
	msgID := NewMessageID(1, 2, -1, -1)

	pc := &partitionConsumer{topic: topic}
	found, err := findPartitionConsumer([]*partitionConsumer{pc}, msgID)
	require.NoError(t, err)
	assert.Same(t, pc, found)

	c, pc := newSinglePartitionConsumerForAckTestWithTopic(t, topic, false)
	var acked []MessageID
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { acked = append(acked, id) }, nil, nil)
	require.NoError(t, c.AckID(msgID))
	require.Len(t, acked, 1)

	c.NackID(msgID)
	pc.nackTracker.Lock()
	size := pc.nackTracker.negativeAcks.Size()
	pc.nackTracker.Unlock()
	assert.Equal(t, 1, size)
}

// The Java client parses the partition index as an int, so a "-partition-<index>" suffix beyond int32
// range does not name a partition. A consumer of such a non-partitioned topic must accept partition index -1.
func TestNegativeOnePartitionIndexAcceptedOnNonPartitionedTopicWithOutOfRangePartitionSuffix(t *testing.T) {
	const topic = "persistent://public/default/orders-partition-2147483648"
	msgID := NewMessageID(1, 2, -1, -1)

	c, pc := newSinglePartitionConsumerForAckTestWithTopic(t, topic, false)
	var acked []MessageID
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { acked = append(acked, id) }, nil, nil)
	require.NoError(t, c.AckID(msgID))
	require.Len(t, acked, 1)
}

func TestAckIDListWithResponseRejectsNegativeOnePartitionIndexOnPartitionOfPartitionedTopic(t *testing.T) {
	_, pc := newSinglePartitionConsumerForAckTestWithTopic(t,
		"persistent://public/default/test-topic-partition-0", true)

	errCh := make(chan error, 1)
	go func() {
		errCh <- pc.AckIDList([]MessageID{NewMessageID(1, 2, -1, -1)})
	}()

	select {
	case event := <-pc.eventsCh:
		req, ok := event.(*ackListRequest)
		require.True(t, ok, "expected an ack list request, got %T", event)
		assert.Empty(t, req.msgIDs, "a message id with partition index -1 must not be acked on a partition")
		req.errCh <- nil
	case <-time.After(3 * time.Second):
		t.Fatal("ack list request did not reach the partition consumer")
	}
	require.NoError(t, <-errCh)
}

// The earliest and latest message ids are seek markers, not messages. They must be rejected by the
// ack paths even when they are not the sentinel instances, e.g. after serialization.
func TestSeekMarkersRejectedAfterSerializationOnSinglePartition(t *testing.T) {
	for _, marker := range []MessageID{EarliestMessageID(), LatestMessageID()} {
		msgID, err := DeserializeMessageID(marker.Serialize())
		require.NoError(t, err)
		require.Equal(t, int32(-1), msgID.PartitionIdx())

		pc := &partitionConsumer{topic: "persistent://public/default/test-topic"}
		_, err = findPartitionConsumer([]*partitionConsumer{pc}, msgID)
		assert.Error(t, err, "seek marker %v must be rejected", marker)

		c, _ := newSinglePartitionConsumerForAckTest(t, false)
		assert.Error(t, c.AckID(msgID), "seek marker %v must not be acked", marker)

		_, pc = newSinglePartitionConsumerForAckTest(t, true)
		errCh := make(chan error, 1)
		go func() {
			errCh <- pc.AckIDList([]MessageID{msgID})
		}()
		select {
		case event := <-pc.eventsCh:
			req, ok := event.(*ackListRequest)
			require.True(t, ok, "expected an ack list request, got %T", event)
			assert.Empty(t, req.msgIDs, "seek marker %v must not be acked", marker)
			req.errCh <- nil
		case <-time.After(3 * time.Second):
			t.Fatal("ack list request did not reach the partition consumer")
		}
		require.NoError(t, <-errCh)
	}
}

// Message ids serialized by the Java client for a non-partitioned topic may omit the partition field,
// which decodes as partition index -1. They must still be acknowledged.
func TestAckIDWithOmittedProtobufPartitionOnNonPartitionedTopic(t *testing.T) {
	data, err := proto.Marshal(&pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(2)})
	require.NoError(t, err)
	msgID, err := DeserializeMessageID(data)
	require.NoError(t, err)
	require.Equal(t, int32(-1), msgID.PartitionIdx())

	c, pc := newSinglePartitionConsumerForAckTest(t, false)
	var acked []MessageID
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { acked = append(acked, id) }, nil, nil)
	require.NoError(t, c.AckID(msgID))
	require.Len(t, acked, 1)
}
