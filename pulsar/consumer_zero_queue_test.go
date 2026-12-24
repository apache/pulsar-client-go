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
	"log"
	"log/slog"
	"net/netip"
	"net/url"
	"os"
	"testing"
	"time"

	plog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsaradmin"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/admin/config"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/utils"
	"github.com/stretchr/testify/assert"
)

func TestRetryEnableZeroQueueConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()

	// create consumer
	_, err = client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		RetryEnable:             true,
		EnableZeroQueueConsumer: true,
	})
	assert.ErrorContains(t, err, "ZeroQueueConsumer is not supported with RetryEnable")
}

func TestNormalZeroQueueConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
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
		msg, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
			Key:     "pulsar",
			Properties: map[string]string{
				"key-1": "pulsar-1",
			},
		})
		assert.Nil(t, err)
		log.Printf("send message: %s", msg.String())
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
		err = consumer.Ack(msg)
		assert.Nil(t, err)
		log.Printf("receive message: %s", msg.ID().String())
	}
	err = consumer.Unsubscribe()
	assert.Nil(t, err)
}
func TestReconnectConsumer(t *testing.T) {

	req := testcontainers.ContainerRequest{
		Name:         "pulsar-test",
		Image:        getPulsarTestImage(),
		ExposedPorts: []string{"6650/tcp", "8080/tcp"},
		WaitingFor:   wait.ForExposedPort(),
		HostConfigModifier: func(config *container.HostConfig) {
			ip := netip.IPv4Unspecified()
			p6650, err := network.ParsePort("6650/tcp")
			require.NoError(t, err)
			p8080, err := network.ParsePort("8080/tcp")
			require.NoError(t, err)
			config.PortBindings = network.PortMap{
				p6650: {{HostIP: ip, HostPort: "6659"}},
				p8080: {{HostIP: ip, HostPort: "8089"}},
			}
		},
		Cmd: []string{"bin/pulsar", "standalone", "-nfw", "--advertised-address", "localhost"},
	}
	c, err := testcontainers.GenericContainer(context.Background(), testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
		Reuse:            true,
	})
	require.NoError(t, err, "Failed to start the pulsar container")
	endpoint, err := c.PortEndpoint(context.Background(), "6650", "pulsar")
	require.NoError(t, err, "Failed to get the pulsar endpoint")

	client, err := NewClient(ClientOptions{
		URL: endpoint,
	})
	assert.Nil(t, err)
	adminEndpoint, err := c.PortEndpoint(context.Background(), "8080", "http")
	assert.Nil(t, err)
	admin, err := pulsaradmin.NewClient(&config.Config{
		WebServiceURL: adminEndpoint,
	})
	assert.Nil(t, err)

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()
	var consumer Consumer
	require.Eventually(t, func() bool {
		consumer, err = client.Subscribe(ConsumerOptions{
			Topic:                   topic,
			SubscriptionName:        "my-sub",
			EnableZeroQueueConsumer: true,
		})
		return err == nil
	}, 30*time.Second, 1*time.Second)

	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)

	// send 10 messages
	for i := 0; i < 10; i++ {
		msg, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
			Key:     "pulsar",
			Properties: map[string]string{
				"key-1": "pulsar-1",
			},
		})
		assert.Nil(t, err)
		log.Printf("send message: %s", msg.String())
	}

	ch := make(chan struct{})

	go func() {
		time.Sleep(3 * time.Second)
		log.Println("unloading topic")
		topicName, err := utils.GetTopicName(topic)
		assert.Nil(t, err)
		// unload topic to trigger consumer reconnect
		err = admin.Topics().Unload(*topicName)
		assert.Nil(t, err)
		log.Println("unloaded topic")
		ch <- struct{}{}
	}()

	// receive 10 messages
	for i := 0; i < 10; i++ {
		if i == 3 {
			<-ch
		}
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
		err = consumer.Ack(msg)
		assert.Nil(t, err)
		log.Printf("receive message: %s", msg.ID().String())
	}
	err = consumer.Unsubscribe()
	assert.Nil(t, err)
	consumer.Close()
	producer.Close()
	defer c.Terminate(ctx)
}

func TestReconnectedBrokerSendPermits(t *testing.T) {
	req := testcontainers.ContainerRequest{
		Name:         "pulsar-test",
		Image:        getPulsarTestImage(),
		ExposedPorts: []string{"6650/tcp", "8080/tcp"},
		WaitingFor:   wait.ForExposedPort(),
		HostConfigModifier: func(config *container.HostConfig) {
			ip := netip.IPv4Unspecified()
			p6650, err := network.ParsePort("6650/tcp")
			require.NoError(t, err)
			p8080, err := network.ParsePort("8080/tcp")
			require.NoError(t, err)
			config.PortBindings = network.PortMap{
				p6650: {{HostIP: ip, HostPort: "6659"}},
				p8080: {{HostIP: ip, HostPort: "8089"}},
			}
		},
		Cmd: []string{"bin/pulsar", "standalone", "-nfw", "--advertised-address", "localhost"},
	}
	c, err := testcontainers.GenericContainer(context.Background(), testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
		Reuse:            true,
	})
	require.NoError(t, err, "Failed to start the pulsar container")
	endpoint, err := c.PortEndpoint(context.Background(), "6650", "pulsar")
	require.NoError(t, err, "Failed to get the pulsar endpoint")

	sLogger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	client, err := NewClient(ClientOptions{
		URL:    endpoint,
		Logger: plog.NewLoggerWithSlog(sLogger),
	})
	assert.Nil(t, err)
	adminEndpoint, err := c.PortEndpoint(context.Background(), "8080", "http")
	assert.Nil(t, err)
	admin, err := pulsaradmin.NewClient(&config.Config{
		WebServiceURL: adminEndpoint,
	})
	assert.Nil(t, err)

	topic := newTopicName()
	var consumer Consumer
	require.Eventually(t, func() bool {
		consumer, err = client.Subscribe(ConsumerOptions{
			Topic:                   topic,
			SubscriptionName:        "my-sub",
			EnableZeroQueueConsumer: true,
			Type:                    Shared, // using Shared subscription type to support unack subscription stats
		})
		return err == nil
	}, 30*time.Second, 1*time.Second)
	ctx := context.Background()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)

	// send 10 messages
	for i := 0; i < 10; i++ {
		msg, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
			Key:     "pulsar",
			Properties: map[string]string{
				"key-1": "pulsar-1",
			},
		})
		assert.Nil(t, err)
		log.Printf("send message: %s", msg.String())
	}

	log.Println("unloading topic")
	topicName, err := utils.GetTopicName(topic)
	assert.Nil(t, err)
	err = admin.Topics().Unload(*topicName)
	assert.Nil(t, err)
	log.Println("unloaded topic")
	zc, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
	// wait for reconnect
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		reconnectCount := zc.pc.reconnectCount.Load()
		require.Equal(c, reconnectCount, int32(1))
	}, 30*time.Second, 1*time.Second)

	// receive 10 messages
	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(context.Background())
		if err != nil {
			assert.Nil(t, err)
		}

		expectMsg := fmt.Sprintf("hello-%d", i)
		expectProperties := map[string]string{
			"key-1": "pulsar-1",
		}
		assert.Equal(t, []byte(expectMsg), msg.Payload())
		assert.Equal(t, "pulsar", msg.Key())
		assert.Equal(t, expectProperties, msg.Properties())
		// ack message
		err = consumer.Ack(msg)
		assert.Nil(t, err)
		log.Printf("receive message: %s", msg.ID().String())
	}
	//	send one more message and we do not manually receive it
	_, err = producer.Send(ctx, &ProducerMessage{
		Payload: []byte(fmt.Sprintf("hello-%d", 10)),
		Key:     "pulsar",
		Properties: map[string]string{
			"key-1": "pulsar-1",
		},
	})
	assert.Nil(t, err)
	//	wait for broker send messages to consumer and topic stats update finish
	option := utils.GetStatsOptions{
		GetPreciseBacklog: true,
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		topicStats, err := admin.Topics().GetStatsWithOptionWithContext(ctx, *topicName, option)
		require.Nil(c, err)
		for _, subscriptionStats := range topicStats.Subscriptions {
			require.Equal(c, subscriptionStats.MsgBacklog, int64(1))
			require.Equal(c, subscriptionStats.Consumers[0].UnAckedMessages, 0)
		}
	}, 30*time.Second, 1*time.Second)

	// ack
	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = consumer.Ack(msg)
	assert.Nil(t, err)

	// check topic stats
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		topicStats, err := admin.Topics().GetStatsWithOptionWithContext(ctx, *topicName, option)
		require.Nil(c, err)
		for _, subscriptionStats := range topicStats.Subscriptions {
			require.Equal(c, subscriptionStats.MsgBacklog, int64(0))
			require.Equal(c, subscriptionStats.Consumers[0].UnAckedMessages, 0)
		}
	}, 30*time.Second, 1*time.Second)

}

func TestUnloadTopicBeforeConsume(t *testing.T) {

	sLogger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	client, err := NewClient(ClientOptions{
		URL:    lookupURL,
		Logger: plog.NewLoggerWithSlog(sLogger),
	})
	assert.Nil(t, err)
	admin, err := pulsaradmin.NewClient(&config.Config{})
	assert.Nil(t, err)

	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		EnableZeroQueueConsumer: true,
	})

	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: false,
	})
	assert.Nil(t, err)

	// send 10 messages
	for i := 0; i < 10; i++ {
		msg, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
			Key:     "pulsar",
			Properties: map[string]string{
				"key-1": "pulsar-1",
			},
		})
		assert.Nil(t, err)
		log.Printf("send message: %s", msg.String())
	}

	log.Println("unloading topic")
	topicName, err := utils.GetTopicName(topic)
	assert.Nil(t, err)
	// unload topic to trigger consumer reconnect and send permits
	err = admin.Topics().Unload(*topicName)
	assert.Nil(t, err)
	log.Println("unloaded topic")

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
		err = consumer.Ack(msg)
		assert.Nil(t, err)
		log.Printf("receive message: %s", msg.ID().String())
	}
	// Make sure there are no more messages
	timeout, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = consumer.Receive(timeout)
	assert.Equal(t, context.DeadlineExceeded, err)

	err = consumer.Unsubscribe()
	assert.Nil(t, err)
	consumer.Close()
	producer.Close()
}

func TestMultipleConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()

	// create consumer1
	consumer1, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		Type:                    Shared,
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, err)
	_, ok := consumer1.(*zeroQueueConsumer)
	assert.True(t, ok)
	defer consumer1.Close()

	// create consumer2
	consumer2, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		Type:                    Shared,
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, err)
	_, ok = consumer2.(*zeroQueueConsumer)
	assert.True(t, ok)
	defer consumer2.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topic,
		DisableBatching: true,
	})
	assert.Nil(t, err)
	defer producer.Close()

	sendNum := 10
	// send 10 messages
	for i := 0; i < sendNum; i++ {
		msg, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
			Key:     "pulsar",
			Properties: map[string]string{
				"key-1": "pulsar-1",
			},
		})
		assert.Nil(t, err)
		log.Printf("send message: %s", msg.String())
	}

	// receive messages
	for i := 0; i < sendNum/2; i++ {
		msg, err := consumer1.Receive(context.Background())
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("consumer1 receive message: %s %s", msg.ID().String(), msg.Payload())
		// ack message
		consumer1.Ack(msg)
	}

	// receive messages
	for i := 0; i < sendNum/2; i++ {
		msg, err := consumer2.Receive(context.Background())
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("consumer2 receive message: %s %s", msg.ID().String(), msg.Payload())
		// ack message
		consumer2.Ack(msg)
	}

}

func TestPartitionZeroQueueConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	err = createPartitionedTopic(topic, 2)
	assert.Nil(t, err)

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, consumer)
	assert.Error(t, err, "ZeroQueueConsumer is not supported for partitioned topics")
}
func TestSpecifiedPartitionZeroQueueConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()
	err = createPartitionedTopic(topic, 2)
	assert.Nil(t, err)
	topics, err := client.TopicPartitions(topic)
	assert.Nil(t, err)

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topics[1],
		SubscriptionName:        "my-sub",
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
	defer consumer.Close()

	// create producer
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:           topics[1],
		DisableBatching: false,
	})
	assert.Nil(t, err)
	defer producer.Close()

	// send 10 messages
	for i := 0; i < 10; i++ {
		msg, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
			Key:     "pulsar",
			Properties: map[string]string{
				"key-1": "pulsar-1",
			},
		})
		assert.Nil(t, err)
		log.Printf("send message: %s", msg.String())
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
		err = consumer.Ack(msg)
		assert.Nil(t, err)
		log.Printf("receive message: %s", msg.ID().String())
	}
	err = consumer.Unsubscribe()
	assert.Nil(t, err)
}

func TestZeroQueueConsumerUsesOnlyPartitionForSinglePartitionTopic(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	require.NoError(t, err)
	defer client.Close()

	topic := "persistent://public/default/" + newTopicName()
	err = createPartitionedTopic(topic, 1)
	require.NoError(t, err)
	topics, err := client.TopicPartitions(topic)
	require.NoError(t, err)
	require.Len(t, topics, 1)

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		EnableZeroQueueConsumer: true,
	})
	require.NoError(t, err)
	defer consumer.Close()

	zeroConsumer, ok := consumer.(*zeroQueueConsumer)
	require.True(t, ok)
	assert.Equal(t, topics[0], zeroConsumer.pc.topic)
}

func TestZeroQueueConsumerGetLastMessageIDs(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	partition := 1
	topic := newTopicName()
	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		Type:                    Shared,
		EnableZeroQueueConsumer: true,
	})
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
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
	err = consumer.UnsubscribeForce()
	assert.Nil(t, err)

}

func TestZeroQueueConsumer_Chan(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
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
		msg, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
		log.Printf("send message: %s", msg.String())
	}
	assertPanic(t, "zeroQueueConsumer cannot support Chan method", func() {
		consumer.Chan()
	})
}

func assertPanic(t *testing.T, panicValue interface{}, f func()) {
	defer func() {
		if r := recover(); r != panicValue {
			t.Errorf("Expected panic %v, but got %v", panicValue, r)
		}
	}()
	f()
}

func TestZeroQueueConsumer_AckCumulativeConsumer(t *testing.T) {
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})

	assert.Nil(t, err)
	defer client.Close()

	topic := newTopicName()
	ctx := context.Background()

	// create consumer
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                   topic,
		SubscriptionName:        "my-sub",
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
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
		msg, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)
		log.Printf("send message: %s", msg.String())
	}

	var lastID MessageID
	// receive 10 messages
	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(context.Background())
		lastID = msg.ID()
		if err != nil {
			log.Fatal(err)
		}
		expectMsg := fmt.Sprintf("hello-%d", i)
		assert.Equal(t, []byte(expectMsg), msg.Payload())
	}
	err = consumer.AckIDCumulative(lastID)
	assert.Nil(t, err)

}

func TestZeroQueueConsumer_Nack(t *testing.T) {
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
		Topic:                   topicName,
		SubscriptionName:        "sub-1",
		Type:                    Shared,
		NackRedeliveryDelay:     1 * time.Second,
		EnableZeroQueueConsumer: true,
	})
	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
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
			err = consumer.Ack(msg)
			assert.Nil(t, err)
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

		err = consumer.Ack(msg)
		assert.Nil(t, err)
	}
}

func TestZeroQueueConsumer_Seek(t *testing.T) {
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
		EnableZeroQueueConsumer: true,
		SubscriptionName:        "sub-1",
		StartMessageIDInclusive: true,
	})
	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
	defer consumer.Close()

	const N = 10
	var seekID MessageID
	for i := 0; i < N; i++ {
		id, err := producer.Send(ctx, &ProducerMessage{
			Payload: []byte(fmt.Sprintf("hello-%d", i)),
		})
		assert.Nil(t, err)

		if i == N-5 {
			seekID = id
		}
	}

	// Don't consume all messages so some stay in queues
	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("hello-%d", i), string(msg.Payload()))
		err = consumer.Ack(msg)
		assert.Nil(t, err)
	}

	err = consumer.Seek(seekID)
	assert.Nil(t, err)

	time.Sleep(time.Second * 3)
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	log.Printf("msg: %s", string(msg.Payload()))
	assert.Equal(t, fmt.Sprintf("hello-%d", N-5), string(msg.Payload()))
}

func TestZeroQueueConsumer_SeekByTime(t *testing.T) {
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
		EnableZeroQueueConsumer: true,
		SubscriptionName:        "my-sub",
	})
	assert.Nil(t, err)
	_, ok := consumer.(*zeroQueueConsumer)
	assert.True(t, ok)
	defer consumer.Close()

	const N = 10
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
	for i := 0; i < N-2; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("hello-%d", i), string(msg.Payload()))
		err = consumer.Ack(msg)
		assert.Nil(t, err)
	}

	currentTimestamp := time.Now()
	err = consumer.SeekByTime(currentTimestamp.Add(-retentionTimeInSecond))
	assert.Nil(t, err)

	time.Sleep(time.Second * 3)

	for i := 0; i < N; i++ {
		msg, err := consumer.Receive(ctx)
		assert.Nil(t, err)
		assert.Equal(t, fmt.Sprintf("hello-%d", i), string(msg.Payload()))
		err = consumer.Ack(msg)
		assert.Nil(t, err)
	}
}

// newZeroQueueConsumerForTest builds a zeroQueueConsumer wired to the
// in-process spy fixtures from consumer_partition_test.go. The spy
// connection never delivers messages, so Receive parks in its wait.
func newZeroQueueConsumerForTest(t *testing.T) *zeroQueueConsumer {
	t.Helper()
	brokerURL, err := url.Parse("pulsar://localhost:6650")
	require.NoError(t, err)
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{
		cnx: cnx,
		lookupResult: &internal.LookupResult{
			LogicalAddr:  brokerURL,
			PhysicalAddr: brokerURL,
		},
	}
	c := &client{
		cnxPool:   &grabConnMockPool{cnx: cnx},
		rpcClient: rpc,
		handlers:  internal.NewClientHandlers(),
		log:       plog.DefaultNopLogger(),
		metrics:   internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()),
	}
	topic := "persistent://public/default/zero-queue-block-test"
	zc, err := newZeroConsumer(c, ConsumerOptions{
		Name:                    "c",
		SubscriptionName:        "s",
		Topic:                   topic,
		EnableZeroQueueConsumer: true,
		// newConsumer forces the receiver queue size to 0 for a zero queue consumer
		ReceiverQueueSize: 0,
	}, topic, make(chan ConsumerMessage, 10), &dlqRouter{}, &retryRouter{}, false)
	require.NoError(t, err)
	return zc
}

// A Receive that waits across a reconnect still needs one permit on the new
// subscription, even when the consumer is paused while it reconnects.
//
// See https://github.com/apache/pulsar-client-go/issues/1743.
func TestZeroQueueConsumerKeepsPermitAcrossPausedReconnect(t *testing.T) {
	for _, paused := range []bool{false, true} {
		t.Run(fmt.Sprintf("paused=%t", paused), func(t *testing.T) {
			zc := newZeroQueueConsumerForTest(t)
			defer zc.Close()
			rpc := zc.client.rpcClient.(*grabConnSpyRPCClient)

			granted := func() (sum uint32) {
				for _, p := range rpc.flowPermits() {
					sum += p
				}
				return sum
			}
			initialized := func() bool {
				zc.pc.permitMu.Lock()
				defer zc.pc.permitMu.Unlock()
				return zc.pc.permitsInitialized
			}
			require.Eventually(t, initialized, 5*time.Second, time.Millisecond)

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = zc.Receive(ctx)
			}()
			defer func() {
				cancel()
				<-done
			}()
			require.Eventually(t, func() bool { return granted() == 1 }, 5*time.Second, time.Millisecond)

			if paused {
				zc.pc.pause()
			}
			zc.pc.reconnectToBroker(nil)
			require.Eventually(t, initialized, 5*time.Second, time.Millisecond)
			zc.pc.resume()

			// one permit for the old subscription and one for the new one
			require.Eventually(t, func() bool { return granted() == 2 }, 2*time.Second, time.Millisecond)
			time.Sleep(100 * time.Millisecond)
			assert.Equal(t, uint32(2), granted())
		})
	}
}

// The connection event is handled asynchronously, so a Receive can start before
// the permit window of the subscription is initialized. It must get one permit.
func TestZeroQueueConsumerGrantsOnePermitForReceiveBeforeWindowInit(t *testing.T) {
	zc := newZeroQueueConsumerForTest(t)
	defer zc.Close()
	rpc := zc.client.rpcClient.(*grabConnSpyRPCClient)

	granted := func() (sum uint32) {
		for _, p := range rpc.flowPermits() {
			sum += p
		}
		return sum
	}
	require.Eventually(t, func() bool {
		zc.pc.permitMu.Lock()
		defer zc.pc.permitMu.Unlock()
		return zc.pc.permitsInitialized
	}, 5*time.Second, time.Millisecond)
	zc.pc.invalidateAvailablePermits()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = zc.Receive(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	require.Eventually(t, zc.waitingOnReceive.Load, 5*time.Second, time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	zc.pc.initializeAvailablePermits(zc.pc.connectGen.Load())

	require.Eventually(t, func() bool { return granted() >= 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, uint32(1), granted())
}

// A close notice for a connection the consumer has already left must not close
// the permit window of the current one: no reconnect follows such a notice, so
// nothing would open the window again.
func TestZeroQueueConsumerIgnoresLateCloseOfOldConnection(t *testing.T) {
	zc := newZeroQueueConsumerForTest(t)
	defer zc.Close()
	rpc := zc.client.rpcClient.(*grabConnSpyRPCClient)

	granted := func() (sum uint32) {
		for _, p := range rpc.flowPermits() {
			sum += p
		}
		return sum
	}
	require.Eventually(t, func() bool {
		zc.pc.permitMu.Lock()
		defer zc.pc.permitMu.Unlock()
		return zc.pc.permitsInitialized
	}, 5*time.Second, time.Millisecond)

	zc.pc.ConnectionClosed(newSpyConnection(), nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = zc.Receive(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	require.Eventually(t, func() bool { return granted() == 1 }, 2*time.Second, time.Millisecond)
}

// TestZeroQueueConsumerMethodsDoNotBlockBehindPendingReceive verifies that
// Unsubscribe, Seek and SeekByTime do not wait for a Receive that is parked
// in its wait on closeCh/messageCh/ctx.Done(). They used to take the mutex
// that Receive held for that whole wait, so they blocked for as long as the
// pending Receive did - forever when its context had no deadline.
//
// See https://github.com/apache/pulsar-client-go/issues/1675.
func TestZeroQueueConsumerMethodsDoNotBlockBehindPendingReceive(t *testing.T) {
	tests := []struct {
		name string
		call func(zc *zeroQueueConsumer, msgID MessageID) error
	}{
		{
			name: "Unsubscribe",
			call: func(zc *zeroQueueConsumer, _ MessageID) error {
				return zc.Unsubscribe()
			},
		},
		{
			name: "Seek",
			call: func(zc *zeroQueueConsumer, msgID MessageID) error {
				return zc.Seek(msgID)
			},
		},
		{
			name: "SeekByTime",
			call: func(zc *zeroQueueConsumer, _ MessageID) error {
				return zc.SeekByTime(time.Now())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			zc := newZeroQueueConsumerForTest(t)

			// One goroutine waits in Receive with a context without deadline,
			// like a receive loop whose shutdown path calls the consumer from
			// another goroutine. No message ever arrives on the spy.
			ctx, cancel := context.WithCancel(context.Background())
			receiveDone := make(chan struct{})
			go func() {
				defer close(receiveDone)
				_, _ = zc.Receive(ctx)
			}()

			// Wait until Receive parks in its wait.
			require.Eventually(t, func() bool {
				return zc.waitingOnReceive.Load()
			}, 5*time.Second, 10*time.Millisecond,
				"Receive did not start waiting")

			// Cleanup runs on success and failure: cancel the Receive context,
			// wait for Receive to return, then close the consumer.
			defer func() {
				cancel()
				select {
				case <-receiveDone:
				case <-time.After(5 * time.Second):
					t.Error("Receive did not return after its context was canceled")
				}
				zc.Close()
			}()

			errCh := make(chan error, 1)
			go func() {
				errCh <- tt.call(zc, newMessageID(1, 1, -1, -1, 0))
			}()

			select {
			case err := <-errCh:
				require.NoError(t, err, "%s must not wait for the pending Receive", tt.name)
			case <-time.After(5 * time.Second):
				t.Fatalf("%s is still blocked while a goroutine is parked in Receive; "+
					"it must not wait for the pending Receive to end", tt.name)
			}
		})
	}
}

// TestZeroQueueConsumerUnsubscribeReleasesPendingReceive verifies that a Receive that
// is already waiting returns when Unsubscribe succeeds. Unsubscribe closes the
// partition consumer but not the wrapper's closeCh, so Receive has to watch the
// partition consumer too; otherwise it waits forever on a consumer that can no
// longer deliver messages.
func TestZeroQueueConsumerUnsubscribeReleasesPendingReceive(t *testing.T) {
	zc := newZeroQueueConsumerForTest(t)
	defer zc.Close()

	// No deadline on the context: only the unsubscribe can end the Receive.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	receiveErr := make(chan error, 1)
	go func() {
		_, err := zc.Receive(ctx)
		receiveErr <- err
	}()

	require.Eventually(t, func() bool {
		return zc.waitingOnReceive.Load()
	}, 5*time.Second, 10*time.Millisecond, "Receive did not start waiting")

	require.NoError(t, zc.Unsubscribe())

	select {
	case err := <-receiveErr:
		require.Error(t, err)
		var perr *Error
		require.ErrorAs(t, err, &perr)
		assert.Equal(t, ConsumerClosed, perr.Result())
	case <-time.After(5 * time.Second):
		t.Fatal("Receive is still waiting after a successful Unsubscribe")
	}
	assert.False(t, zc.waitingOnReceive.Load())
}

// TestZeroQueueConsumerSeekClearsMessageChBeforeReturning verifies that a seek of
// a zero-queue consumer discards the messages from before the seek on the events
// loop, before the seek returns. A pending Receive gets its permit again on the
// reconnect that follows the seek, which runs on the events loop after it. A clear
// that ran after the seek returned could discard the first message at the new
// position and leave that Receive waiting.
func TestZeroQueueConsumerSeekClearsMessageChBeforeReturning(t *testing.T) {
	tests := []struct {
		name string
		seek func(pc *partitionConsumer) error
	}{
		{
			name: "Seek",
			seek: func(pc *partitionConsumer) error {
				return pc.Seek(newMessageID(1, 1, -1, -1, 0))
			},
		},
		{
			name: "SeekByTime",
			seek: func(pc *partitionConsumer) error {
				return pc.SeekByTime(time.Now())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			zc := newZeroQueueConsumerForTest(t)
			defer zc.Close()

			// a message from before the seek waits in messageCh
			zc.messageCh <- ConsumerMessage{Consumer: zc, Message: &message{}}

			require.NoError(t, tt.seek(zc.pc))
			require.Zero(t, len(zc.messageCh),
				"%s must discard the messages from before the seek before it returns", tt.name)
		})
	}
}

// TestZeroQueueConsumerCloseNotBlockedByWaitingReceive verifies that Close()
// returns while another goroutine is blocked in Receive with a context that
// has no deadline. Receive holds the consumer mutex across its select on
// closeCh, and closeWithCause closes closeCh only after taking that same
// mutex, so Close() waits for Receive and Receive waits for closeCh, which
// only Close() closes.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1675
func TestZeroQueueConsumerCloseNotBlockedByWaitingReceive(t *testing.T) {
	brokerURL, err := url.Parse("pulsar://localhost:6650")
	require.NoError(t, err)
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{
		cnx: cnx,
		lookupResult: &internal.LookupResult{
			LogicalAddr:  brokerURL,
			PhysicalAddr: brokerURL,
		},
	}
	c := &client{
		cnxPool:   &grabConnMockPool{cnx: cnx},
		rpcClient: rpc,
		handlers:  internal.NewClientHandlers(),
		metrics:   internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()),
		log:       plog.DefaultNopLogger(),
	}
	topic := "persistent://public/default/test"
	zc, err := newZeroConsumer(c, ConsumerOptions{
		Name:             "c",
		SubscriptionName: "s",
		Topic:            topic,
	}, topic, make(chan ConsumerMessage, 10), &dlqRouter{}, &retryRouter{}, false)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	receiveDone := make(chan error, 1)
	go func() {
		_, err := zc.Receive(ctx)
		receiveDone <- err
	}()

	// Wait until Receive is parked in its select. Receive stores this flag
	// while holding the consumer mutex and releases the mutex only when it
	// returns, so Close() cannot proceed until Receive does.
	require.Eventually(t, func() bool { return zc.waitingOnReceive.Load() },
		5*time.Second, 10*time.Millisecond,
		"Receive did not start waiting for a message")

	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		zc.Close()
	}()

	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Close() did not return while another goroutine waits in Receive")
	}

	// The close must also release the waiting Receive.
	select {
	case <-receiveDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Receive did not return after Close() completed")
	}
}
