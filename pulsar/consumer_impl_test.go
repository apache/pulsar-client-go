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
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReconsumeLaterCountsMessageSentToDlq verifies that when
// ReconsumeLaterWithCustomProperties hands a message to the DLQ router because
// the number of reconsumes exceeds DLQPolicy.MaxDeliveries, the
// pulsar_client_consumer_dlq_messages counter is incremented, just like it is
// on the partition consumer's dispatcher path.
// See https://github.com/apache/pulsar-client-go/issues/1679.
func TestReconsumeLaterCountsMessageSentToDlq(t *testing.T) {
	registry := prometheus.NewRegistry()
	topic := "persistent://public/default/dlq-counter-topic"
	metrics := internal.NewMetricsProvider(4, map[string]string{}, registry).
		GetLeveledMetrics(topic)
	require.NotNil(t, metrics)

	dlq := &dlqRouter{
		policy: &DLQPolicy{MaxDeliveries: 2, DeadLetterTopic: topic + "-DLQ"},
		// Unbuffered, like the channel newDlqRouter creates.
		messageCh: make(chan ConsumerMessage),
	}

	c := &consumer{
		topic:   topic,
		dlq:     dlq,
		metrics: metrics,
		log:     log.DefaultNopLogger(),
	}
	// Register one partition consumer so that messageID can resolve the
	// partition of the message being reconsumed.
	c.consumers.Store([]*partitionConsumer{
		{partitionIdx: 0, topic: topic},
	})

	msg := &message{
		payLoad: []byte("hello"),
		topic:   topic,
		msgID:   &messageID{ledgerID: 1, entryID: 2, partitionIdx: 0},
		properties: map[string]string{
			// The message was already reconsumed 3 times; the next call
			// exceeds MaxDeliveries (2) and must be routed to the DLQ.
			SysPropertyReconsumeTimes: "3",
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.ReconsumeLaterWithCustomProperties(msg, map[string]string{}, 0)
	}()

	// Until the DLQ router takes the message, it must not be counted.
	select {
	case <-done:
		t.Fatal("ReconsumeLaterWithCustomProperties returned before the DLQ router took the message")
	case <-time.After(100 * time.Millisecond):
	}
	assert.Equal(t, float64(0), dlqMessagesTotal(t, registry))

	// The message must have been handed to the DLQ router.
	select {
	case cm := <-dlq.Chan():
		require.NotNil(t, cm.Message)
		assert.Equal(t, "4", cm.Message.Properties()[SysPropertyReconsumeTimes])
	case <-time.After(5 * time.Second):
		t.Fatal("ReconsumeLaterWithCustomProperties did not send the message to the DLQ router")
	}

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ReconsumeLaterWithCustomProperties did not return after the DLQ router took the message")
	}

	// The DLQ counter must reflect the message that was sent to the DLQ.
	assert.Equal(t, float64(1), dlqMessagesTotal(t, registry))
}

// dlqMessagesTotal returns the total value of the
// pulsar_client_consumer_dlq_messages counter collected from the registry.
func dlqMessagesTotal(t *testing.T, registry *prometheus.Registry) float64 {
	metrics, err := registry.Gather()
	require.NoError(t, err)
	var total float64
	for _, metric := range metrics {
		if metric.GetName() == "pulsar_client_consumer_dlq_messages" {
			for _, m := range metric.GetMetric() {
				total += m.GetCounter().GetValue()
			}
		}
	}
	return total
}
