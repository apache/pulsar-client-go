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

	"github.com/apache/pulsar-client-go/pulsar/backoff"
	plog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/require"
)

// TestDlqRouterStopsRetryingProducerCreationAfterClose verifies that closing the DLQ
// router interrupts the retry of the DLQ producer creation, so that the router does
// not keep creating producers after it has been closed.
func TestDlqRouterStopsRetryingProducerCreationAfterClose(t *testing.T) {
	client := &failingProducerClient{attempts: make(chan int64, 32)}
	policy := &DLQPolicy{
		MaxDeliveries:   3,
		DeadLetterTopic: "persistent://public/default/dlq-topic",
	}
	backOff := func() backoff.Policy { return &fixedBackoff{d: 500 * time.Millisecond} }

	dlq, err := newDlqRouter(client, policy, "topic", "sub", "consumer", backOff, plog.DefaultNopLogger())
	require.NoError(t, err)

	// Hand a message to the router so that run() enters getProducer.
	dlq.messageCh <- ConsumerMessage{
		Consumer: &consumer{options: ConsumerOptions{}},
		Message:  &message{msgID: newMessageID(1, 2, 0, 0, 0)},
	}

	select {
	case n := <-client.attempts:
		require.Equal(t, int64(1), n, "expected the first CreateProducer attempt")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "router never tried to create the DLQ producer")
	}

	// Close the router while getProducer is still retrying producer creation.
	dlq.close()

	select {
	case n := <-client.attempts:
		t.Errorf("DLQ router kept creating the producer after close (attempt %d)", n)
	case <-time.After(2 * time.Second):
	}
}

// TestDlqRouterDoesNotCreateProducerAfterClose verifies that a router that was closed
// before it reached the producer creation does not start a creation for the message
// it is holding.
func TestDlqRouterDoesNotCreateProducerAfterClose(t *testing.T) {
	client := &failingProducerClient{attempts: make(chan int64, 32)}
	policy := &DLQPolicy{
		MaxDeliveries:   3,
		DeadLetterTopic: "persistent://public/default/dlq-topic",
	}
	backOff := func() backoff.Policy { return &fixedBackoff{d: 500 * time.Millisecond} }

	dlq, err := newDlqRouter(client, policy, "topic", "sub", "consumer", backOff, plog.DefaultNopLogger())
	require.NoError(t, err)
	dlq.close()

	require.Nil(t, dlq.getProducer(nil))
	require.Zero(t, client.calls.Load(), "the DLQ router created a producer after it was closed")
}
