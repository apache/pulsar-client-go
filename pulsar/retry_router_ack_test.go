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
	"testing"
	"time"

	plog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/require"
)

// blockingAckConsumer waits in AckID the way an ack with response waits for
// the broker's answer. It embeds the Consumer interface, so only AckID needs
// to be implemented.
type blockingAckConsumer struct {
	Consumer
	acked   chan MessageID
	release chan struct{}
}

func (c *blockingAckConsumer) AckID(msgID MessageID) error {
	c.acked <- msgID
	<-c.release
	return nil
}

// syncCallbackProducer runs the send callback on the goroutine that called
// SendAsync, the way the send receipt is handled on the connection read
// goroutine, and reports once the callback has returned.
type syncCallbackProducer struct {
	noopProducer
	callbackReturned chan struct{}
}

func (p *syncCallbackProducer) SendAsync(_ context.Context, msg *ProducerMessage,
	cb func(MessageID, *ProducerMessage, error),
) {
	cb(nil, msg, nil)
	close(p.callbackReturned)
}

// TestRetryRouterAckDoesNotBlockSendCallback verifies that the retry router
// does not ack the original message inside the send callback. With
// AckWithResponse the ack waits for the broker's answer, which is read by the
// same connection goroutine that runs the callback, so acking inline stalls
// every producer and consumer sharing the connection until the operation
// timeout.
// Regression test for
// https://github.com/apache/pulsar-client-go/issues/1766
func TestRetryRouterAckDoesNotBlockSendCallback(t *testing.T) {
	c := &blockingAckConsumer{
		acked:   make(chan MessageID, 1),
		release: make(chan struct{}),
	}
	p := &syncCallbackProducer{callbackReturned: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())

	r := &retryRouter{
		producer:  p,
		messageCh: make(chan RetryMessage, 1),
		ctx:       ctx,
		cancel:    cancel,
		log:       plog.DefaultNopLogger(),
	}
	t.Cleanup(func() {
		cancel()
		close(c.release)
	})

	go r.run()

	msgID := newMessageID(1, 2, 0, 0, 0)
	r.messageCh <- RetryMessage{
		producerMsg: ProducerMessage{Payload: []byte("payload")},
		consumerMsg: ConsumerMessage{
			Consumer: c,
			Message:  &message{msgID: msgID},
		},
	}

	select {
	case id := <-c.acked:
		require.Equal(t, msgID, id)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the retry router never acked the message in the retry topic")
	}

	// AckID is still waiting for the broker's answer. The callback must have
	// returned anyway so the connection goroutine keeps reading the socket.
	select {
	case <-p.callbackReturned:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "AckID blocked the send callback and with it the shared connection")
	}
}
