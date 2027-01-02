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
	"sync"
	"testing"
	"time"

	pulsarcrypto "github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDecryptFailureFailReturnsPermit verifies that a message dropped because
// it cannot be decrypted with ConsumerCryptoFailureActionFail gives its
// receiver permit back, so the consumer keeps receiving once the key is
// available again.
// This is the regression test for
// https://github.com/apache/pulsar-client-go/issues/1767
func TestDecryptFailureFailReturnsPermit(t *testing.T) {
	const receiverQueueSize = 10
	pc := &partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		options: &partitionConsumerOpts{
			receiverQueueSize: receiverQueueSize,
			decryption: &MessageDecryptionInfo{
				ConsumerCryptoFailureAction: pulsarcrypto.ConsumerCryptoFailureActionFail,
			},
		},
		metrics:   newTestMetrics(),
		decryptor: &failingDecryptor{},
		log:       log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: pc}
	pc.permitsInitialized = true
	pc.maxQueueSize = receiverQueueSize
	// Keep the returned permits in the balance instead of sending FLOW
	// commands to a broker.
	pc.paused.Store(true)
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)
	pc.nackTracker = newNegativeAcksTracker(pc, time.Hour, nil, pc.log, ptr(defaultNackPrecisionBit))
	t.Cleanup(pc.nackTracker.Close)

	require.Equal(t, int32(0), pc.availablePermits.get())

	// ReceiverQueueSize failed decryptions used to consume every receiver
	// permit and stop the consumer from receiving anything.
	for i := 0; i < receiverQueueSize; i++ {
		err := pc.MessageReceived(nil, internal.NewBufferWrapper(rawCompatSingleMessage))
		assert.Error(t, err)
	}
	assert.Equal(t, int32(receiverQueueSize), pc.availablePermits.get())

	// A producer-batched entry arrives as one MESSAGE command but the broker
	// charged one permit for each message in the batch, so a failed batch of 10
	// must return all 10 permits, not one.
	err := pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10))
	assert.Error(t, err)
	assert.Equal(t, int32(receiverQueueSize+10), pc.availablePermits.get())

	// For a partly acknowledged batch the broker charged only the messages
	// still pending: the set bits of the ack set.
	ackSet := int64(1 | 1<<2 | 1<<9)
	err = pc.MessageReceived(&pb.CommandMessage{AckSet: []int64{ackSet}},
		internal.NewBufferWrapper(rawBatchMessage10))
	assert.Error(t, err)
	assert.Equal(t, int32(receiverQueueSize+10+3), pc.availablePermits.get())
}
