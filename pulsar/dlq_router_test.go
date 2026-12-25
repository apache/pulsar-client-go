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
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/backoff"
	pulsarcrypto "github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// capturingProducer records the ProducerMessages handed to it instead of publishing them.
type capturingProducer struct {
	sent chan *ProducerMessage
}

func (p *capturingProducer) Topic() string { return "test-dlq-topic" }

func (p *capturingProducer) Name() string { return "test-dlq-producer" }

func (p *capturingProducer) Send(context.Context, *ProducerMessage) (MessageID, error) {
	return nil, errors.New("Send is not used by this test")
}

func (p *capturingProducer) SendAsync(_ context.Context, msg *ProducerMessage,
	_ func(MessageID, *ProducerMessage, error)) {
	p.sent <- msg
}

func (p *capturingProducer) LastSequenceID() int64 { return -1 }

func (p *capturingProducer) Flush() error { return nil }

func (p *capturingProducer) FlushWithCtx(context.Context) error { return nil }

func (p *capturingProducer) Close() {}

// buildMessageFrame builds the wire frame of one entry (a message or a batch) as a broker
// delivers it: [magic][checksum][metadata size][metadata][payload]. The checksum covers
// everything after the magic number and the checksum field itself.
func buildMessageFrame(t *testing.T, meta *pb.MessageMetadata, payload []byte) []byte {
	t.Helper()
	metaBytes, err := proto.Marshal(meta)
	require.NoError(t, err)

	frame := make([]byte, 6+4+len(metaBytes)+len(payload))
	// magicCrc32c, the magic number internal.MessageReader expects.
	binary.BigEndian.PutUint16(frame[0:2], 0x0e01)
	body := frame[6:]
	binary.BigEndian.PutUint32(body[0:4], uint32(len(metaBytes)))
	copy(body[4:], metaBytes)
	copy(body[4+len(metaBytes):], payload)
	binary.BigEndian.PutUint32(frame[2:6], internal.Crc32cCheckSum(body))
	return frame
}

// receiveFrame passes a wire frame to a partition consumer and returns the decoded messages.
func receiveFrame(t *testing.T, frame []byte) []*message {
	t.Helper()
	return receiveFrameWith(t, frame, &partitionConsumerOpts{}, crypto.NewNoopDecryptor())
}

// receiveFrameWith is receiveFrame with the options and the decryptor of the partition consumer given.
func receiveFrameWith(t *testing.T, frame []byte, options *partitionConsumerOpts,
	decryptor crypto.Decryptor) []*message {
	t.Helper()
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		options:              options,
		metrics:              newTestMetrics(),
		decryptor:            decryptor,
		log:                  log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(frame)))
	return <-pc.queueCh
}

// TestDlqForwardKeepsBase64EncodedKeyFlag verifies that a message received with a binary key
// (partition_key_b64_encoded = true, partition_key carrying the base64 text of the key) keeps
// that flag when the DLQ router forwards it to the dead-letter topic. A Java consumer of the
// DLQ topic must be able to read the key back as the original binary key.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1703
func TestDlqForwardKeepsBase64EncodedKeyFlag(t *testing.T) {
	// A Java producer sent the message with keyBytes({1, 2, 3}): on the wire the key is the
	// base64 text "AQID" and partition_key_b64_encoded is true.
	payload := []byte("hello")
	meta := &pb.MessageMetadata{
		ProducerName:           proto.String("test-producer"),
		SequenceId:             proto.Uint64(1),
		PublishTime:            proto.Uint64(uint64(time.Now().UnixMilli())),
		PartitionKey:           proto.String("AQID"),
		PartitionKeyB64Encoded: proto.Bool(true),
	}

	// 1. The consumer receives the message from the broker.
	received := receiveFrame(t, buildMessageFrame(t, meta, payload))
	require.Len(t, received, 1)
	require.Equal(t, "AQID", received[0].Key())

	// 2. The message exceeds its delivery limit and the DLQ router forwards it.
	dlqProducer := &capturingProducer{sent: make(chan *ProducerMessage, 1)}
	routerCtx, routerCancel := context.WithCancel(context.Background())
	router := &dlqRouter{
		policy:    &DLQPolicy{MaxDeliveries: 1, DeadLetterTopic: "test-dlq-topic"},
		producer:  dlqProducer,
		messageCh: make(chan ConsumerMessage, 1),
		ctx:       routerCtx,
		cancel:    routerCancel,
		log:       log.DefaultNopLogger(),
	}
	go router.run()

	router.messageCh <- ConsumerMessage{
		Consumer: &consumer{},
		Message:  received[0],
	}

	var forwarded *ProducerMessage
	select {
	case forwarded = <-dlqProducer.sent:
	case <-time.After(10 * time.Second):
		t.Fatal("the DLQ producer did not receive the forwarded message")
	}
	router.close()
	require.Equal(t, "AQID", forwarded.Key)
	require.Equal(t, payload, forwarded.Payload)

	// 3. The forwarded message must be encoded with the binary-key flag kept, so the DLQ
	//    consumer decodes the key as the original binary key {1, 2, 3} instead of the
	//    UTF-8 bytes of the base64 text "AQID".
	seqID := uint64(0)
	producer := &partitionProducer{sequenceIDGenerator: &seqID}

	smm := producer.genSingleMessageMetadataInBatch(forwarded, len(forwarded.Payload))
	assert.True(t, smm.GetPartitionKeyB64Encoded(),
		"the forwarded DLQ message must keep partition_key_b64_encoded, but the flag was dropped")
	assert.Equal(t, "AQID", smm.GetPartitionKey())

	mm := producer.genMetadata(forwarded, len(forwarded.Payload), time.Time{})
	assert.True(t, mm.GetPartitionKeyB64Encoded(),
		"the forwarded DLQ message must keep partition_key_b64_encoded, but the flag was dropped")
	assert.Equal(t, "AQID", mm.GetPartitionKey())
}

// A zero-length binary key (Java keyBytes(new byte[0])) is a present key: the forwarded message
// keeps the empty partition_key and the partition_key_b64_encoded flag, while a message without
// a key stays unkeyed.
func TestForwardedEmptyBinaryKeyIsKept(t *testing.T) {
	seqID := uint64(0)
	producer := &partitionProducer{sequenceIDGenerator: &seqID}

	keyed := &ProducerMessage{Payload: []byte("hello"), keyBase64Encoded: true}
	smm := producer.genSingleMessageMetadataInBatch(keyed, len(keyed.Payload))
	assert.NotNil(t, smm.PartitionKey)
	assert.Equal(t, "", smm.GetPartitionKey())
	assert.True(t, smm.GetPartitionKeyB64Encoded())
	mm := producer.genMetadata(keyed, len(keyed.Payload), time.Time{})
	assert.NotNil(t, mm.PartitionKey)
	assert.Equal(t, "", mm.GetPartitionKey())
	assert.True(t, mm.GetPartitionKeyB64Encoded())

	unkeyed := &ProducerMessage{Payload: []byte("hello")}
	smm = producer.genSingleMessageMetadataInBatch(unkeyed, len(unkeyed.Payload))
	assert.Nil(t, smm.PartitionKey)
	assert.False(t, smm.GetPartitionKeyB64Encoded())
	mm = producer.genMetadata(unkeyed, len(unkeyed.Payload), time.Time{})
	assert.Nil(t, mm.PartitionKey)
	assert.False(t, mm.GetPartitionKeyB64Encoded())
}

// A message that cannot be decrypted and is consumed as it is (ConsumerCryptoFailureActionConsume)
// keeps the partition_key_b64_encoded flag too.
func TestUndecryptedMessageKeepsBase64EncodedKeyFlag(t *testing.T) {
	meta := &pb.MessageMetadata{
		ProducerName:           proto.String("test-producer"),
		SequenceId:             proto.Uint64(1),
		PublishTime:            proto.Uint64(uint64(time.Now().UnixMilli())),
		PartitionKey:           proto.String("AQID"),
		PartitionKeyB64Encoded: proto.Bool(true),
	}
	options := &partitionConsumerOpts{
		decryption: &MessageDecryptionInfo{
			ConsumerCryptoFailureAction: pulsarcrypto.ConsumerCryptoFailureActionConsume,
		},
	}

	received := receiveFrameWith(t, buildMessageFrame(t, meta, []byte("hello")), options, &failingDecryptor{})
	require.Len(t, received, 1)
	assert.Equal(t, "AQID", received[0].Key())
	assert.True(t, received[0].keyBase64Encoded)
}

// A message of a batch keeps the partition_key_b64_encoded flag of its single message metadata.
func TestBatchedMessageKeepsBase64EncodedKeyFlag(t *testing.T) {
	smms := []*pb.SingleMessageMetadata{
		{PayloadSize: proto.Int32(5), PartitionKey: proto.String("AQID"), PartitionKeyB64Encoded: proto.Bool(true)},
		{PayloadSize: proto.Int32(5), PartitionKey: proto.String("plain")},
	}
	var payload []byte
	for _, smm := range smms {
		smmBytes, err := proto.Marshal(smm)
		require.NoError(t, err)
		payload = binary.BigEndian.AppendUint32(payload, uint32(len(smmBytes)))
		payload = append(payload, smmBytes...)
		payload = append(payload, []byte("hello")...)
	}
	meta := &pb.MessageMetadata{
		ProducerName:       proto.String("test-producer"),
		SequenceId:         proto.Uint64(1),
		PublishTime:        proto.Uint64(uint64(time.Now().UnixMilli())),
		NumMessagesInBatch: proto.Int32(int32(len(smms))),
	}

	received := receiveFrame(t, buildMessageFrame(t, meta, payload))
	require.Len(t, received, 2)
	assert.Equal(t, "AQID", received[0].Key())
	assert.True(t, received[0].keyBase64Encoded)
	assert.Equal(t, "plain", received[1].Key())
	assert.False(t, received[1].keyBase64Encoded)
}

// When the dispatcher hands a message that exceeded its redelivery limit to the DLQ router, the
// copy it makes keeps the partition_key_b64_encoded flag of the received message.
func TestDispatcherDlqHandOffKeepsBase64EncodedKeyFlag(t *testing.T) {
	dlqCh := make(chan ConsumerMessage, 1)
	pc := &partitionConsumer{
		queueCh:                    make(chan []*message, 1),
		messageCh:                  make(chan ConsumerMessage),
		closeCh:                    make(chan struct{}),
		connectedCh:                make(chan uint64, 1),
		dispatcherSeekingControlCh: make(chan bool, 1),
		options:                    &partitionConsumerOpts{},
		metrics:                    newTestMetrics(),
		log:                        log.DefaultNopLogger(),
		dlq: &dlqRouter{
			policy:    &DLQPolicy{MaxDeliveries: 1},
			messageCh: dlqCh,
			log:       log.DefaultNopLogger(),
		},
	}

	dispatcherDone := make(chan struct{})
	go func() {
		defer close(dispatcherDone)
		pc.dispatcher()
	}()
	defer func() {
		close(pc.closeCh)
		<-dispatcherDone
	}()

	pc.queueCh <- []*message{{
		topic:            "persistent://public/default/b64-key",
		msgID:            newTrackingMessageID(10, 20, -1, 0, 0, nil),
		key:              "AQID",
		keyBase64Encoded: true,
		payLoad:          []byte("hello"),
		redeliveryCount:  1,
	}}

	select {
	case cm := <-dlqCh:
		assert.Equal(t, "AQID", cm.Message.Key())
		assert.True(t, cm.Message.(*message).keyBase64Encoded)
	case <-time.After(10 * time.Second):
		t.Fatal("the dispatcher did not hand the message to the DLQ router")
	}
}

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

	dlq, err := newDlqRouter(client, policy, "topic", "sub", "consumer", backOff, log.DefaultNopLogger())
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

	dlq, err := newDlqRouter(client, policy, "topic", "sub", "consumer", backOff, log.DefaultNopLogger())
	require.NoError(t, err)
	dlq.close()

	require.Nil(t, dlq.getProducer(nil))
	require.Zero(t, client.calls.Load(), "the DLQ router created a producer after it was closed")
}
