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
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pulsarcrypto "github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestSingleMessageIDNoAckTracker(t *testing.T) {
	eventsCh := make(chan interface{}, 1)
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             eventsCh,
		compressionProviders: sync.Map{},
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	headersAndPayload := internal.NewBufferWrapper(rawCompatSingleMessage)
	if err := pc.MessageReceived(nil, headersAndPayload); err != nil {
		t.Fatal(err)
	}

	// ensure the tracker was set on the message id
	messages := <-pc.queueCh
	for _, m := range messages {
		assert.Nil(t, m.ID().(*trackingMessageID).tracker)
	}

	// ack the message id
	pc.AckID(messages[0].msgID.(*trackingMessageID))

	select {
	case <-eventsCh:
	default:
		t.Error("Expected an ack request to be triggered!")
	}
}

func newTestMetrics() *internal.LeveledMetrics {
	return internal.NewMetricsProvider(4, map[string]string{}, prometheus.DefaultRegisterer).GetLeveledMetrics("topic")
}

func TestBatchMessageIDNoAckTracker(t *testing.T) {
	eventsCh := make(chan interface{}, 1)
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             eventsCh,
		compressionProviders: sync.Map{},
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	headersAndPayload := internal.NewBufferWrapper(rawBatchMessage1)
	if err := pc.MessageReceived(nil, headersAndPayload); err != nil {
		t.Fatal(err)
	}

	// ensure the tracker was set on the message id
	messages := <-pc.queueCh
	for _, m := range messages {
		assert.Nil(t, m.ID().(*trackingMessageID).tracker)
	}

	// ack the message id
	err := pc.AckID(messages[0].msgID.(*trackingMessageID))
	assert.Nil(t, err)

	select {
	case <-eventsCh:
	default:
		t.Error("Expected an ack request to be triggered!")
	}
}

func TestBatchMessageIDWithAckTracker(t *testing.T) {
	eventsCh := make(chan interface{}, 1)
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 10),
		eventsCh:             eventsCh,
		compressionProviders: sync.Map{},
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	headersAndPayload := internal.NewBufferWrapper(rawBatchMessage10)
	if err := pc.MessageReceived(nil, headersAndPayload); err != nil {
		t.Fatal(err)
	}

	// ensure the tracker was set on the message id
	messages := <-pc.queueCh
	for _, m := range messages {
		assert.NotNil(t, m.ID().(*trackingMessageID).tracker)
	}

	// ack all message ids except the last one
	for i := 0; i < 9; i++ {
		err := pc.AckID(messages[i].msgID.(*trackingMessageID))
		assert.Nil(t, err)
	}

	select {
	case <-eventsCh:
		t.Error("The message id should not be acked!")
	default:
	}

	// ack last message
	err := pc.AckID(messages[9].msgID.(*trackingMessageID))
	assert.Nil(t, err)

	select {
	case <-eventsCh:
	default:
		t.Error("Expected an ack request to be triggered!")
	}
}

// TestBatchMessageReservesMemoryPerMessage verifies that, with the auto-scaled receiver queue,
// a received batch reserves exactly the size of its messages from the client memory limit, so
// releasing each message in the dispatcher brings the usage back to zero.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1427
func TestBatchMessageReservesMemoryPerMessage(t *testing.T) {
	memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
	pc := partitionConsumer{
		client:               &client{memLimit: memLimit},
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		options:              &partitionConsumerOpts{autoReceiverQueueSize: true, receiverQueueSize: 1000},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
		log:                  log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	if err := pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)); err != nil {
		t.Fatal(err)
	}
	messages := <-pc.queueCh
	assert.Len(t, messages, 10)

	var totalSize int64
	for _, m := range messages {
		totalSize += int64(m.size())
	}
	assert.Equal(t, totalSize, memLimit.CurrentUsage())

	// the dispatcher releases the size of each message it hands to the application
	for _, m := range messages {
		memLimit.ReleaseMemory(int64(m.size()))
	}
	assert.Zero(t, memLimit.CurrentUsage())
}

// TestDispatcherReconnectReleasesDroppedBatchMemory verifies that, with the auto-scaled receiver
// queue, when the consumer reconnects while the dispatcher holds a batch that was not dispatched
// yet, the memory reserved for the dropped batch is released and incomingMessages is decremented.
// On the connectedCh (reconnect) event the dispatcher drops its local batch without releasing the
// reservations of its messages.
// This is the regression test for the reconnect part of
// https://github.com/apache/pulsar-client-go/issues/1635
func TestDispatcherReconnectReleasesDroppedBatchMemory(t *testing.T) {
	memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
	pc := &partitionConsumer{
		client:                     &client{memLimit: memLimit},
		queueCh:                    make(chan []*message, 1),
		eventsCh:                   make(chan interface{}, 1),
		messageCh:                  make(chan ConsumerMessage), // nobody reads it, so the dispatcher keeps its batch locally
		closeCh:                    make(chan struct{}),
		connectedCh:                make(chan uint64, 1),
		dispatcherSeekingControlCh: make(chan struct{}, 1),
		compressionProviders:       sync.Map{},
		options:                    &partitionConsumerOpts{autoReceiverQueueSize: true, receiverQueueSize: 1000},
		metrics:                    newTestMetrics(),
		decryptor:                  crypto.NewNoopDecryptor(),
		log:                        log.DefaultNopLogger(),
		dlq:                        &dlqRouter{},
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	// The consumer is paused, so on reconnect the dispatcher only re-adds the initial permits
	// instead of sending a flow command; the re-added permits signal that the reconnect branch
	// has run.
	pc.paused.Store(true)
	pc.currentQueueSize.Store(1000)

	// Deliver a batch of 10 messages: each message is charged to the memory limit and counted
	// in incomingMessages.
	if err := pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)); err != nil {
		t.Fatal(err)
	}
	assert.Greater(t, memLimit.CurrentUsage(), int64(0))
	assert.Equal(t, int32(10), pc.incomingMessages.Load())

	dispatcherDone := make(chan struct{})
	go func() {
		defer close(dispatcherDone)
		pc.dispatcher()
	}()

	// The dispatcher is the only reader of queueCh, so queueCh emptying means it took the batch
	// into its local batch.
	require.Eventually(t, func() bool { return len(pc.queueCh) == 0 },
		time.Second, time.Millisecond)

	// Simulate a reconnect while the batch is held locally.
	pc.connectedCh <- pc.connectGen.Load()
	require.Eventually(t, func() bool { return pc.availablePermits.get() == 1000 },
		time.Second, time.Millisecond)

	// Barrier: the dispatcher handles this event only after the reconnect branch completed, so
	// whatever the branch drops has been dropped by now.
	pc.dispatcherSeekingControlCh <- struct{}{}
	require.Eventually(t, func() bool { return pc.isSeeking.Load() },
		time.Second, time.Millisecond)

	close(pc.closeCh)
	<-dispatcherDone

	// The messages of the dropped batch were never handed to the application, so their
	// reservations must be released.
	assert.Zero(t, memLimit.CurrentUsage(),
		"memory reserved for the batch dropped on reconnect is not released")
	assert.Zero(t, pc.incomingMessages.Load(),
		"incomingMessages is not decremented for the batch dropped on reconnect")
}

// TestCloseReleasesMemoryOfBufferedMessages verifies that, with the auto-scaled receiver queue,
// closing the consumer releases the memory reserved for the messages that are still buffered
// when it closes, so the client's memory usage stays balanced.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1635
func TestCloseReleasesMemoryOfBufferedMessages(t *testing.T) {
	// Without the dispatcher the batch stays in queueCh; with it, the dispatcher takes the batch
	// and holds it in its local slice because nothing reads the message channel.
	for _, startDispatcher := range []bool{false, true} {
		t.Run(fmt.Sprintf("startDispatcher=%v", startDispatcher), func(t *testing.T) {
			brokerURL, _ := url.Parse("pulsar://localhost:6650")
			cnx := newSpyConnection()
			rpc := &grabConnSpyRPCClient{
				cnx: cnx,
				lookupResult: &internal.LookupResult{
					LogicalAddr:  brokerURL,
					PhysicalAddr: brokerURL,
				},
			}
			pool := &grabConnMockPool{cnx: cnx}

			memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
			c := &client{
				cnxPool:   pool,
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
				memLimit:  memLimit,
			}

			opts := &partitionConsumerOpts{
				topic:                 "persistent://public/default/test",
				subscription:          "sub",
				autoReceiverQueueSize: true,
				receiverQueueSize:     1000,
			}
			pc, err := newPartitionConsumer(nil, c, opts, make(chan ConsumerMessage), &dlqRouter{},
				newTestMetrics(), startDispatcher)
			if err != nil {
				t.Fatal(err)
			}

			if err := pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)); err != nil {
				t.Fatal(err)
			}
			// The batch of 10 messages is charged to the memory limit.
			assert.EqualValues(t, 50, memLimit.CurrentUsage())

			pc.Close()

			// Closing the consumer must release the reservation of the messages that were
			// never handed to the application.
			assert.Eventually(t, func() bool { return memLimit.CurrentUsage() == 0 },
				5*time.Second, 10*time.Millisecond)
			assert.Zero(t, pc.incomingMessages.Load())
		})
	}
}

// blockingInterceptor blocks BeforeConsume until release is closed.
type blockingInterceptor struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingInterceptor) BeforeConsume(ConsumerMessage) {
	b.once.Do(func() { close(b.entered) })
	<-b.release
}
func (b *blockingInterceptor) OnAcknowledge(Consumer, MessageID)        {}
func (b *blockingInterceptor) OnNegativeAcksSend(Consumer, []MessageID) {}

// TestCloseReleasesMemoryOfBatchReceivedWhileClosing verifies that a batch whose delivery is still in
// progress when the consumer closes does not leave its reserved memory behind: the receive path
// releases the reservation of a batch it can no longer enqueue.
func TestCloseReleasesMemoryOfBatchReceivedWhileClosing(t *testing.T) {
	brokerURL, _ := url.Parse("pulsar://localhost:6650")
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{
		cnx: cnx,
		lookupResult: &internal.LookupResult{
			LogicalAddr:  brokerURL,
			PhysicalAddr: brokerURL,
		},
	}
	memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
	c := &client{
		cnxPool:   &grabConnMockPool{cnx: cnx},
		rpcClient: rpc,
		log:       log.DefaultNopLogger(),
		memLimit:  memLimit,
	}
	interceptor := &blockingInterceptor{entered: make(chan struct{}), release: make(chan struct{})}
	opts := &partitionConsumerOpts{
		topic:                 "persistent://public/default/test",
		subscription:          "sub",
		autoReceiverQueueSize: true,
		receiverQueueSize:     1000,
		interceptors:          ConsumerInterceptors{interceptor},
	}
	pc, err := newPartitionConsumer(nil, c, opts, make(chan ConsumerMessage), &dlqRouter{},
		newTestMetrics(), true)
	if err != nil {
		t.Fatal(err)
	}

	received := make(chan error, 1)
	go func() {
		received <- pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10))
	}()
	<-interceptor.entered

	// The consumer closes, and the dispatcher exits, while the batch is still being received.
	pc.Close()
	<-pc.closeCh
	close(interceptor.release)
	assert.NoError(t, <-received)

	assert.Eventually(t, func() bool { return memLimit.CurrentUsage() == 0 },
		5*time.Second, 10*time.Millisecond)
	assert.Zero(t, pc.incomingMessages.Load())
	assert.Empty(t, pc.queueCh)
}

// failingDecryptor is a Decryptor that always fails, simulating an undecryptable message.
type failingDecryptor struct{}

func (f *failingDecryptor) Decrypt(_ []byte, _ *pb.MessageIdData,
	_ *pb.MessageMetadata) ([]byte, error) {
	return nil, fmt.Errorf("decryption failed")
}

// TestUndecryptedMessageReservesMemory verifies that, with the auto-scaled receiver queue and
// ConsumerCryptoFailureActionConsume, an undecryptable message reserves its size from the client
// memory limit before it is queued, like the batch path does, so that the dispatcher's release
// does not release bytes that were never reserved and drive the shared usage below zero.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1641
func TestUndecryptedMessageReservesMemory(t *testing.T) {
	memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
	pc := partitionConsumer{
		client:               &client{memLimit: memLimit},
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		options: &partitionConsumerOpts{
			autoReceiverQueueSize: true,
			receiverQueueSize:     1000,
			decryption: &MessageDecryptionInfo{
				ConsumerCryptoFailureAction: pulsarcrypto.ConsumerCryptoFailureActionConsume,
			},
		},
		metrics:   newTestMetrics(),
		decryptor: &failingDecryptor{},
		log:       log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	if err := pc.MessageReceived(nil, internal.NewBufferWrapper(rawCompatSingleMessage)); err != nil {
		t.Fatal(err)
	}
	messages := <-pc.queueCh
	assert.Len(t, messages, 1)
	reserved := int64(messages[0].size())
	assert.Positive(t, reserved)

	// the message must be reserved from the memory limit before being queued
	assert.Equal(t, reserved, memLimit.CurrentUsage())

	// the dispatcher releases the size of each message it hands to the application
	memLimit.ReleaseMemory(reserved)
	assert.Zero(t, memLimit.CurrentUsage())
}

// newMemoryTestSegmentConsumer returns a V5 segment consumer with the auto-scaled receiver queue,
// whose dispatcher is not started, and the memory limit of its client. Nothing receives from its
// message channel, so a started dispatcher keeps the batch it takes.
func newMemoryTestSegmentConsumer() (*partitionConsumer, internal.MemoryLimitController) {
	memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
	pc := &partitionConsumer{
		ctx:                  context.Background(),
		client:               &client{memLimit: memLimit},
		queueCh:              make(chan []*message, 10),
		messageCh:            make(chan ConsumerMessage),
		connectedCh:          make(chan uint64, 1),
		clearQueueCh:         make(chan func(id *trackingMessageID)),
		closeCh:              make(chan struct{}),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		options: &partitionConsumerOpts{autoReceiverQueueSize: true, receiverQueueSize: 1000,
			exactMemoryAccounting: true},
		metrics:   newTestMetrics(),
		decryptor: crypto.NewNoopDecryptor(),
		log:       log.DefaultNopLogger(),
		dlq:       &dlqRouter{},
	}
	pc._setConn(dummyConnection{})
	pc.setConsumerState(consumerReady)
	pc.paused.Store(true) // a new connection asks for no permits, which needs no RPC client
	pc.availablePermits = &availablePermits{pc: pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)
	return pc, memLimit
}

// TestSegmentConsumerReleasesMemoryOfDroppedMessages covers a V5 segment consumer with the
// auto-scaled receiver queue: the client memory that its prefetched messages reserved is released
// when its dispatcher drops them without handing them on, as it does on a new connection, when it
// clears its queue, and when it closes.
func TestSegmentConsumerReleasesMemoryOfDroppedMessages(t *testing.T) {
	newSegmentConsumer := newMemoryTestSegmentConsumer
	// receiveTwoBatches has pc receive two batches, and returns the memory that each reserved once
	// its dispatcher has taken the first one and the second waits in its queue.
	receiveTwoBatches := func(pc *partitionConsumer, memLimit internal.MemoryLimitController) int64 {
		require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)))
		batch := memLimit.CurrentUsage()
		require.Positive(t, batch)
		require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)))
		require.Equal(t, 2*batch, memLimit.CurrentUsage())
		require.Eventually(t, func() bool { return len(pc.queueCh) == 1 }, 5*time.Second, time.Millisecond)
		return batch
	}

	pc, memLimit := newSegmentConsumer()
	dispatched := make(chan struct{})
	go func() {
		pc.dispatcher()
		close(dispatched)
	}()
	batch := receiveTwoBatches(pc, memLimit)
	pc.connectedCh <- pc.connectGen.Load()
	require.Eventually(t, func() bool { return len(pc.queueCh) == 0 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, batch, memLimit.CurrentUsage(), "a new connection dropped the batch in the dispatcher")
	close(pc.closeCh)
	<-dispatched
	assert.Zero(t, memLimit.CurrentUsage(), "closing dropped the batch in the dispatcher")

	pc, memLimit = newSegmentConsumer()
	go pc.dispatcher()
	receiveTwoBatches(pc, memLimit)
	pc.clearQueueAndGetNextMessage()
	assert.Zero(t, memLimit.CurrentUsage(), "clearing the queue dropped both batches")
	close(pc.closeCh)

	pc, memLimit = newSegmentConsumer()
	dispatched = make(chan struct{})
	go func() {
		pc.dispatcher()
		close(dispatched)
	}()
	receiveTwoBatches(pc, memLimit)
	close(pc.closeCh)
	<-dispatched
	pc.releaseBufferedMessages() // as internalClose does after closing closeCh
	assert.Zero(t, memLimit.CurrentUsage(), "closing dropped the batch in the dispatcher and the one still queued")

	segment := ConsumerOptions{segment: &v5bridge.SegmentConsumerOptions{}}
	assert.True(t, newPartitionConsumerOpts("t", "c", 0, segment).exactMemoryAccounting)
	assert.False(t, newPartitionConsumerOpts("t", "c", 0, ConsumerOptions{}).exactMemoryAccounting,
		"a v4 consumer is unchanged")
}

// TestSegmentConsumerReleasesMemoryOfBatchAfterClose covers a batch that reaches a V5 segment
// consumer after it has drained its queue on close, as a batch that the connection was still
// processing while the consumer closed: its memory is released too, by the receive itself.
func TestSegmentConsumerReleasesMemoryOfBatchAfterClose(t *testing.T) {
	pc, memLimit := newMemoryTestSegmentConsumer()
	dispatched := make(chan struct{})
	go func() {
		pc.dispatcher()
		close(dispatched)
	}()
	close(pc.closeCh)
	<-dispatched
	pc.releaseBufferedMessages() // as internalClose does after closing closeCh

	require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)))
	assert.Zero(t, memLimit.CurrentUsage(), "the batch that arrived after the drain released its memory")
	assert.Zero(t, len(pc.queueCh), "the batch does not stay queued for the dispatcher that is gone")
}

// TestSegmentConsumerChargesUndecryptedMessage covers a message that a V5 segment consumer delivers
// without decryption, as the Consume crypto-failure action asks: it is charged its payload size
// when it is received, like any other message, so that handing it on, or dropping it on close,
// releases exactly that. A v4 consumer charges it too, since #1646.
func TestSegmentConsumerChargesUndecryptedMessage(t *testing.T) {
	newConsumer := func(segment bool) (*partitionConsumer, internal.MemoryLimitController) {
		pc, memLimit := newMemoryTestSegmentConsumer()
		pc.options.exactMemoryAccounting = segment
		pc.options.decryption = &MessageDecryptionInfo{
			ConsumerCryptoFailureAction: pulsarcrypto.ConsumerCryptoFailureActionConsume,
		}
		pc.decryptor = &failingDecryptor{}
		return pc, memLimit
	}
	// receive has pc receive a message that it cannot decrypt, and returns its payload size.
	receive := func(pc *partitionConsumer) int64 {
		require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawCompatSingleMessage)))
		require.Len(t, pc.queueCh, 1)
		msgs := <-pc.queueCh
		require.Len(t, msgs, 1)
		require.NotNil(t, msgs[0].encryptionContext, "the message is delivered without decryption")
		pc.queueCh <- msgs
		size := int64(msgs[0].size())
		require.Positive(t, size)
		return size
	}

	pc, memLimit := newConsumer(true)
	size := receive(pc)
	assert.Equal(t, size, memLimit.CurrentUsage(), "the message is charged its payload size")
	go pc.dispatcher()
	<-pc.messageCh
	require.Eventually(t, func() bool { return memLimit.CurrentUsage() == 0 }, 5*time.Second, time.Millisecond,
		"handing the message on released its memory, and no more")
	close(pc.closeCh)

	pc, memLimit = newConsumer(true)
	receive(pc)
	dispatched := make(chan struct{})
	go func() {
		pc.dispatcher()
		close(dispatched)
	}()
	close(pc.closeCh)
	<-dispatched
	pc.releaseBufferedMessages() // as internalClose does after closing closeCh
	assert.Zero(t, memLimit.CurrentUsage(), "dropping the message on close released its memory, and no more")

	pc, memLimit = newConsumer(false)
	size = receive(pc)
	assert.Equal(t, size, memLimit.CurrentUsage(), "a v4 consumer charges the message too")
}

// corruptBatch returns an entry whose metadata announces a batch of 3 messages, but that holds only
// the first, a 2-byte payload, so that reading the second fails.
func corruptBatch(t *testing.T) []byte {
	t.Helper()
	meta, err := proto.Marshal(&pb.MessageMetadata{ProducerName: proto.String("p"), SequenceId: proto.Uint64(0),
		PublishTime: proto.Uint64(1), NumMessagesInBatch: proto.Int32(3)})
	require.NoError(t, err)
	single, err := proto.Marshal(&pb.SingleMessageMetadata{PayloadSize: proto.Int32(2)})
	require.NoError(t, err)
	body := binary.BigEndian.AppendUint32(nil, uint32(len(meta)))
	body = append(body, meta...)
	body = binary.BigEndian.AppendUint32(body, uint32(len(single)))
	body = append(body, single...)
	body = append(body, "m0"...)
	entry := binary.BigEndian.AppendUint16(nil, 0x0e01) // the crc32c magic number
	entry = binary.BigEndian.AppendUint32(entry, internal.Crc32cCheckSum(body))
	return append(entry, body...)
}

// TestSegmentConsumerReleasesMemoryOfCorruptBatch covers a batch that turns out corrupt after its
// first message: a V5 segment consumer, which charged and counted that message, releases and
// uncounts it, since it never queues it. A v4 consumer keeps them, as before.
func TestSegmentConsumerReleasesMemoryOfCorruptBatch(t *testing.T) {
	newConsumer := func(segment bool) (*partitionConsumer, internal.MemoryLimitController) {
		pc, memLimit := newMemoryTestSegmentConsumer()
		pc.options.exactMemoryAccounting = segment
		pc.client.rpcClient = &grabConnSpyRPCClient{} // acknowledges the corrupt entry
		return pc, memLimit
	}

	pc, memLimit := newConsumer(true)
	require.Error(t, pc.MessageReceived(nil, internal.NewBufferWrapper(corruptBatch(t))))
	assert.Empty(t, pc.queueCh, "nothing of the corrupt batch is queued")
	assert.Zero(t, memLimit.CurrentUsage(), "the message read before the corruption released its memory")
	assert.Zero(t, pc.incomingMessages.Load(), "the message read before the corruption is not counted")

	pc, memLimit = newConsumer(false)
	require.Error(t, pc.MessageReceived(nil, internal.NewBufferWrapper(corruptBatch(t))))
	assert.EqualValues(t, 2, memLimit.CurrentUsage(), "a v4 consumer keeps the memory, as before")
	assert.EqualValues(t, 1, pc.incomingMessages.Load(), "a v4 consumer keeps the count, as before")
}

// triggerCountingLimit is a memory limit that counts the triggers registered with it and not
// unregistered.
type triggerCountingLimit struct {
	internal.MemoryLimitController
	registered atomic.Int32
}

func (l *triggerCountingLimit) RegisterTrigger(trigger func()) func() {
	unregister := l.MemoryLimitController.RegisterTrigger(trigger)
	l.registered.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() { l.registered.Add(-1) })
		unregister()
	}
}

// triggerTestPool and triggerTestRPC complete the grabConn spies for newPartitionConsumer.
type triggerTestPool struct{ *grabConnMockPool }

func (triggerTestPool) GenerateRoundRobinIndex() int32 { return 0 }

type triggerTestRPC struct{ *grabConnSpyRPCClient }

func (triggerTestRPC) NewConsumerID() uint64 { return 1 }

// TestSegmentConsumerUnregistersMemoryTrigger covers the trigger that shrinks the auto-scaled
// receiver queue of a V5 segment consumer: it is unregistered from the client's memory limit when
// the consumer closes, or when its subscribe fails, so that the consumers that are gone neither stay
// reachable nor run when the usage crosses the threshold. A v4 consumer keeps it, as before.
func TestSegmentConsumerUnregistersMemoryTrigger(t *testing.T) {
	newConsumer := func(segment bool, subscribeErr error) (*partitionConsumer, *triggerCountingLimit, error) {
		cnx := newSpyConnection()
		rpc := &grabConnSpyRPCClient{cnx: cnx, subscribeErr: subscribeErr}
		brokerURL, _ := url.Parse("pulsar://localhost:6650")
		rpc.lookupResult = &internal.LookupResult{LogicalAddr: brokerURL, PhysicalAddr: brokerURL}
		limit := &triggerCountingLimit{MemoryLimitController: internal.NewMemoryLimitController(
			defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)}
		c := &client{
			cnxPool:   triggerTestPool{&grabConnMockPool{cnx: cnx}},
			rpcClient: triggerTestRPC{rpc},
			memLimit:  limit,
			log:       log.DefaultNopLogger(),
		}
		opts := &partitionConsumerOpts{
			topic:                 "persistent://public/default/test",
			subscription:          "sub",
			receiverQueueSize:     10,
			autoReceiverQueueSize: true,
			nackRedeliveryDelay:   time.Minute,
			exactMemoryAccounting: segment,
		}
		pc, err := newPartitionConsumer(nil, c, opts, make(chan ConsumerMessage, 10), &dlqRouter{},
			newTestMetrics(), false)
		return pc, limit, err
	}

	pc, limit, err := newConsumer(true, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 1, limit.registered.Load(), "the segment consumer registered its trigger")
	pc.Close()
	assert.Zero(t, limit.registered.Load(), "closing the segment consumer unregistered its trigger")

	pc, limit, err = newConsumer(true, nil)
	require.NoError(t, err)
	require.NoError(t, pc.unsubscribe(false))
	assert.Zero(t, limit.registered.Load(), "unsubscribing the segment consumer unregistered its trigger")

	_, limit, err = newConsumer(true, fmt.Errorf("broker rejected subscribe"))
	require.Error(t, err)
	assert.Zero(t, limit.registered.Load(), "a segment consumer whose subscribe failed unregistered its trigger")

	pc, limit, err = newConsumer(false, nil)
	require.NoError(t, err)
	pc.Close()
	assert.EqualValues(t, 1, limit.registered.Load(), "a v4 consumer keeps its trigger, as before")
}

// TestProcessingTimeMetric verifies that pulsar_client_consumer_processing_time_seconds records the time
// between receiving a message and acknowledging it.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1154
func TestProcessingTimeMetric(t *testing.T) {
	const processingTime = 2 * time.Second
	receivedID := func() *trackingMessageID {
		id := newTrackingMessageID(1, 1, 0, 0, 1, nil)
		id.receivedTime = time.Now().Add(-processingTime)
		return id
	}
	receivedChunkID := func(pc *partitionConsumer) *chunkMessageID {
		first, last := &messageID{ledgerID: 1, entryID: 1}, &messageID{ledgerID: 1, entryID: 2}
		id := newChunkMessageID(first, last)
		id.receivedTime = time.Now().Add(-processingTime)
		pc.unAckChunksTracker.add(id, []*messageID{first, last})
		return id
	}

	tests := []struct {
		name            string
		ackWithResponse bool
		ack             func(pc *partitionConsumer) error
	}{
		{name: "AckID", ack: func(pc *partitionConsumer) error {
			return pc.AckID(receivedID())
		}},
		{name: "AckID chunked message", ack: func(pc *partitionConsumer) error {
			return pc.AckID(receivedChunkID(pc))
		}},
		{name: "AckIDList", ackWithResponse: true, ack: func(pc *partitionConsumer) error {
			go func() { (<-pc.eventsCh).(*ackListRequest).errCh <- nil }()
			return pc.AckIDList([]MessageID{receivedID()})
		}},
		{name: "AckIDList chunked message", ackWithResponse: true, ack: func(pc *partitionConsumer) error {
			go func() { (<-pc.eventsCh).(*ackListRequest).errCh <- nil }()
			return pc.AckIDList([]MessageID{receivedChunkID(pc)})
		}},
		{name: "AckIDCumulative", ack: func(pc *partitionConsumer) error {
			return pc.AckIDCumulative(receivedID())
		}},
		{name: "AckIDCumulative chunked message", ack: func(pc *partitionConsumer) error {
			return pc.AckIDCumulative(receivedChunkID(pc))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			registry := prometheus.NewRegistry()
			pc := newProcessingTimeTestConsumer(registry)
			pc.options.ackWithResponse = tt.ackWithResponse

			assert.NoError(t, tt.ack(pc))

			count, sum := getProcessingTime(t, registry)
			assert.Equal(t, uint64(1), count)
			assert.GreaterOrEqual(t, sum, processingTime.Seconds())
			assert.Less(t, sum, time.Minute.Seconds())
		})
	}
}

// TestProcessingTimeMetricBatchMessage verifies that a batch received from the broker is observed once,
// when the ack that completes the batch arrives.
func TestProcessingTimeMetricBatchMessage(t *testing.T) {
	registry := prometheus.NewRegistry()
	pc := newProcessingTimeTestConsumer(registry)
	pc.queueCh = make(chan []*message, 1)
	pc.decryptor = crypto.NewNoopDecryptor()
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: pc}

	if err := pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)); err != nil {
		t.Fatal(err)
	}
	messages := <-pc.queueCh
	assert.Len(t, messages, 10)
	for _, m := range messages {
		assert.NoError(t, pc.AckID(m.ID()))
	}

	count, sum := getProcessingTime(t, registry)
	assert.Equal(t, uint64(1), count)
	// the batch is acked right after it is received, so only check for a sane upper bound
	assert.Less(t, sum, time.Minute.Seconds())
}

// TestProcessingTimeMetricSkipsIDsWithoutReceiveTime verifies that acknowledging a message ID that was not
// received by the consumer, such as one built by the application, does not record a processing time.
func TestProcessingTimeMetricSkipsIDsWithoutReceiveTime(t *testing.T) {
	registry := prometheus.NewRegistry()
	pc := newProcessingTimeTestConsumer(registry)

	assert.NoError(t, pc.AckID(&messageID{ledgerID: 1, entryID: 1, batchIdx: -1}))
	assert.NoError(t, pc.AckIDCumulative(&messageID{ledgerID: 1, entryID: 2, batchIdx: -1}))

	count, _ := getProcessingTime(t, registry)
	assert.Equal(t, uint64(0), count)
}

func newProcessingTimeTestConsumer(registry *prometheus.Registry) *partitionConsumer {
	pc := &partitionConsumer{
		eventsCh: make(chan interface{}, 10),
		options:  &partitionConsumerOpts{},
		metrics:  internal.NewMetricsProvider(4, map[string]string{}, registry).GetLeveledMetrics("topic"),
	}
	pc.unAckChunksTracker = newUnAckChunksTracker(pc)
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) },
		func(id MessageID) { pc.sendCumulativeAck(id) }, nil)
	return pc
}

// getProcessingTime returns the number of observations and their sum in seconds.
func getProcessingTime(t *testing.T, registry *prometheus.Registry) (uint64, float64) {
	metrics, err := registry.Gather()
	assert.NoError(t, err)

	var count uint64
	var sum float64
	for _, metric := range metrics {
		if metric.GetName() == "pulsar_client_consumer_processing_time_seconds" {
			for _, m := range metric.GetMetric() {
				count += m.GetHistogram().GetSampleCount()
				sum += m.GetHistogram().GetSampleSum()
			}
		}
	}
	return count, sum
}

// Raw single message in old format
// metadata properties:<key:"a" value:"1" > properties:<key:"b" value:"2" >
// payload = "hello"
var rawCompatSingleMessage = []byte{
	0x0e, 0x01, 0x08, 0x36, 0xb4, 0x66, 0x00, 0x00,
	0x00, 0x31, 0x0a, 0x0f, 0x73, 0x74, 0x61, 0x6e,
	0x64, 0x61, 0x6c, 0x6f, 0x6e, 0x65, 0x2d, 0x37,
	0x34, 0x2d, 0x30, 0x10, 0x00, 0x18, 0xac, 0xef,
	0xe8, 0xa0, 0xe2, 0x2d, 0x22, 0x06, 0x0a, 0x01,
	0x61, 0x12, 0x01, 0x31, 0x22, 0x06, 0x0a, 0x01,
	0x62, 0x12, 0x01, 0x32, 0x48, 0x05, 0x60, 0x05,
	0x82, 0x01, 0x00, 0x68, 0x65, 0x6c, 0x6c, 0x6f,
}

// Message with batch of 1
// singe message metadata properties:<key:"a" value:"1" > properties:<key:"b" value:"2" >
// payload = "hello"
var rawBatchMessage1 = []byte{
	0x0e, 0x01, 0x1f, 0x80, 0x09, 0x68, 0x00, 0x00,
	0x00, 0x1f, 0x0a, 0x0f, 0x73, 0x74, 0x61, 0x6e,
	0x64, 0x61, 0x6c, 0x6f, 0x6e, 0x65, 0x2d, 0x37,
	0x34, 0x2d, 0x31, 0x10, 0x00, 0x18, 0xdb, 0x80,
	0xf4, 0xa0, 0xe2, 0x2d, 0x58, 0x01, 0x82, 0x01,
	0x00, 0x00, 0x00, 0x00, 0x16, 0x0a, 0x06, 0x0a,
	0x01, 0x61, 0x12, 0x01, 0x31, 0x0a, 0x06, 0x0a,
	0x01, 0x62, 0x12, 0x01, 0x32, 0x18, 0x05, 0x28,
	0x05, 0x40, 0x00, 0x68, 0x65, 0x6c, 0x6c, 0x6f,
}

var rawBatchMessage10 = []byte{
	0x0e, 0x01, 0x7b, 0x28, 0x8c, 0x08,
	0x00, 0x00, 0x00, 0x1f, 0x0a, 0x0f, 0x73, 0x74,
	0x61, 0x6e, 0x64, 0x61, 0x6c, 0x6f, 0x6e, 0x65,
	0x2d, 0x37, 0x34, 0x2d, 0x32, 0x10, 0x00, 0x18,
	0xd0, 0xc2, 0xfa, 0xa0, 0xe2, 0x2d, 0x58, 0x0a,
	0x82, 0x01, 0x00, 0x00, 0x00, 0x00, 0x16, 0x0a,
	0x06, 0x0a, 0x01, 0x61, 0x12, 0x01, 0x31, 0x0a,
	0x06, 0x0a, 0x01, 0x62, 0x12, 0x01, 0x32, 0x18,
	0x05, 0x28, 0x05, 0x40, 0x00, 0x68, 0x65, 0x6c,
	0x6c, 0x6f, 0x00, 0x00, 0x00, 0x16, 0x0a, 0x06,
	0x0a, 0x01, 0x61, 0x12, 0x01, 0x31, 0x0a, 0x06,
	0x0a, 0x01, 0x62, 0x12, 0x01, 0x32, 0x18, 0x05,
	0x28, 0x05, 0x40, 0x01, 0x68, 0x65, 0x6c, 0x6c,
	0x6f, 0x00, 0x00, 0x00, 0x16, 0x0a, 0x06, 0x0a,
	0x01, 0x61, 0x12, 0x01, 0x31, 0x0a, 0x06, 0x0a,
	0x01, 0x62, 0x12, 0x01, 0x32, 0x18, 0x05, 0x28,
	0x05, 0x40, 0x02, 0x68, 0x65, 0x6c, 0x6c, 0x6f,
	0x00, 0x00, 0x00, 0x16, 0x0a, 0x06, 0x0a, 0x01,
	0x61, 0x12, 0x01, 0x31, 0x0a, 0x06, 0x0a, 0x01,
	0x62, 0x12, 0x01, 0x32, 0x18, 0x05, 0x28, 0x05,
	0x40, 0x03, 0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x00,
	0x00, 0x00, 0x16, 0x0a, 0x06, 0x0a, 0x01, 0x61,
	0x12, 0x01, 0x31, 0x0a, 0x06, 0x0a, 0x01, 0x62,
	0x12, 0x01, 0x32, 0x18, 0x05, 0x28, 0x05, 0x40,
	0x04, 0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x00, 0x00,
	0x00, 0x16, 0x0a, 0x06, 0x0a, 0x01, 0x61, 0x12,
	0x01, 0x31, 0x0a, 0x06, 0x0a, 0x01, 0x62, 0x12,
	0x01, 0x32, 0x18, 0x05, 0x28, 0x05, 0x40, 0x05,
	0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x00, 0x00, 0x00,
	0x16, 0x0a, 0x06, 0x0a, 0x01, 0x61, 0x12, 0x01,
	0x31, 0x0a, 0x06, 0x0a, 0x01, 0x62, 0x12, 0x01,
	0x32, 0x18, 0x05, 0x28, 0x05, 0x40, 0x06, 0x68,
	0x65, 0x6c, 0x6c, 0x6f, 0x00, 0x00, 0x00, 0x16,
	0x0a, 0x06, 0x0a, 0x01, 0x61, 0x12, 0x01, 0x31,
	0x0a, 0x06, 0x0a, 0x01, 0x62, 0x12, 0x01, 0x32,
	0x18, 0x05, 0x28, 0x05, 0x40, 0x07, 0x68, 0x65,
	0x6c, 0x6c, 0x6f, 0x00, 0x00, 0x00, 0x16, 0x0a,
	0x06, 0x0a, 0x01, 0x61, 0x12, 0x01, 0x31, 0x0a,
	0x06, 0x0a, 0x01, 0x62, 0x12, 0x01, 0x32, 0x18,
	0x05, 0x28, 0x05, 0x40, 0x08, 0x68, 0x65, 0x6c,
	0x6c, 0x6f, 0x00, 0x00, 0x00, 0x16, 0x0a, 0x06,
	0x0a, 0x01, 0x61, 0x12, 0x01, 0x31, 0x0a, 0x06,
	0x0a, 0x01, 0x62, 0x12, 0x01, 0x32, 0x18, 0x05,
	0x28, 0x05, 0x40, 0x09, 0x68, 0x65, 0x6c, 0x6c,
	0x6f,
}

// TestMessageReceivedAllMessagesDiscarded verifies that when all messages in a batch
// are discarded by messageShouldBeDiscarded (because startMessageID is greater than
// all message IDs), no empty slice is sent to queueCh and no panic occurs.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1454
func TestMessageReceivedAllMessagesDiscarded(t *testing.T) {
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		maxQueueSize:         1000,
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
		log:                  log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	// Set startMessageID to a value greater than the message IDs in the batch.
	// The raw messages use ledgerID=0, entryID=0 (from nil response), so setting
	// startMessageID with ledgerID=100 ensures all messages are discarded.
	pc.startMessageID.set(newTrackingMessageID(100, 0, 0, 0, 0, nil))

	// Use a batch of 10 messages; all should be discarded
	headersAndPayload := internal.NewBufferWrapper(rawBatchMessage10)
	err := pc.MessageReceived(nil, headersAndPayload)
	assert.Nil(t, err)

	// queueCh should be empty since all messages were discarded
	select {
	case msgs := <-pc.queueCh:
		t.Fatalf("expected no messages on queueCh, but got %d", len(msgs))
	default:
	}
}

// TestMessageReceivedSingleMessageDiscarded verifies the same behavior for a
// single (non-batch) message that gets discarded.
func TestMessageReceivedSingleMessageDiscarded(t *testing.T) {
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		maxQueueSize:         1000,
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
		log:                  log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	pc.startMessageID.set(newTrackingMessageID(100, 0, 0, 0, 0, nil))

	headersAndPayload := internal.NewBufferWrapper(rawBatchMessage1)
	err := pc.MessageReceived(nil, headersAndPayload)
	assert.Nil(t, err)

	select {
	case msgs := <-pc.queueCh:
		t.Fatalf("expected no messages on queueCh, but got %d", len(msgs))
	default:
	}
}

// TestMessageReceivedAllMessagesDuplicate verifies that when all messages in a batch
// are detected as duplicates by ackGroupingTracker, no empty slice is sent to queueCh.
func TestMessageReceivedAllMessagesDuplicate(t *testing.T) {
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		maxQueueSize:         1000,
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
		log:                  log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	// Use a timedAckGroupingTracker (MaxSize > 1) so that isDuplicate tracks pending acks
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{
		MaxSize: 1000,
		MaxTime: 1 * time.Hour,
	}, func(_ MessageID) {}, nil, nil)

	// First, receive the batch normally to populate the queue
	headersAndPayload := internal.NewBufferWrapper(rawBatchMessage10)
	err := pc.MessageReceived(nil, headersAndPayload)
	assert.Nil(t, err)

	messages := <-pc.queueCh
	assert.Equal(t, 10, len(messages))

	// Ack all messages so they are recorded in the ack tracker as pending/duplicate
	for _, m := range messages {
		pc.ackGroupingTracker.add(m.msgID)
	}

	// Send the same batch again; all messages should be detected as duplicates
	headersAndPayload = internal.NewBufferWrapper(rawBatchMessage10)
	err = pc.MessageReceived(nil, headersAndPayload)
	assert.Nil(t, err)

	// queueCh should be empty since all messages were duplicates
	select {
	case msgs := <-pc.queueCh:
		t.Fatalf("expected no messages on queueCh, but got %d", len(msgs))
	default:
	}
}

// TestGrabConn_HandlerRegisteredBeforeSubscribe verifies that the consumer
// handler is registered on the connection BEFORE the subscribe RPC is sent.
//
// Without this ordering, the broker can send MESSAGE and ACTIVE_CONSUMER_CHANGE
// frames immediately after the subscribe succeeds, but the client's read
// goroutine cannot route them because the handler isn't in the map yet.
// Those frames are silently dropped.
func TestGrabConn_HandlerRegisteredBeforeSubscribe(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{cnx: cnx}
	pc := newGrabConnTestConsumer(cnx, rpc)

	err := pc.grabConn(assignedBrokerTarget{})
	assert.NoError(t, err)

	// Drain the connectedCh goroutine spawned on success to assert it fires
	// and avoid relying solely on the channel's buffer capacity.
	<-pc.connectedCh

	assert.True(t, rpc.handlerRegisteredDuringRPC.Load(),
		"AddConsumeHandler must be called before the subscribe RPC is sent")
}

// TestGrabConn_HandlerRemovedOnSubscribeFailure verifies that when the
// subscribe RPC fails, the pre-registered consumer handler is removed from
// the connection so it does not leak.
func TestGrabConn_HandlerRemovedOnSubscribeFailure(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{
		cnx:          cnx,
		subscribeErr: fmt.Errorf("broker rejected subscribe"),
	}
	pc := newGrabConnTestConsumer(cnx, rpc)

	err := pc.grabConn(assignedBrokerTarget{})
	assert.Error(t, err)

	assert.True(t, cnx.handlerRemoved.Load(),
		"DeleteConsumeHandler must be called when subscribe fails")
}

// TestGrabConn_HandlerRemovedOnSubscribeTimeout verifies cleanup on timeout
// and that the close command is sent on the same connection (not a potentially
// different one from the pool).
func TestGrabConn_HandlerRemovedOnSubscribeTimeout(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{
		cnx:          cnx,
		subscribeErr: internal.ErrRequestTimeOut,
	}
	pc := newGrabConnTestConsumer(cnx, rpc)

	err := pc.grabConn(assignedBrokerTarget{})
	assert.ErrorIs(t, err, internal.ErrRequestTimeOut)

	assert.True(t, cnx.handlerRemoved.Load(),
		"DeleteConsumeHandler must be called on timeout")
	assert.True(t, rpc.closeSentOnCnx.Load(),
		"CloseConsumer must be sent via RequestOnCnx on the same connection")
}

// TestGrabConn_ConnResetOnFirstCallFailure verifies that when grabConn fails
// on the very first call (no prior connection), pc.conn is reset to nil rather
// than left pointing at the stale connection on which subscribe failed.
func TestGrabConn_ConnResetOnFirstCallFailure(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{
		cnx:          cnx,
		subscribeErr: fmt.Errorf("broker rejected subscribe"),
	}
	pc := newGrabConnTestConsumerNoConn(cnx, rpc)

	err := pc.grabConn(assignedBrokerTarget{})
	assert.Error(t, err)

	assert.Nil(t, pc.conn.Load(),
		"pc.conn must be reset to nil on first-call failure, not left pointing at the stale connection")
}

// TestGrabConn_BrokerFrameDuringSubscribe simulates the exact race: the broker
// sends a frame (e.g. ActiveConsumerChange) while the subscribe RPC is still
// in flight. Because the handler is registered before the RPC, the frame
// must be delivered to the consumer — not dropped.
func TestGrabConn_BrokerFrameDuringSubscribe(t *testing.T) {
	cnx := newSpyConnection()
	var consumerReceivedChange atomic.Bool

	rpc := &grabConnSpyRPCClient{
		cnx: cnx,
		duringSubscribe: func() {
			// Simulate the broker's read goroutine delivering a frame
			// while the subscribe RPC is in flight.
			if handler, ok := cnx.handler.Load().(*partitionConsumer); ok && handler != nil {
				handler.ActiveConsumerChanged(true)
				consumerReceivedChange.Store(true)
			}
		},
	}
	pc := newGrabConnTestConsumer(cnx, rpc)

	err := pc.grabConn(assignedBrokerTarget{})
	assert.NoError(t, err)

	// Drain the connectedCh goroutine spawned on success.
	<-pc.connectedCh

	assert.True(t, consumerReceivedChange.Load(),
		"Frames sent by the broker during the subscribe RPC must reach the consumer handler")
}

// TestGrabConn_MessageReceivedDuringSubscribe_NilConn verifies that when the
// broker delivers a MESSAGE frame while the subscribe RPC is in flight, the
// consumer does not panic due to a nil connection. This is a regression test:
// registering the handler before calling _setConn means MessageReceived ->
// discardCorruptedMessage -> _getConn() dereferences nil.
func TestGrabConn_MessageReceivedDuringSubscribe_NilConn(t *testing.T) {
	cnx := newSpyConnection()

	rpc := &grabConnSpyRPCClient{
		cnx: cnx,
		duringSubscribe: func() {
			handler, ok := cnx.handler.Load().(*partitionConsumer)
			if !ok || handler == nil {
				return
			}
			// Deliver an empty (invalid) message frame. ReadBrokerMetadata
			// will fail, causing discardCorruptedMessage which calls
			// pc._getConn(). If conn is nil this panics.
			msgID := &pb.MessageIdData{
				LedgerId: proto.Uint64(1),
				EntryId:  proto.Uint64(1),
			}
			cmd := &pb.CommandMessage{MessageId: msgID}
			// 4 bytes: ReadBrokerMetadata reads 2 bytes for magic number (won't
			// match broker metadata magic → returns nil, nil), then
			// ReadMessageMetadata fails → discardCorruptedMessage → _getConn()
			// panics if conn is nil.
			buf := internal.NewBuffer(4)
			buf.Write([]byte{0x00, 0x00, 0x00, 0x00})
			_ = handler.MessageReceived(cmd, buf)
		},
	}
	// Build consumer WITHOUT pre-setting _setConn to simulate the real
	// first-call path where conn is nil before grabConn completes.
	pc := newGrabConnTestConsumerNoConn(cnx, rpc)

	// This must not panic.
	assert.NotPanics(t, func() {
		_ = pc.grabConn(assignedBrokerTarget{})
	})
}

// TestGrabConn_GetConnectionFailure verifies that grabConn returns the error
// from GetConnection without registering a handler or sending an RPC.
func TestGrabConn_GetConnectionFailure(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{cnx: cnx}
	pc := newGrabConnTestConsumer(cnx, rpc)

	// Override the pool to return an error
	pc.client.cnxPool = &grabConnMockPool{err: fmt.Errorf("connection refused")}

	err := pc.grabConn(assignedBrokerTarget{})
	assert.ErrorContains(t, err, "connection refused")

	assert.False(t, cnx.handlerRegistered.Load(),
		"AddConsumeHandler must not be called when GetConnection fails")
}

// TestGrabConn_AddConsumeHandlerFailure verifies that grabConn returns the
// error from AddConsumeHandler without sending a subscribe RPC.
func TestGrabConn_AddConsumeHandlerFailure(t *testing.T) {
	cnx := newSpyConnection()
	cnx.addHandlerErr = fmt.Errorf("connection closed")
	rpc := &grabConnSpyRPCClient{cnx: cnx}
	pc := newGrabConnTestConsumer(cnx, rpc)

	err := pc.grabConn(assignedBrokerTarget{})
	assert.ErrorContains(t, err, "connection closed")

	assert.False(t, rpc.handlerRegisteredDuringRPC.Load(),
		"Subscribe RPC must not be sent when AddConsumeHandler fails")
}

// TestGrabConn_ConnResetOnAddHandlerFailure verifies that when AddConsumeHandler
// fails on the first call (no prior connection), pc.conn is reset to nil.
func TestGrabConn_ConnResetOnAddHandlerFailure(t *testing.T) {
	cnx := newSpyConnection()
	cnx.addHandlerErr = fmt.Errorf("connection closed")
	rpc := &grabConnSpyRPCClient{cnx: cnx}
	pc := newGrabConnTestConsumerNoConn(cnx, rpc)

	err := pc.grabConn(assignedBrokerTarget{})
	assert.ErrorContains(t, err, "connection closed")

	assert.Nil(t, pc.conn.Load(),
		"pc.conn must be reset to nil on first-call AddConsumeHandler failure")
}

func TestUnsubscribeReleasesPartitionConsumer(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{cnx: cnx}
	pc := newGrabConnTestConsumer(cnx, rpc)
	pc.eventsCh = make(chan interface{}, 10)
	pc.closeCh = make(chan struct{})
	pc.ctx, pc.cancelFunc = context.WithCancel(context.Background())
	pc.ackGroupingTracker = newAckGroupingTracker(nil,
		func(id MessageID) { pc.sendIndividualAck(id) },
		func(id MessageID) { pc.sendCumulativeAck(id) },
		func(ids []*pb.MessageIdData) { pc.eventsCh <- &ackListRequest{msgIDs: ids} })
	pc.chunkedMsgCtxMap = newChunkedMsgCtxMap(1, pc)
	pc.setConsumerState(consumerReady)

	loopExited := make(chan struct{})
	go func() {
		pc.runEventsLoop()
		close(loopExited)
	}()

	assert.NoError(t, pc.unsubscribe(false))
	assert.Equal(t, consumerState(consumerClosed), pc.getConsumerState())
	assert.True(t, cnx.handlerRemoved.Load())
	assert.Error(t, pc.ctx.Err())
	assert.False(t, rpc.closeSentOnCnx.Load(), "the broker already dropped the unsubscribed consumer")

	select {
	case <-pc.closeCh:
	default:
		t.Fatal("closeCh not closed after a successful unsubscribe")
	}
	select {
	case <-loopExited:
	case <-time.After(5 * time.Second):
		t.Fatal("events loop still running after a successful unsubscribe")
	}

	// Close after Unsubscribe is a no-op and must not block on the exited events loop.
	pc.Close()
}

// --- Helpers

// newGrabConnTestConsumer builds a minimal partitionConsumer wired to the
// given spy connection and RPC client, suitable for testing grabConn.
func newGrabConnTestConsumer(cnx *spyConnection, rpc *grabConnSpyRPCClient) *partitionConsumer {
	brokerURL, _ := url.Parse("pulsar://localhost:6650")
	if rpc.lookupResult == nil {
		rpc.lookupResult = &internal.LookupResult{
			LogicalAddr:  brokerURL,
			PhysicalAddr: brokerURL,
		}
	}
	pool := &grabConnMockPool{cnx: cnx}

	c := &client{
		cnxPool:   pool,
		rpcClient: rpc,
		log:       log.DefaultNopLogger(),
	}

	pc := &partitionConsumer{
		client:               c,
		topic:                "persistent://public/default/test",
		options:              &partitionConsumerOpts{subscription: "sub"},
		log:                  log.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		connectedCh:          make(chan uint64, 1),
		flowWakeCh:           make(chan struct{}, 1),
		metrics:              newTestMetrics(),
	}
	// Required: lookupTopic calls _getConn().IsProxied() when assignedBrokerURL != "".
	// grabConn will overwrite this with the same connection after a successful subscribe.
	pc._setConn(cnx)
	// availablePermits is NOT initialised here because the success path and
	// simple error paths don't touch it. Only newGrabConnTestConsumerNoConn
	// sets it — the MessageReceived path (discardCorruptedMessage) calls
	// availablePermits.inc() which would panic on a nil receiver.
	return pc
}

// newGrabConnTestConsumerNoConn is like newGrabConnTestConsumer but does NOT
// pre-set _setConn, simulating the real first-call path where conn is nil.
// Only use with grabConn("") since a non-empty assignedBrokerURL would call
// _getConn().IsProxied() in lookupTopic and panic.
func newGrabConnTestConsumerNoConn(cnx *spyConnection, rpc *grabConnSpyRPCClient) *partitionConsumer {
	brokerURL, _ := url.Parse("pulsar://localhost:6650")
	if rpc.lookupResult == nil {
		rpc.lookupResult = &internal.LookupResult{
			LogicalAddr:  brokerURL,
			PhysicalAddr: brokerURL,
		}
	}
	pool := &grabConnMockPool{cnx: cnx}

	c := &client{
		cnxPool:   pool,
		rpcClient: rpc,
		log:       log.DefaultNopLogger(),
	}

	pc := &partitionConsumer{
		client:               c,
		topic:                "persistent://public/default/test",
		options:              &partitionConsumerOpts{subscription: "sub"},
		log:                  log.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		connectedCh:          make(chan uint64, 1),
		flowWakeCh:           make(chan struct{}, 1),
		metrics:              newTestMetrics(),
	}
	pc.availablePermits = &availablePermits{pc: pc}
	return pc
}

// spyConnection tracks AddConsumeHandler / DeleteConsumeHandler calls and
// stores the registered handler so tests can deliver frames through it.
type spyConnection struct {
	dummyConnection
	handlerRegistered atomic.Bool
	handlerRemoved    atomic.Bool
	handler           atomic.Value // stores *partitionConsumer
	addHandlerErr     error        // when set, AddConsumeHandler returns this error
}

func newSpyConnection() *spyConnection {
	return &spyConnection{}
}

func (s *spyConnection) AddConsumeHandler(_ uint64, h internal.ConsumerHandler) error {
	if s.addHandlerErr != nil {
		return s.addHandlerErr
	}
	s.handlerRegistered.Store(true)
	// Store as *partitionConsumer so all stores use the same concrete type
	// (atomic.Value panics if you mix concrete types across stores).
	s.handler.Store(h.(*partitionConsumer))
	return nil
}

func (s *spyConnection) DeleteConsumeHandler(_ uint64) {
	s.handlerRemoved.Store(true)
	var h *partitionConsumer
	s.handler.Store(h)
}

// grabConnSpyRPCClient records the ordering of AddConsumeHandler relative to
// the subscribe RPC, and optionally injects errors or mid-RPC callbacks.
type grabConnSpyRPCClient struct {
	internal.RPCClient
	cnx          *spyConnection
	lookupResult *internal.LookupResult

	// handlerRegisteredDuringRPC is true if AddConsumeHandler was called
	// before the subscribe RPC executed.
	handlerRegisteredDuringRPC atomic.Bool

	// subscribeErr, when set, makes the subscribe RPC return this error.
	subscribeErr error

	// duringSubscribe, when set, is called inside the subscribe RPC to
	// simulate broker frames arriving while the RPC is in flight.
	duringSubscribe func()

	// closeSentOnCnx is true if a CLOSE_CONSUMER was sent via RequestOnCnx
	// (as opposed to RequestWithCnxKeySuffix which could pick a different connection).
	closeSentOnCnx atomic.Bool

	flowMu sync.Mutex
	flows  []uint32
}

func (r *grabConnSpyRPCClient) NewRequestID() uint64 { return 1 }

func (r *grabConnSpyRPCClient) NewConsumerID() uint64 { return 1 }

func (r *grabConnSpyRPCClient) RequestOnCnxNoWait(_ context.Context, _ internal.Connection,
	cmdType pb.BaseCommand_Type, cmd proto.Message) error {
	if cmdType == pb.BaseCommand_FLOW {
		r.flowMu.Lock()
		r.flows = append(r.flows, cmd.(*pb.CommandFlow).GetMessagePermits())
		r.flowMu.Unlock()
	}
	return nil
}

func (r *grabConnSpyRPCClient) flowPermits() []uint32 {
	r.flowMu.Lock()
	defer r.flowMu.Unlock()
	return append([]uint32(nil), r.flows...)
}

func (r *grabConnSpyRPCClient) RequestOnCnx(_ context.Context, _ internal.Connection, _ uint64,
	cmdType pb.BaseCommand_Type, _ proto.Message) (*internal.RPCResult, error) {

	switch cmdType {
	case pb.BaseCommand_CLOSE_CONSUMER:
		r.closeSentOnCnx.Store(true)
		return nil, nil
	case pb.BaseCommand_UNSUBSCRIBE:
		return &internal.RPCResult{}, nil
	case pb.BaseCommand_SUBSCRIBE:
		// handled below
	default:
		panic(fmt.Sprintf("grabConnSpyRPCClient: unexpected command type %v", cmdType))
	}

	r.handlerRegisteredDuringRPC.Store(r.cnx.handlerRegistered.Load())

	if r.duringSubscribe != nil {
		r.duringSubscribe()
	}

	if r.subscribeErr != nil {
		return nil, r.subscribeErr
	}

	successType := pb.BaseCommand_SUCCESS
	return &internal.RPCResult{
		Response: &pb.BaseCommand{Type: &successType},
		Cnx:      r.cnx,
	}, nil
}

func (r *grabConnSpyRPCClient) LookupService(_ string) (internal.LookupService, error) {
	return &grabConnMockLookup{result: r.lookupResult}, nil
}

type grabConnMockLookup struct {
	internal.LookupService
	result *internal.LookupResult
}

func (m *grabConnMockLookup) Lookup(_ string) (*internal.LookupResult, error) {
	return m.result, nil
}

type grabConnMockPool struct {
	internal.ConnectionPool
	cnx internal.Connection
	err error
}

func (m *grabConnMockPool) GetConnection(_ *url.URL, _ *url.URL, _ int32) (internal.Connection, error) {
	if m.err != nil {
		return nil, m.err
	}
	return m.cnx, nil
}

func (m *grabConnMockPool) GenerateRoundRobinIndex() int32 { return 0 }

func TestMessageSequenceIDFromMetadata(t *testing.T) {
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	metaBytes, err := proto.Marshal(&pb.MessageMetadata{
		ProducerName: proto.String("p"),
		SequenceId:   proto.Uint64(42),
		PublishTime:  proto.Uint64(1),
	})
	require.NoError(t, err)
	// [MAGIC][CHECKSUM][METADATA_SIZE][METADATA][PAYLOAD]
	body := binary.BigEndian.AppendUint32(nil, uint32(len(metaBytes)))
	body = append(body, metaBytes...)
	body = append(body, []byte("hello")...)
	frame := binary.BigEndian.AppendUint16(nil, 0x0e01)
	frame = binary.BigEndian.AppendUint32(frame, internal.Crc32cCheckSum(body))
	frame = append(frame, body...)

	cmd := &pb.CommandMessage{
		MessageId: &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(1)},
	}
	require.NoError(t, pc.MessageReceived(cmd, internal.NewBufferWrapper(frame)))

	messages := <-pc.queueCh
	require.Len(t, messages, 1)
	seq, ok := v5bridge.MessageSequenceID(messages[0])
	assert.True(t, ok)
	assert.Equal(t, int64(42), seq)
}

// keyFlagFrame builds an entry of one unbatched message, from its metadata and a payload.
func keyFlagFrame(t *testing.T, meta *pb.MessageMetadata) []byte {
	t.Helper()
	metaBytes, err := proto.Marshal(meta)
	require.NoError(t, err)
	body := binary.BigEndian.AppendUint32(nil, uint32(len(metaBytes)))
	body = append(body, metaBytes...)
	body = append(body, "hello"...)
	frame := binary.BigEndian.AppendUint16(nil, 0x0e01) // the crc32c magic number
	frame = binary.BigEndian.AppendUint32(frame, internal.Crc32cCheckSum(body))
	return append(frame, body...)
}

// TestPartitionConsumerKeepsKeyB64Flag verifies that the partition consumer keeps the
// partition_key_b64_encoded flag of the metadata of an unbatched message, and of each single message
// of a batch, and that it is unset when the metadata does not carry it.
func TestPartitionConsumerKeepsKeyB64Flag(t *testing.T) {
	newConsumer := func() *partitionConsumer {
		pc := &partitionConsumer{
			queueCh:              make(chan []*message, 1),
			eventsCh:             make(chan interface{}, 1),
			compressionProviders: sync.Map{},
			options:              &partitionConsumerOpts{},
			metrics:              newTestMetrics(),
			decryptor:            crypto.NewNoopDecryptor(),
		}
		pc._setConn(dummyConnection{})
		pc.availablePermits = &availablePermits{pc: pc}
		pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
			func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)
		return pc
	}
	cmd := &pb.CommandMessage{
		MessageId: &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(1)},
	}
	base := func() *pb.MessageMetadata {
		return &pb.MessageMetadata{ProducerName: proto.String("p"), SequenceId: proto.Uint64(0),
			PublishTime: proto.Uint64(1), PartitionKey: proto.String("AQI=")}
	}

	for _, flagged := range []bool{true, false} {
		meta := base()
		if flagged {
			meta.PartitionKeyB64Encoded = proto.Bool(true)
		}
		pc := newConsumer()
		require.NoError(t, pc.MessageReceived(cmd, internal.NewBufferWrapper(keyFlagFrame(t, meta))))
		messages := <-pc.queueCh
		require.Len(t, messages, 1)
		assert.Equal(t, flagged, messages[0].keyB64Encoded, "unbatched, flagged=%v", flagged)
	}

	// a batch of two messages: the first flagged, the second not
	meta := base()
	meta.NumMessagesInBatch = proto.Int32(2)
	metaBytes, err := proto.Marshal(meta)
	require.NoError(t, err)
	body := binary.BigEndian.AppendUint32(nil, uint32(len(metaBytes)))
	body = append(body, metaBytes...)
	for _, flagged := range []bool{true, false} {
		single := &pb.SingleMessageMetadata{PayloadSize: proto.Int32(2), PartitionKey: proto.String("AQI=")}
		if flagged {
			single.PartitionKeyB64Encoded = proto.Bool(true)
		}
		singleBytes, err := proto.Marshal(single)
		require.NoError(t, err)
		body = binary.BigEndian.AppendUint32(body, uint32(len(singleBytes)))
		body = append(body, singleBytes...)
		body = append(body, "m0"...)
	}
	frame := binary.BigEndian.AppendUint16(nil, 0x0e01)
	frame = binary.BigEndian.AppendUint32(frame, internal.Crc32cCheckSum(body))
	frame = append(frame, body...)

	pc := newConsumer()
	require.NoError(t, pc.MessageReceived(cmd, internal.NewBufferWrapper(frame)))
	messages := <-pc.queueCh
	require.Len(t, messages, 2)
	assert.True(t, messages[0].keyB64Encoded)
	assert.False(t, messages[1].keyB64Encoded)
}

func TestMessageSequenceIDForeignValue(t *testing.T) {
	seq, ok := v5bridge.MessageSequenceID("x")
	assert.False(t, ok)
	assert.Equal(t, int64(0), seq)
}

type closeRecordingConnection struct {
	dummyConnection
	closedRequests []uint64
}

func (c *closeRecordingConnection) CloseRequest(requestID uint64, _ error) {
	c.closedRequests = append(c.closedRequests, requestID)
}

func TestConnectionClosedCancelsInflightAckOnBrokerClose(t *testing.T) {
	cnx := &closeRecordingConnection{}
	pc := &partitionConsumer{
		client:          &client{},
		log:             log.DefaultNopLogger(),
		connectClosedCh: make(chan *connectionClosed, 1),
	}
	pc.inflightAck.Store(&inflightAckRequest{requestID: 42, cnx: cnx})

	pc.ConnectionClosed(cnx, &pb.CommandCloseConsumer{})

	assert.Equal(t, []uint64{42}, cnx.closedRequests)
	select {
	case <-pc.connectClosedCh:
	default:
		t.Fatal("reconnect was not requested")
	}
}

func TestConnectionClosedKeepsInflightAckOnConnectionFailure(t *testing.T) {
	cnx := &closeRecordingConnection{}
	pc := &partitionConsumer{
		log:             log.DefaultNopLogger(),
		connectClosedCh: make(chan *connectionClosed, 1),
	}
	pc.inflightAck.Store(&inflightAckRequest{requestID: 42, cnx: cnx})

	pc.ConnectionClosed(cnx, nil)

	assert.Empty(t, cnx.closedRequests)
	select {
	case <-pc.connectClosedCh:
	default:
		t.Fatal("reconnect was not requested")
	}
}

func TestConnectionClosedSkipsInflightAckFromOtherConnection(t *testing.T) {
	cnx := &closeRecordingConnection{}
	other := &closeRecordingConnection{}
	pc := &partitionConsumer{
		client:          &client{},
		log:             log.DefaultNopLogger(),
		connectClosedCh: make(chan *connectionClosed, 1),
	}
	pc.inflightAck.Store(&inflightAckRequest{requestID: 42, cnx: other})

	pc.ConnectionClosed(cnx, &pb.CommandCloseConsumer{})

	assert.Empty(t, cnx.closedRequests)
	select {
	case <-pc.connectClosedCh:
	default:
		t.Fatal("reconnect was not requested")
	}
}

func TestConnectionClosedMarksConnForAckOnlyOnBrokerClose(t *testing.T) {
	brokerClosed := &closeRecordingConnection{}
	connectionFailed := &closeRecordingConnection{}
	pc := &partitionConsumer{
		client:          &client{},
		log:             log.DefaultNopLogger(),
		connectClosedCh: make(chan *connectionClosed, 4),
	}

	pc.ConnectionClosed(brokerClosed, &pb.CommandCloseConsumer{})
	pc.ConnectionClosed(connectionFailed, nil)

	assert.True(t, pc.connClosedForAck(brokerClosed))
	assert.False(t, pc.connClosedForAck(connectionFailed))
}

func TestInternalAckFailsFastOnClosedConsumerConnection(t *testing.T) {
	cnx := &closeRecordingConnection{}
	var iconn internal.Connection = cnx
	pc := &partitionConsumer{
		client:  &client{rpcClient: stubRPCClient{}},
		log:     log.DefaultNopLogger(),
		options: &partitionConsumerOpts{ackWithResponse: true},
	}
	pc.conn.Store(&iconn)
	pc.markConnClosedForAck(cnx)

	req := &ackRequest{
		doneCh:  make(chan struct{}),
		msgID:   trackingMessageID{messageID: &messageID{}},
		ackType: individualAck,
	}
	pc.internalAck(req)

	assert.ErrorIs(t, req.err, errAckConsumerClosed)
	assert.Empty(t, cnx.closedRequests)
	<-req.doneCh
}

func TestInternalAckListFailsFastOnClosedConsumerConnection(t *testing.T) {
	cnx := &closeRecordingConnection{}
	var iconn internal.Connection = cnx
	pc := &partitionConsumer{
		client: &client{rpcClient: stubRPCClient{}},
		log:    log.DefaultNopLogger(),
	}
	pc.conn.Store(&iconn)
	pc.markConnClosedForAck(cnx)

	errCh := make(chan error, 1)
	pc.internalAckList(&ackListRequest{errCh: errCh})

	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, errAckConsumerClosed)
	default:
		t.Fatal("queued ack was not failed on the closed connection")
	}
	assert.Empty(t, cnx.closedRequests)
}

func TestClosedAckConnsTakeAndRestore(t *testing.T) {
	oldCnx := &closeRecordingConnection{}
	newCnx := &closeRecordingConnection{}
	pc := &partitionConsumer{}
	pc.markConnClosedForAck(oldCnx)
	pc.markConnClosedForAck(newCnx)
	assert.True(t, pc.connClosedForAck(oldCnx))
	assert.True(t, pc.connClosedForAck(newCnx))

	// The pool can hand back the connection the consumer was closed on, so
	// grabConn takes every marker before registering the new subscription.
	taken := pc.takeClosedAckConns()
	assert.Len(t, taken, 2)
	assert.False(t, pc.connClosedForAck(oldCnx))
	assert.False(t, pc.connClosedForAck(newCnx))

	// A CLOSE_CONSUMER processed for the new subscription after the handler
	// is registered must survive.
	pc.markConnClosedForAck(newCnx)

	// A failed attempt puts the taken markers back and keeps the new one.
	pc.restoreClosedAckConns(taken)
	assert.True(t, pc.connClosedForAck(oldCnx))
	assert.True(t, pc.connClosedForAck(newCnx))

	assert.Len(t, pc.takeClosedAckConns(), 2)
	assert.False(t, pc.connClosedForAck(oldCnx))
	assert.False(t, pc.connClosedForAck(newCnx))
}

type stubRPCClient struct {
	internal.RPCClient
}

func (stubRPCClient) NewRequestID() uint64 { return 1 }

func TestInternalAckWithTxnFailsFastOnClosedConsumerConnection(t *testing.T) {
	cnx := &closeRecordingConnection{}
	var iconn internal.Connection = cnx
	pc := &partitionConsumer{
		client:  &client{rpcClient: stubRPCClient{}},
		log:     log.DefaultNopLogger(),
		options: &partitionConsumerOpts{topic: "t", subscription: "s"},
	}
	pc.conn.Store(&iconn)
	pc.markConnClosedForAck(cnx)

	txn := &transaction{
		registerAckSubscriptions: map[subscription]bool{
			{topic: "t", subscription: "s"}: true,
		},
		opsFlow:   make(chan bool, 1),
		opTimeout: time.Second,
	}
	txn.state.Store(int32(TxnOpen))
	txn.opsFlow <- true

	req := &ackWithTxnRequest{
		doneCh:      make(chan struct{}),
		msgID:       trackingMessageID{messageID: &messageID{}},
		Transaction: txn,
	}
	pc.internalAckWithTxn(req)

	assert.ErrorIs(t, req.err, errAckConsumerClosed)
	assert.Empty(t, cnx.closedRequests)
	assert.Zero(t, txn.opsCount.Load())
	assert.Equal(t, int32(TxnError), txn.state.Load())
	<-req.doneCh
}

func TestShrinkReceiverQueueSizeBalanceIsPermitDebt(t *testing.T) {
	pc := newPermitRegressionConsumer(&flowCapturingRPCClient{})
	pc.currentQueueSize.Store(2)
	pc.availablePermits.permits.Store(0)

	pc.shrinkReceiverQueueSize()

	assert.Equal(t, int32(1), pc.currentQueueSize.Load())
	// Shrinking 2 -> 1 takes back a permit that the broker may already hold.
	// A negative balance is debt, not an underflow bug, and must not be clamped.
	assert.Equal(t, int32(-1), pc.availablePermits.get())
}

func TestShrinkReceiverQueueSizeDebtIsRepaidByConsumption(t *testing.T) {
	rpc := &flowCapturingRPCClient{}
	pc := newPermitRegressionConsumer(rpc)
	pc.currentQueueSize.Store(2)
	pc.availablePermits.permits.Store(0)

	pc.shrinkReceiverQueueSize()
	assert.Equal(t, int32(-1), pc.availablePermits.get())

	// Both messages granted for the old capacity can still be in flight.
	// Consuming the first pays the debt and leaves a zero balance, which is
	// below the flow threshold for a queue of one.
	pc.availablePermits.inc()
	assert.Equal(t, int32(0), pc.availablePermits.get())
	pc.drainFlowQueue()
	assert.Empty(t, rpc.flowPermits())
	assert.Equal(t, int32(1), pc.currentQueueSize.Load())

	// Consuming the second repays the remaining capacity and resumes flow.
	pc.availablePermits.inc()
	assert.Equal(t, int32(0), pc.availablePermits.get())
	pc.drainFlowQueue()
	assert.Equal(t, []uint32{1}, rpc.flowPermits())
}

func TestResizeDoesNotAdjustPermitsWhenCASFails(t *testing.T) {
	rpc := &flowCapturingRPCClient{}
	pc := newPermitRegressionConsumer(rpc)
	pc.currentQueueSize.Store(4)
	pc.availablePermits.permits.Store(3)

	// Another resize already moved the queue before this stale resize runs.
	require.True(t, pc.currentQueueSize.CompareAndSwap(4, 8))
	assert.False(t, pc.resizeCurrentQueueSize(4, 2))

	assert.Equal(t, int32(8), pc.currentQueueSize.Load())
	assert.Equal(t, int32(3), pc.availablePermits.get())
	assert.Empty(t, rpc.flowPermits())
}

func TestShrinkDuringReconnectIsFoldedIntoInitialPermits(t *testing.T) {
	rpc := &flowCapturingRPCClient{}
	pc := newPermitRegressionConsumer(rpc)
	pc.currentQueueSize.Store(2)
	pc.availablePermits.permits.Store(0)
	pc.invalidateAvailablePermits()

	// The shrink wins while the reconnect has reset the permit balance but has
	// not granted the new window yet. It must resize the queue without booking
	// debt against the previous window.
	pc.shrinkReceiverQueueSize()
	assert.Equal(t, int32(1), pc.currentQueueSize.Load())
	assert.Equal(t, int32(0), pc.availablePermits.get())

	gen := pc.connectGen.Load()
	pc.initializeAvailablePermits(gen)
	pc.drainFlowQueue()
	assert.Equal(t, int32(0), pc.availablePermits.get())
	assert.Equal(t, []uint32{1}, rpc.flowPermits())

	// Consuming the newly granted permit must resume flow instead of paying
	// phantom debt carried over from the previous capacity.
	pc.availablePermits.inc()
	pc.drainFlowQueue()
	assert.Equal(t, []uint32{1, 1}, rpc.flowPermits())
}

func TestPermitWritesDuringConnectionTransitionDoNotFlow(t *testing.T) {
	rpc := &flowCapturingRPCClient{}
	pc := newPermitRegressionConsumer(rpc)
	pc.currentQueueSize.Store(4)
	pc.availablePermits.permits.Store(10)

	// Simulate ConnectionClosed / _setConn(newCnx): the old broker window is
	// gone until the dispatcher grants the new one.
	pc.invalidateAvailablePermits()
	assert.False(t, pc.permitsInitialized)
	assert.Equal(t, int32(0), pc.availablePermits.get())

	pc.scaleReceiverQueueHint.Store(true)
	pc.expectMoreIncomingMessages()
	assert.Equal(t, int32(8), pc.currentQueueSize.Load())
	assert.Equal(t, int32(0), pc.availablePermits.get())

	pc.shrinkReceiverQueueSize()
	assert.Equal(t, int32(4), pc.currentQueueSize.Load())
	assert.Equal(t, int32(0), pc.availablePermits.get())

	// Old-window message consumption, skipped messages, and resume all have to
	// stay off the new connection until the initial window is granted.
	pc.availablePermits.inc()
	pc.availablePermits.add(5)
	pc.availablePermits.flush()
	pc.drainFlowQueue()
	assert.Equal(t, int32(0), pc.availablePermits.get())
	assert.Empty(t, rpc.flowPermits())

	pc.initializeAvailablePermits(pc.connectGen.Load())
	pc.drainFlowQueue()
	assert.True(t, pc.permitsInitialized)
	assert.Equal(t, int32(0), pc.availablePermits.get())
	assert.Equal(t, []uint32{4}, rpc.flowPermits())
}

func TestResizesApplyWhileInitialGrantIsInFlight(t *testing.T) {
	rpc := newBlockingFlowRPCClient()
	pc := newPermitRegressionConsumer(rpc)
	pc.currentQueueSize.Store(4)
	pc.availablePermits.permits.Store(100)

	pc.invalidateAvailablePermits()
	pc.initializeAvailablePermits(pc.connectGen.Load())

	// The flow sender owns the blocking enqueue; run it off the test goroutine.
	sent := make(chan struct{})
	go func() {
		pc.drainFlowQueue()
		close(sent)
	}()

	select {
	case permits := <-rpc.entered:
		assert.Equal(t, uint32(4), permits)
	case <-time.After(2 * time.Second):
		t.Fatal("initial FLOW was not sent")
	}
	// The old balance is discarded while the initial grant is in flight.
	assert.Equal(t, int32(0), pc.availablePermits.get())

	// Resizes must not wait for the blocked FLOW enqueue: they only queue grants.
	var resizes sync.WaitGroup
	resizes.Add(2)
	start := make(chan struct{})
	go func() {
		defer resizes.Done()
		<-start
		pc.resizeCurrentQueueSize(4, 2)
	}()
	go func() {
		defer resizes.Done()
		<-start
		pc.resizeCurrentQueueSize(4, 8)
	}()
	close(start)
	resizes.Wait()

	// Release the initial grant. Exactly one resize can win the CAS from the
	// shared old size of 4.
	close(rpc.release)
	<-sent

	flows := rpc.flowPermits()
	require.NotEmpty(t, flows)
	assert.Equal(t, uint32(4), flows[0])
	assert.NotContains(t, flows, uint32(100), "old-window balance must not be flushed")

	switch pc.currentQueueSize.Load() {
	case 2:
		assert.Equal(t, int32(-2), pc.availablePermits.get())
		assert.Equal(t, []uint32{4}, flows)
	case 8:
		assert.Equal(t, int32(0), pc.availablePermits.get())
		assert.Equal(t, []uint32{4, 4}, flows)
	default:
		t.Fatalf("unexpected receiver queue size: %d", pc.currentQueueSize.Load())
	}
}

// TestBlockedFlowEnqueueDoesNotBlockConnectionClosed reproduces the reader
// stall: the connection's outgoing queue is full, so the flow sender is parked
// inside the FLOW enqueue. The close callback must still return promptly.
func TestBlockedFlowEnqueueDoesNotBlockConnectionClosed(t *testing.T) {
	rpc := newBlockingFlowRPCClient()
	pc := newPermitRegressionConsumer(rpc)
	pc.currentQueueSize.Store(2)
	pc.availablePermits.permits.Store(1)

	senderDone := make(chan struct{})
	go func() {
		pc.flowSender()
		close(senderDone)
	}()

	// This brings the balance to 2, at the threshold for a queue of 2, so it
	// queues a grant.
	pc.availablePermits.inc()
	select {
	case permits := <-rpc.entered:
		assert.Equal(t, uint32(2), permits)
	case <-time.After(2 * time.Second):
		t.Fatal("FLOW was not sent")
	}

	// Simulate CLOSE_CONSUMER arriving on the shared connection-reader goroutine
	// while the enqueue is still blocked.
	closed := make(chan struct{})
	go func() {
		pc.ConnectionClosed(dummyConnection{}, nil)
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("ConnectionClosed waited for a blocked FLOW enqueue")
	}

	close(rpc.release)
	close(pc.closeCh)
	select {
	case <-senderDone:
	case <-time.After(2 * time.Second):
		t.Fatal("flow sender did not exit")
	}
}

// TestConsumerCloseReleasesBlockedFlowEnqueue verifies that a FLOW enqueue
// parked behind connection backpressure is released by the consumer context.
func TestConsumerCloseReleasesBlockedFlowEnqueue(t *testing.T) {
	rpc := newBlockingFlowRPCClient()
	pc := newPermitRegressionConsumer(rpc)
	pc.currentQueueSize.Store(2)
	pc.availablePermits.permits.Store(1)
	ctx, cancel := context.WithCancel(context.Background())
	pc.ctx = ctx
	defer cancel()

	senderDone := make(chan struct{})
	go func() {
		pc.flowSender()
		close(senderDone)
	}()

	// This brings the balance to 2, at the threshold for a queue of 2, so it
	// queues a grant.
	pc.availablePermits.inc()
	select {
	case permits := <-rpc.entered:
		assert.Equal(t, uint32(2), permits)
	case <-time.After(2 * time.Second):
		t.Fatal("FLOW was not sent")
	}

	// Closing the consumer cancels its context and must release the enqueue that
	// is parked behind the connection. Do not release the fake explicitly: the
	// cancelled context must be the only way out, otherwise this test would pass
	// even if flowContext ignored pc.ctx.
	cancel()
	close(pc.closeCh)
	select {
	case <-senderDone:
	case <-time.After(2 * time.Second):
		t.Fatal("flow sender stayed blocked after the consumer context was cancelled")
	}
}

// TestDelayedConnectedNotificationDoesNotGrantSecondWindow covers two
// consecutive subscriptions that reuse the same pooled connection: the stale
// notification of the first attempt must not grant a second initial window.
func TestDelayedConnectedNotificationDoesNotGrantSecondWindow(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{cnx: cnx}
	pc := newGrabConnTestConsumer(cnx, rpc)
	pc.options.autoReceiverQueueSize = true
	pc.options.receiverQueueSize = 100
	pc.currentQueueSize.Store(2)
	pc.availablePermits = &availablePermits{pc: pc}
	pc.connectClosedCh = make(chan *connectionClosed, 1)

	// First subscription succeeds, but its notification is delayed.
	require.NoError(t, pc.grabConn(assignedBrokerTarget{}))
	firstGen := <-pc.connectedCh

	// The consumer drops and a second subscription takes over on the same
	// pooled connection.
	require.NoError(t, pc.grabConn(assignedBrokerTarget{}))
	secondGen := <-pc.connectedCh
	require.Greater(t, secondGen, firstGen)

	// The dispatcher handles the stale notification after the second
	// subscription is current: it must not grant another initial window.
	pc.initializeAvailablePermits(firstGen)
	pc.drainFlowQueue()
	assert.Empty(t, rpc.flowPermits())

	// Only the current notification initializes the window.
	pc.initializeAvailablePermits(secondGen)
	pc.drainFlowQueue()
	assert.Equal(t, []uint32{2}, rpc.flowPermits())
}

func newPermitRegressionConsumer(rpc internal.RPCClient) *partitionConsumer {
	c := &client{
		rpcClient: rpc,
		memLimit:  internal.NewMemoryLimitController(100*1024*1024, 0.95),
		log:       log.DefaultNopLogger(),
	}
	pc := &partitionConsumer{
		client: c,
		options: &partitionConsumerOpts{
			autoReceiverQueueSize: true,
			receiverQueueSize:     100,
		},
		log:                log.DefaultNopLogger(),
		permitsInitialized: true,
		connectedCh:        make(chan uint64, 1),
		connectClosedCh:    make(chan *connectionClosed, 1),
		closeCh:            make(chan struct{}),
		flowWakeCh:         make(chan struct{}, 1),
	}
	pc.availablePermits = &availablePermits{pc: pc}
	pc._setConn(dummyConnection{})
	return pc
}

type flowCapturingRPCClient struct {
	internal.RPCClient
	mu      sync.Mutex
	permits []uint32
}

func (r *flowCapturingRPCClient) RequestOnCnxNoWait(_ context.Context, _ internal.Connection,
	cmdType pb.BaseCommand_Type, cmd proto.Message,
) error {
	if cmdType == pb.BaseCommand_FLOW {
		r.mu.Lock()
		r.permits = append(r.permits, cmd.(*pb.CommandFlow).GetMessagePermits())
		r.mu.Unlock()
	}
	return nil
}

func (r *flowCapturingRPCClient) flowPermits() []uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint32(nil), r.permits...)
}

type blockingFlowRPCClient struct {
	internal.RPCClient
	entered chan uint32
	release chan struct{}
	mu      sync.Mutex
	permits []uint32
}

func newBlockingFlowRPCClient() *blockingFlowRPCClient {
	return &blockingFlowRPCClient{
		entered: make(chan uint32, 4),
		release: make(chan struct{}),
	}
}

func (r *blockingFlowRPCClient) RequestOnCnxNoWait(ctx context.Context, _ internal.Connection,
	cmdType pb.BaseCommand_Type, cmd proto.Message,
) error {
	if cmdType == pb.BaseCommand_FLOW {
		permits := cmd.(*pb.CommandFlow).GetMessagePermits()
		r.mu.Lock()
		r.permits = append(r.permits, permits)
		r.mu.Unlock()
		select {
		case r.entered <- permits:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-r.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (r *blockingFlowRPCClient) flowPermits() []uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint32(nil), r.permits...)
}

// ackRecordingRPCClient records the CommandAck that it is asked to send.
type ackRecordingRPCClient struct {
	stubRPCClient
	acks []*pb.CommandAck
}

func (r *ackRecordingRPCClient) RequestOnCnx(_ context.Context, _ internal.Connection, _ uint64,
	_ pb.BaseCommand_Type, message proto.Message) (*internal.RPCResult, error) {
	r.acks = append(r.acks, message.(*pb.CommandAck))
	return &internal.RPCResult{}, nil
}

func newCumulativeTxnAckHarness(subType SubscriptionType) (*partitionConsumer, *ackRecordingRPCClient, *transaction) {
	rpc := &ackRecordingRPCClient{}
	var iconn internal.Connection = &closeRecordingConnection{}
	pc := &partitionConsumer{
		client:   &client{rpcClient: rpc},
		log:      log.DefaultNopLogger(),
		options:  &partitionConsumerOpts{topic: "t", subscription: "s", subscriptionType: subType},
		metrics:  newTestMetrics(),
		eventsCh: make(chan interface{}, 1),
	}
	pc.conn.Store(&iconn)
	go func() {
		for ev := range pc.eventsCh {
			pc.internalAckWithTxn(ev.(*ackWithTxnRequest))
		}
	}()

	txn := &transaction{
		txnID: TxnID{MostSigBits: 3, LeastSigBits: 4},
		registerAckSubscriptions: map[subscription]bool{
			{topic: "t", subscription: "s"}: true,
		},
		opsFlow:   make(chan bool, 1),
		opTimeout: time.Second,
	}
	txn.state.Store(int32(TxnOpen))
	txn.opsFlow <- true
	return pc, rpc, txn
}

func TestAckIDCumulativeWithTxnSendsCumulativeAck(t *testing.T) {
	pc, rpc, txn := newCumulativeTxnAckHarness(Failover)
	defer close(pc.eventsCh)

	require.NoError(t, pc.ackIDCumulativeWithTxn(newTrackingMessageID(5, 6, 0, 0, 0, nil), txn))

	require.Len(t, rpc.acks, 1)
	ack := rpc.acks[0]
	assert.Equal(t, pb.CommandAck_Cumulative, ack.GetAckType())
	assert.Equal(t, uint64(3), ack.GetTxnidMostBits())
	assert.Equal(t, uint64(4), ack.GetTxnidLeastBits())
	require.Len(t, ack.GetMessageId(), 1)
	assert.Equal(t, uint64(5), ack.GetMessageId()[0].GetLedgerId())
	assert.Equal(t, uint64(6), ack.GetMessageId()[0].GetEntryId())
	assert.True(t, ack.RequestId != nil)
	assert.Zero(t, txn.opsCount.Load())
}

func TestAckIDCumulativeWithTxnRejectsSharedSubscriptions(t *testing.T) {
	for _, subType := range []SubscriptionType{Shared, KeyShared} {
		pc, rpc, txn := newCumulativeTxnAckHarness(subType)
		err := pc.ackIDCumulativeWithTxn(newTrackingMessageID(5, 6, 0, 0, 0, nil), txn)
		assert.ErrorIs(t, err, ErrInvalidAck)
		assert.Empty(t, rpc.acks)
		close(pc.eventsCh)
	}
}

// TestAckIDWithTxnExactAcksOwnIndexes covers the transactional acknowledgments of a V5 segment
// consumer on a batch: each carries the batch size and an ack set with only its own index cleared,
// or the indexes up to it when cumulative, and the ack tracker that the batch shares is left alone.
func TestAckIDWithTxnExactAcksOwnIndexes(t *testing.T) {
	pc, rpc, txn := newCumulativeTxnAckHarness(Failover)
	defer close(pc.eventsCh)
	pc.options.enableBatchIndexAck = true
	lastAck := func() *pb.MessageIdData {
		require.NotEmpty(t, rpc.acks)
		ack := rpc.acks[len(rpc.acks)-1]
		require.Len(t, ack.GetMessageId(), 1)
		return ack.GetMessageId()[0]
	}

	const all = int64(0b11111) // the ack set of a batch of 5 with nothing acknowledged
	tracker := newAckTracker(5, nil)
	for i := int32(0); i < 5; i++ {
		require.NoError(t, pc.ackIDWithTxnExact(newTrackingMessageID(5, 6, i, 0, 5, tracker), txn, false))
		assert.Equal(t, pb.CommandAck_Individual, rpc.acks[len(rpc.acks)-1].GetAckType())
		id := lastAck()
		assert.Equal(t, []int64{all &^ (1 << i)}, id.GetAckSet(), "only index %d is acknowledged", i)
		assert.EqualValues(t, 5, id.GetBatchSize())
	}
	assert.Equal(t, []int64{all}, tracker.toAckSet(), "the shared ack tracker is left alone")

	require.NoError(t, pc.ackIDWithTxnExact(newTrackingMessageID(5, 6, 2, 0, 5, tracker), txn, true))
	assert.Equal(t, pb.CommandAck_Cumulative, rpc.acks[len(rpc.acks)-1].GetAckType())
	assert.Equal(t, []int64{0b11000}, lastAck().GetAckSet(), "a cumulative ack covers the indexes up to its own")
	assert.EqualValues(t, 5, lastAck().GetBatchSize())

	require.NoError(t, pc.ackIDWithTxnExact(newTrackingMessageID(5, 6, 4, 0, 5, tracker), txn, true))
	assert.Empty(t, lastAck().GetAckSet(), "a cumulative ack of the last index covers the whole entry")
	assert.EqualValues(t, 5, lastAck().GetBatchSize())

	require.NoError(t, pc.ackIDWithTxnExact(newTrackingMessageID(7, 8, 0, 0, 1, newAckTracker(1, nil)), txn, false))
	assert.Empty(t, lastAck().GetAckSet(), "the ack of a batch of one covers the whole entry")
	assert.EqualValues(t, 1, lastAck().GetBatchSize())

	require.NoError(t, pc.ackIDWithTxnExact(newTrackingMessageID(9, 10, -1, 0, 0, nil), txn, false))
	assert.Empty(t, lastAck().GetAckSet(), "a message outside any batch is acknowledged by its entry")
	assert.Nil(t, lastAck().BatchSize)
	assert.Zero(t, txn.opsCount.Load())

	pc.options.subscriptionType = Shared
	err := pc.ackIDWithTxnExact(newTrackingMessageID(5, 6, 1, 0, 5, tracker), txn, true)
	assert.ErrorIs(t, err, ErrInvalidAck, "a shared subscription refuses a cumulative ack")
}
