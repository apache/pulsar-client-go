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
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/backoff"
	pulsarcrypto "github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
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
		dispatcherSeekingControlCh: make(chan bool, 1),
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
	pc.dispatcherSeekingControlCh <- true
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
				cnxPool:          pool,
				rpcClient:        rpc,
				log:              log.DefaultNopLogger(),
				memLimit:         memLimit,
				operationTimeout: defaultOperationTimeout,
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

// TestDispatcherDoesNotSendAfterConsumerClose verifies that once Close() has
// returned, the dispatcher never sends to the application's MessageChannel
// again: an application that supplied its own MessageChannel may close it
// after Close() returned, and a dispatcher send afterwards panics with
// "send on closed channel".
//
// The dispatcher's select has both a case on closeCh and a case sending to
// the application channel, and nothing joins the dispatcher before Close()
// returns. When closeCh closes while the dispatcher still holds messages and
// the application channel has room, both cases are ready and Go picks one at
// random, so the dispatcher can keep sending after Close() returned. The race
// window is narrow and scheduling dependent, so the scenario is run many
// times: on the unfixed code at least one iteration is expected to hit the
// panic, and the test fails.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1730
func TestDispatcherDoesNotSendAfterConsumerClose(t *testing.T) {
	const iterations = 500
	const batches = 100
	metrics := newTestMetrics()
	for i := 0; i < iterations; i++ {
		t.Run(fmt.Sprintf("iteration-%d", i), func(t *testing.T) {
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
			c := &client{
				cnxPool:   pool,
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
				memLimit:  internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold),
			}
			opts := &partitionConsumerOpts{
				topic:                 "persistent://public/default/test",
				subscription:          "sub",
				autoReceiverQueueSize: true,
				receiverQueueSize:     1000,
			}
			// The application's channel: unbuffered, as applications commonly provide.
			messageCh := make(chan ConsumerMessage)
			pc, err := newPartitionConsumer(nil, c, opts, messageCh, &dlqRouter{}, metrics, false)
			require.NoError(t, err)

			// The dispatcher, wrapped so that a "send on closed channel" panic
			// becomes a test failure instead of crashing the test binary.
			dispatcherDone := make(chan struct{})
			var dispatcherPanic atomic.Value
			// Registered like startDispatcher does, so that Close() waits for it.
			dispatcherExited := pc.beginDispatcher()
			require.NotNil(t, dispatcherExited)
			go func() {
				defer close(dispatcherDone)
				defer dispatcherExited()
				defer func() {
					if r := recover(); r != nil {
						dispatcherPanic.Store(fmt.Sprintf("%v", r))
					}
				}()
				pc.dispatcher()
			}()

			// The application receives from its channel until it is closed.
			firstReceived := make(chan struct{})
			receiverDone := make(chan struct{})
			go func() {
				defer close(receiverDone)
				var first sync.Once
				for range messageCh {
					first.Do(func() { close(firstReceived) })
				}
			}()

			// A flow of messages: the dispatcher holds batches and delivers them
			// to the application channel.
			for j := 0; j < batches; j++ {
				require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)))
			}

			// Wait until the dispatcher is delivering the flow.
			select {
			case <-firstReceived:
			case <-time.After(5 * time.Second):
				t.Fatal("the dispatcher did not deliver the first message")
			}

			// Close() returns. The bug: nothing waits for the dispatcher, so it
			// can still be running after Close() returned.
			pc.Close()

			// The application closes its own channel after Close() returned, as
			// the documentation allows. A dispatcher send afterwards panics.
			close(messageCh)
			<-receiverDone

			select {
			case <-dispatcherDone:
			case <-time.After(5 * time.Second):
				t.Fatal("the dispatcher did not exit after close")
			}
			if r := dispatcherPanic.Load(); r != nil {
				t.Fatalf("the dispatcher sent to the application's MessageChannel "+
					"after Close() returned and panicked: %v", r)
			}
		})
	}
}

// TestDispatcherNotStartedAfterConsumerClose verifies that a dispatcher is not started once the consumer is
// closing: closeAndWait has already finished waiting, so nobody would wait for it and it could send to the
// application's MessageChannel after Close() returned.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1730
func TestDispatcherNotStartedAfterConsumerClose(t *testing.T) {
	pc, _, _ := newPrefetchGaugeConsumer(t, false)
	pc.Close()

	assert.Nil(t, pc.beginDispatcher())
	pc.startDispatcher()

	pc.dispatcherMu.Lock()
	defer pc.dispatcherMu.Unlock()
	assert.Nil(t, pc.dispatcherDone)
}

// TestCloseReturnsWhileReconnectWaitsForMissingDispatcher verifies that
// partitionConsumer.Close() returns even while the consumer's events loop is
// reconnecting and waiting for the dispatcher to serve clearQueueCh.
//
// internalTopicSubscribeToPartitions creates partition consumers with
// startDispatcher=false and, when one partition fails to subscribe, closes the
// consumers it already created without starting their dispatchers. A consumer
// that is reconnecting at that point runs grabConn -> clearReceiverQueue ->
// clearQueueAndGetNextMessage, which blocks sending on the unbuffered
// clearQueueCh because only the dispatcher receives from it. Close() then
// waits forever for the events loop to process its close request, so Subscribe
// and CreateReader on a partitioned topic hang instead of returning an error.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1666
func TestCloseReturnsWhileReconnectWaitsForMissingDispatcher(t *testing.T) {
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

	c := &client{
		cnxPool:          pool,
		rpcClient:        rpc,
		log:              log.DefaultNopLogger(),
		memLimit:         internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold),
		operationTimeout: defaultOperationTimeout,
	}

	opts := &partitionConsumerOpts{
		topic:        "persistent://public/default/test",
		subscription: "sub",
	}
	// Create the consumer without a dispatcher, as
	// internalTopicSubscribeToPartitions does before all partitions subscribed.
	pc, err := newPartitionConsumer(nil, c, opts, make(chan ConsumerMessage), &dlqRouter{},
		newTestMetrics(), false)
	require.NoError(t, err)

	// The broker closed the connection: the events loop reconnects, reaches
	// grabConn -> clearReceiverQueue and blocks sending on clearQueueCh, which
	// has no receiver because the dispatcher was never started.
	pc.connectClosedCh <- &connectionClosed{}

	// Wait until the events loop is parked on that send. Only the events loop
	// goroutine can be inside clearQueueAndGetNextMessage: the initial grabConn
	// of newPartitionConsumer already finished.
	require.Eventually(t, func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		return bytes.Contains(buf[:n], []byte("clearQueueAndGetNextMessage"))
	}, 30*time.Second, 10*time.Millisecond)

	// Close() must return. It cancels the consumer context and queues a close
	// request on eventsCh, but the events loop never serves it while it waits
	// for the dispatcher to receive from clearQueueCh.
	closed := make(chan struct{})
	go func() {
		pc.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("pc.Close() did not return: the events loop is stuck sending on " +
			"clearQueueCh with no dispatcher to receive it")
	}
}

// TestReconnectCancelledByCloseIsNotCountedAsFailure verifies that a reconnect attempt cut short by
// Close() does not count against maxReconnectToBroker: otherwise the last allowed attempt would make
// the consumer give up and close its parent, which may not be fully constructed yet while the
// partitions of a topic are still being subscribed (https://github.com/apache/pulsar-client-go/issues/1666).
func TestReconnectCancelledByCloseIsNotCountedAsFailure(t *testing.T) {
	cnx := newSpyConnection()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rpc := &grabConnSpyRPCClient{
		cnx:             cnx,
		subscribeErr:    context.Canceled,
		duringSubscribe: cancel, // Close() cancels the context while the attempt is in flight
	}
	pc := newGrabConnTestConsumer(cnx, rpc)
	maxRetry := uint(1)
	var parentClosed atomic.Bool
	pc.parentConsumer = &reconnectGiveUpStubConsumer{onClose: func() { parentClosed.Store(true) }}
	pc.options.maxReconnectToBroker = &maxRetry
	pc.ctx = ctx
	pc.cancelFunc = cancel
	pc.clearQueueCh = make(chan func(id *trackingMessageID))
	pc.backoffPolicyFunc = func() backoff.Policy { return &fixedBackoffPolicy{delay: time.Millisecond} }
	pc.setConsumerState(consumerReady)
	go func() {
		select {
		case <-ctx.Done():
		case cb := <-pc.clearQueueCh:
			cb(nil)
		}
	}()

	pc.reconnectToBroker(&connectionClosed{})

	assert.Error(t, ctx.Err())
	time.Sleep(50 * time.Millisecond) // give a wrongly started give-up goroutine time to run
	assert.False(t, parentClosed.Load(), "a reconnect cancelled by Close() must not close the parent consumer")
}

// TestSeekAfterConsumerClosedReturnsError verifies that the parent consumer's
// Seek and SeekByTime return an error once the consumer has closed, instead of
// blocking forever: the dispatcher goroutine has exited, so nobody receives
// from dispatcherSeekingControlCh any more, and pauseDispatchMessage must not
// wait for it. The partition consumer itself already rejects the seek with
// "failed to seek by closing or closed consumer"; the parent consumer must
// reach that check instead of hanging before it.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1662
func TestSeekAfterConsumerClosedReturnsError(t *testing.T) {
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
		newTestMetrics(), true)
	require.NoError(t, err)

	// Wrap the partition consumer in a parent consumer, the way newInternalConsumer does.
	parent := &consumer{messageCh: make(chan ConsumerMessage, 10)}
	parent.consumers.Store([]*partitionConsumer{pc})

	pc.Close()
	<-pc.closeCh

	// The dispatcher goroutine returns once it observes the closed closeCh. Wait
	// until it provably no longer receives on dispatcherSeekingControlCh: the
	// non-blocking send below only succeeds while the dispatcher is parked on the
	// channel in its select, and once closeCh is closed the dispatcher can no
	// longer park, so consecutive misses mean it has exited.
	deadline := time.Now().Add(10 * time.Second)
	misses := 0
	for misses < 3 {
		select {
		case pc.dispatcherSeekingControlCh <- true:
			// The dispatcher was still parked; it returns via the closed closeCh
			// at its next select evaluation. Keep waiting for it to exit.
			misses = 0
		default:
			misses++
		}
		if time.Now().After(deadline) {
			t.Fatal("the dispatcher did not exit within 10s")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Control: the partition consumer itself rejects a seek on a closed consumer
	// immediately. The parent consumer must not block before reaching that check.
	pcSeekDone := make(chan error, 1)
	go func() { pcSeekDone <- pc.Seek(EarliestMessageID()) }()
	select {
	case err := <-pcSeekDone:
		assert.Error(t, err, "pc.Seek on a closed consumer should return an error")
	case <-time.After(5 * time.Second):
		t.Fatal("pc.Seek blocked on a closed consumer")
	}

	for _, tc := range []struct {
		name string
		seek func() error
	}{
		{"Seek", func() error { return parent.Seek(EarliestMessageID()) }},
		{"SeekByTime", func() error { return parent.SeekByTime(time.Now()) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seekDone := make(chan error, 1)
			go func() { seekDone <- tc.seek() }()
			select {
			case err := <-seekDone:
				// The expected behaviour: report the closed consumer instead of
				// waiting for a dispatcher that has exited.
				assert.Error(t, err, "parent consumer seek on a closed consumer should return an error")
			case <-time.After(5 * time.Second):
				t.Fatalf("consumer.%s blocked forever after the consumer closed", tc.name)
			}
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
		cnxPool:          &grabConnMockPool{cnx: cnx},
		rpcClient:        rpc,
		log:              log.DefaultNopLogger(),
		memLimit:         memLimit,
		operationTimeout: defaultOperationTimeout,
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

// TestDiscardedBatchDoesNotDriftPrefetchGauges verifies that messages filtered
// out by MessageReceived are not counted by the pre-fetch gauges: with
// startMessageID past the whole batch, all 10 messages of rawBatchMessage10
// are discarded and nothing reaches queueCh, so both
// pulsar_client_consumer_prefetched_messages and
// pulsar_client_consumer_prefetched_bytes must stay at zero. Regression test
// for https://github.com/apache/pulsar-client-go/issues/1664
func TestDiscardedBatchDoesNotDriftPrefetchGauges(t *testing.T) {
	// A dedicated registry keeps the gauges isolated from the shared
	// DefaultRegisterer used by newTestMetrics, so they start at zero.
	registry := prometheus.NewRegistry()
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		maxQueueSize:         1000,
		options:              &partitionConsumerOpts{},
		metrics:              internal.NewMetricsProvider(4, map[string]string{}, registry).GetLeveledMetrics("topic"),
		decryptor:            crypto.NewNoopDecryptor(),
		log:                  log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	// Same setup as TestMessageReceivedAllMessagesDiscarded: startMessageID is
	// past the message IDs in the batch, so every message is discarded.
	pc.startMessageID.set(newTrackingMessageID(100, 0, 0, 0, 0, nil))

	err := pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10))
	assert.Nil(t, err)

	// Nothing was queued for the dispatcher.
	select {
	case msgs := <-pc.queueCh:
		t.Fatalf("expected no messages on queueCh, but got %d", len(msgs))
	default:
	}

	// Nothing sits in the pre-fetch queue, so both gauges must still read zero.
	// MessageReceived adds to them before filtering and only the dispatcher
	// subtracts, so the discarded messages stay counted otherwise.
	prefetchedMessages := gaugeValue(t, registry, "pulsar_client_consumer_prefetched_messages")
	prefetchedBytes := gaugeValue(t, registry, "pulsar_client_consumer_prefetched_bytes")
	assert.Equal(t, float64(0), prefetchedMessages,
		"PrefetchedMessages must not count the 10 discarded messages")
	assert.Equal(t, float64(0), prefetchedBytes,
		"PrefetchedBytes must not count the payload of the 10 discarded messages")
}

// TestPrefetchGaugesBalancedAfterDispatchOrClose verifies that messages queued for the dispatcher
// are subtracted from the pre-fetch gauges exactly once, whether they are handed to the application
// or dropped because the consumer closes.
// Regression test for https://github.com/apache/pulsar-client-go/issues/1664
func TestPrefetchGaugesBalancedAfterDispatchOrClose(t *testing.T) {
	for _, tc := range []struct {
		name            string
		startDispatcher bool
		consume         bool
	}{
		{"closeWithBatchInQueue", false, false},
		{"closeWithBatchInDispatcher", true, false},
		{"dispatchedToApplication", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pc, registry, messageCh := newPrefetchGaugeConsumer(t, tc.startDispatcher)

			if tc.startDispatcher {
				// The dispatcher drops its local batch when it handles the connection event, so let it
				// handle that event before the batch arrives.
				require.Eventually(t, func() bool {
					pc.permitMu.Lock()
					defer pc.permitMu.Unlock()
					return pc.permitsInitialized
				}, 5*time.Second, 10*time.Millisecond)
			}

			require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)))
			if !tc.consume {
				// Whatever the dispatcher has not delivered yet is counted while it waits.
				assert.Eventually(t, func() bool {
					return gaugeValue(t, registry, "pulsar_client_consumer_prefetched_messages") == 10
				}, 5*time.Second, 10*time.Millisecond)
				assert.Equal(t, float64(50), gaugeValue(t, registry, "pulsar_client_consumer_prefetched_bytes"))
				pc.Close()
			} else {
				for i := 0; i < 10; i++ {
					<-messageCh
				}
			}

			assert.Eventually(t, func() bool {
				return gaugeValue(t, registry, "pulsar_client_consumer_prefetched_messages") == 0 &&
					gaugeValue(t, registry, "pulsar_client_consumer_prefetched_bytes") == 0
			}, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// newPrefetchGaugeConsumer creates a partitionConsumer whose metrics are registered in a dedicated registry,
// so the pre-fetch gauges start at zero. The unbuffered messageCh is returned so that a test decides when the
// dispatcher can hand over a message.
func newPrefetchGaugeConsumer(t *testing.T, startDispatcher bool) (
	*partitionConsumer, *prometheus.Registry, chan ConsumerMessage) {
	brokerURL, _ := url.Parse("pulsar://localhost:6650")
	cnx := newSpyConnection()
	c := &client{
		cnxPool: &grabConnMockPool{cnx: cnx},
		rpcClient: &grabConnSpyRPCClient{cnx: cnx, lookupResult: &internal.LookupResult{
			LogicalAddr:  brokerURL,
			PhysicalAddr: brokerURL,
		}},
		log:              log.DefaultNopLogger(),
		memLimit:         internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold),
		operationTimeout: defaultOperationTimeout,
	}
	registry := prometheus.NewRegistry()
	metrics := internal.NewMetricsProvider(4, map[string]string{}, registry).GetLeveledMetrics("topic")
	messageCh := make(chan ConsumerMessage)
	opts := &partitionConsumerOpts{
		topic:             "persistent://public/default/test",
		subscription:      "sub",
		receiverQueueSize: 1000,
	}
	pc, err := newPartitionConsumer(nil, c, opts, messageCh, &dlqRouter{}, metrics, startDispatcher)
	require.NoError(t, err)
	return pc, registry, messageCh
}

// TestPrefetchGaugesBalancedWhenDispatcherDropsMessages verifies that the gauges return to zero when the
// dispatcher drops messages it holds or that are still queued, which happens on every seek and reconnect.
// Regression test for https://github.com/apache/pulsar-client-go/issues/1664
func TestPrefetchGaugesBalancedWhenDispatcherDropsMessages(t *testing.T) {
	for _, tc := range []struct {
		name string
		// drop makes the dispatcher drop the batch it holds and, when queued is true, the batch in queueCh
		drop   func(pc *partitionConsumer)
		queued bool
	}{
		{"clearQueue", func(pc *partitionConsumer) {
			pc.setConsumerState(consumerReady)
			pc.clearQueueAndGetNextMessage()
		}, true},
		{"connectionEvent", func(pc *partitionConsumer) {
			pc.connectedCh <- pc.connectGen.Load()
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pc, registry, _ := newPrefetchGaugeConsumer(t, true)
			defer pc.Close()
			require.Eventually(t, func() bool {
				pc.permitMu.Lock()
				defer pc.permitMu.Unlock()
				return pc.permitsInitialized
			}, 5*time.Second, 10*time.Millisecond)

			// Nobody reads messageCh, so the dispatcher keeps the first batch.
			require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)))
			require.Eventually(t, func() bool { return len(pc.queueCh) == 0 }, 5*time.Second, 10*time.Millisecond)
			wantMessages, wantBytes := float64(10), float64(50)
			if tc.queued {
				require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)))
				wantMessages, wantBytes = 20, 100
			}
			assert.Equal(t, wantMessages, gaugeValue(t, registry, "pulsar_client_consumer_prefetched_messages"))
			assert.Equal(t, wantBytes, gaugeValue(t, registry, "pulsar_client_consumer_prefetched_bytes"))

			tc.drop(pc)

			assert.Eventually(t, func() bool {
				return gaugeValue(t, registry, "pulsar_client_consumer_prefetched_messages") == 0 &&
					gaugeValue(t, registry, "pulsar_client_consumer_prefetched_bytes") == 0
			}, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// TestPrefetchGaugesBalancedWhenMessagesArriveAfterClose verifies that a batch received after the consumer
// closed is not left counted by the pre-fetch gauges: nothing will ever consume it.
// Regression test for https://github.com/apache/pulsar-client-go/issues/1664
func TestPrefetchGaugesBalancedWhenMessagesArriveAfterClose(t *testing.T) {
	pc, registry, _ := newPrefetchGaugeConsumer(t, false)
	pc.Close()

	require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(rawBatchMessage10)))

	assert.Equal(t, float64(0), gaugeValue(t, registry, "pulsar_client_consumer_prefetched_messages"))
	assert.Equal(t, float64(0), gaugeValue(t, registry, "pulsar_client_consumer_prefetched_bytes"))
}

// gaugeValue returns the value of the named gauge family in the registry.
func gaugeValue(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	assert.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() == name {
			require.Len(t, mf.GetMetric(), 1)
			return mf.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("metric %s not found in registry", name)
	return 0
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
	pc.eventsLoopDone = make(chan struct{})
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

func TestNewPartitionConsumerRetriesServiceNotReady(t *testing.T) {
	transient := fmt.Errorf("server error: ServiceNotReady: Subscription is fenced")
	permanent := fmt.Errorf("server error: AuthorizationError: ServiceNotReady in error details")
	tests := []struct {
		name         string
		brokerError  error
		failures     int
		delay        time.Duration
		timeout      time.Duration
		cancel       bool
		wantError    error
		wantAttempts int
	}{
		{"transient then success", transient, 2, 0, time.Second, false, nil, 3},
		{"zero timeout uses default", transient, 2, 0, 0, false, nil, 3},
		{"negative timeout uses default", transient, 2, 0, -time.Second, false, nil, 3},
		{"permanent", permanent, 1, time.Hour, time.Second, false, permanent, 1},
		{"timeout", transient, 100, time.Hour, 50 * time.Millisecond, false, context.DeadlineExceeded, 1},
		{"cancelled", transient, 100, time.Hour, time.Second, true, context.Canceled, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cnx := newSpyConnection()
			rpc := &grabConnSpyRPCClient{cnx: cnx}
			seed := newGrabConnTestConsumerNoConn(cnx, rpc)
			seed.client.operationTimeout = tt.timeout
			opts := &partitionConsumerOpts{
				topic:               seed.topic,
				subscription:        "sub",
				receiverQueueSize:   1,
				nackRedeliveryDelay: time.Second,
				ackGroupingOptions:  &AckGroupingOptions{MaxSize: 0},
				backOffPolicyFunc: func() backoff.Policy {
					return &testBackoffPolicy{minBackoff: tt.delay, maxBackoff: tt.delay}
				},
			}
			attempts := 0
			var attemptedConsumer *partitionConsumer
			rpc.duringSubscribe = func() {
				attempts++
				attemptedConsumer = cnx.handler.Load().(*partitionConsumer)
				if attempts <= tt.failures {
					rpc.subscribeErr = tt.brokerError
				} else {
					rpc.subscribeErr = nil
				}
				if tt.cancel {
					attemptedConsumer.cancelFunc()
				}
			}

			pc, err := newPartitionConsumer(nil, seed.client, opts, make(chan ConsumerMessage), nil, seed.metrics, false)
			if tt.wantError == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tt.wantError)
				assert.Nil(t, pc)
			}
			assert.Equal(t, tt.wantAttempts, attempts)
			if pc != nil {
				pc.Close()
			}
			assert.True(t, cnx.handlerRemoved.Load())
			assert.Nil(t, cnx.handler.Load())
			if attemptedConsumer != nil {
				assert.ErrorIs(t, attemptedConsumer.ctx.Err(), context.Canceled)
				assert.True(t, attemptedConsumer.chunkedMsgCtxMap.closed)
			}
		})
	}
}

// A retry can enter lookup, connection acquisition or SUBSCRIBE just before
// its deadline. None of those calls may extend the startup budget.
func TestNewPartitionConsumerBoundsInflightRetry(t *testing.T) {
	for _, phase := range []string{"lookup", "connection", "subscribe"} {
		t.Run(phase, func(t *testing.T) {
			cnx := newSpyConnection()
			rpc := &grabConnSpyRPCClient{cnx: cnx}
			seed := newGrabConnTestConsumerNoConn(cnx, rpc)
			seed.client.operationTimeout = 100 * time.Millisecond
			opts := startupTestOptions(seed.topic)
			blocked := make(chan struct{})
			release := make(chan struct{})
			finished := make(chan struct{})
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })
			block := func() {
				close(blocked)
				<-release
				close(finished)
			}
			var lookups, connections, attempts atomic.Int32
			rpc.duringLookup = func() error {
				if lookups.Add(1) == 2 && phase == "lookup" {
					block()
				}
				return nil
			}
			seed.client.cnxPool.(*grabConnMockPool).beforeGet = func() {
				if connections.Add(1) == 2 && phase == "connection" {
					block()
				}
			}
			rpc.duringSubscribe = func() {
				if attempts.Add(1) == 1 {
					rpc.subscribeErr = fmt.Errorf("server error: ServiceNotReady: Subscription is fenced")
					return
				}
				rpc.subscribeErr = nil
				if phase == "subscribe" {
					block()
				}
			}
			// Waiting for CLOSE_CONSUMER's response would consume another RPC
			// timeout. Cleanup must enqueue it on this connection without waiting.
			rpc.beforeClose = func() { <-release }
			done := make(chan struct{})
			var pc *partitionConsumer
			var err error
			go func() {
				pc, err = newPartitionConsumer(nil, seed.client, opts, make(chan ConsumerMessage), nil, seed.metrics, false)
				close(done)
			}()
			select {
			case <-blocked:
			case <-time.After(time.Second):
				t.Fatal("retry did not reach the blocked phase")
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("startup waited for an in-flight call past its deadline")
			}
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Nil(t, pc)
			require.Nil(t, cnx.handler.Load())
			if phase == "subscribe" {
				require.Eventually(t, rpc.closeSentOnCnx.Load, time.Second, time.Millisecond)
				require.EqualValues(t, 2, attempts.Load())
			} else {
				require.EqualValues(t, 1, attempts.Load())
			}
			// The blocked call now returns successfully. It must not publish a
			// consumer, restore its handler or start another subscription.
			releaseOnce.Do(func() { close(release) })
			<-finished
			require.Nil(t, cnx.handler.Load())
		})
	}
}

func TestNewPartitionConsumerRetriesBareLookupServiceNotReady(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{cnx: cnx}
	seed := newGrabConnTestConsumerNoConn(cnx, rpc)
	seed.client.operationTimeout = time.Second
	var lookups, attempts int
	rpc.duringLookup = func() error {
		lookups++
		if lookups == 2 {
			return fmt.Errorf("ServiceNotReady")
		}
		return nil
	}
	rpc.duringSubscribe = func() {
		attempts++
		rpc.subscribeErr = nil
		if attempts == 1 {
			rpc.subscribeErr = fmt.Errorf("server error: ServiceNotReady: Subscription is fenced")
		}
	}
	pc, err := newPartitionConsumer(nil, seed.client, startupTestOptions(seed.topic),
		make(chan ConsumerMessage), nil, seed.metrics, false)
	require.NoError(t, err)
	defer pc.Close()
	require.Equal(t, 3, lookups)
	require.Equal(t, 2, attempts)
}

func TestNewPartitionConsumerRetriesInitialMigration(t *testing.T) {
	for _, closes := range []int32{1, 2} {
		t.Run(fmt.Sprintf("migration closes %d", closes), func(t *testing.T) {
			cnx := newSpyConnection()
			rpc := &grabConnSpyRPCClient{cnx: cnx}
			seed := newGrabConnTestConsumerNoConn(cnx, rpc)
			seed.client.operationTimeout = time.Second
			var attempts atomic.Int32
			rpc.duringSubscribe = func() {
				if attempts.Add(1) <= closes {
					pc := cnx.handler.Load().(*partitionConsumer)
					pc.SetRedirectedClusterURI("pulsar://green:6650")
					pc.ConnectionClosed(cnx, &pb.CommandCloseConsumer{})
				}
			}

			pc, err := newPartitionConsumer(nil, seed.client, startupTestOptions(seed.topic),
				make(chan ConsumerMessage), nil, seed.metrics, false)
			if closes == 1 {
				require.NoError(t, err)
				require.NotNil(t, pc)
				defer pc.Close()
				assert.Equal(t, "pulsar://green:6650", pc.getRedirectedClusterURI())
			} else {
				assert.ErrorIs(t, err, errBrokerClosedDuringConnect)
				assert.Nil(t, pc)
			}
			assert.Equal(t, int32(2), attempts.Load())
		})
	}
}

func startupTestOptions(topic string) *partitionConsumerOpts {
	return &partitionConsumerOpts{
		topic:               topic,
		subscription:        "sub",
		receiverQueueSize:   1,
		nackRedeliveryDelay: time.Second,
		ackGroupingOptions:  &AckGroupingOptions{MaxSize: 0},
		backOffPolicyFunc:   func() backoff.Policy { return &testBackoffPolicy{} },
	}
}

// TestUnsubscribeWaitsForCloseToReleaseBufferedMessages verifies that unsubscribe does not return before the
// events loop has finished closing the consumer. internalClose closes closeCh first, so that receivers blocked on
// queueMu can finish, and only then releases the buffered messages: the caller must wait for that release.
func TestUnsubscribeWaitsForCloseToReleaseBufferedMessages(t *testing.T) {
	cnx := newSpyConnection()
	rpc := &grabConnSpyRPCClient{cnx: cnx}
	pc := newGrabConnTestConsumer(cnx, rpc)
	memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
	pc.client.memLimit = memLimit
	pc.options.autoReceiverQueueSize = true
	pc.queueCh = make(chan []*message, 1)
	pc.eventsCh = make(chan interface{}, 10)
	pc.closeCh = make(chan struct{})
	pc.eventsLoopDone = make(chan struct{})
	pc.ctx, pc.cancelFunc = context.WithCancel(context.Background())
	pc.ackGroupingTracker = &nonPersistentAckGroupingTracker{}
	pc.chunkedMsgCtxMap = newChunkedMsgCtxMap(1, pc)
	pc.setConsumerState(consumerReady)

	// a batch that was received but never handed to the application
	buffered := []*message{{payLoad: []byte("hello")}}
	memLimit.ForceReserveMemory(int64(buffered[0].size()))
	pc.incomingMessages.Add(1)
	pc.queueCh <- buffered

	go pc.runEventsLoop()

	// hold queueMu so that the release of the buffered messages cannot finish
	pc.queueMu.Lock()
	unsubscribed := make(chan error, 1)
	go func() { unsubscribed <- pc.unsubscribe(false) }()

	select {
	case <-pc.closeCh:
	case <-time.After(5 * time.Second):
		t.Fatal("closeCh was not closed by the events loop")
	}
	select {
	case err := <-unsubscribed:
		t.Fatalf("unsubscribe returned (%v) before the buffered messages were released", err)
	case <-time.After(200 * time.Millisecond):
	}

	pc.queueMu.Unlock()
	select {
	case err := <-unsubscribed:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("unsubscribe did not return after the buffered messages were released")
	}
	assert.Zero(t, pc.incomingMessages.Load())
	assert.Zero(t, memLimit.CurrentUsage())
	assert.Empty(t, pc.queueCh)
}

// TestRequestsFailFastWhenEventsLoopHasExited verifies that requests sent to
// the events loop do not block forever when they race with the loop exiting.
// The state check at the top of each request is not atomic with the send to
// eventsCh: the consumer can close itself (internalClose closes closeCh and the
// events loop returns) in between, e.g. when reconnectToBroker gives up. The
// request then sits in the buffered eventsCh with no loop left to complete it.
// See https://github.com/apache/pulsar-client-go/issues/1652.
func TestRequestsFailFastWhenEventsLoopHasExited(t *testing.T) {
	id := &messageID{ledgerID: 1, entryID: 2}
	tests := map[string]func(pc *partitionConsumer) error{
		"Seek":        func(pc *partitionConsumer) error { return pc.Seek(id) },
		"SeekByTime":  func(pc *partitionConsumer) error { return pc.SeekByTime(time.Now()) },
		"Unsubscribe": func(pc *partitionConsumer) error { return pc.unsubscribe(false) },
		"AckIDWithResponse": func(pc *partitionConsumer) error {
			return pc.AckIDWithResponse(id)
		},
		"AckIDWithResponseCumulative": func(pc *partitionConsumer) error {
			return pc.AckIDWithResponseCumulative(id)
		},
		"AckIDList": func(pc *partitionConsumer) error {
			return pc.AckIDList([]MessageID{id})
		},
		"AckIDWithResponseFullBuffer": func(pc *partitionConsumer) error {
			for i := 0; i < cap(pc.eventsCh); i++ {
				pc.eventsCh <- &redeliveryRequest{}
			}
			return pc.AckIDWithResponse(id)
		},
	}
	for name, call := range tests {
		t.Run(name, func(t *testing.T) {
			cnx := newSpyConnection()
			rpc := &grabConnSpyRPCClient{cnx: cnx}
			pc := newGrabConnTestConsumer(cnx, rpc)
			pc.eventsCh = make(chan interface{}, 10)
			pc.closeCh = make(chan struct{})
			pc.eventsLoopDone = make(chan struct{})
			pc.ctx, pc.cancelFunc = context.WithCancel(context.Background())
			pc.ackGroupingTracker = &nonPersistentAckGroupingTracker{}
			pc.chunkedMsgCtxMap = newChunkedMsgCtxMap(1, pc)
			pc.options.enableBatchIndexAck = true
			pc.options.ackWithResponse = true
			pc.setConsumerState(consumerReady)

			loopExited := make(chan struct{})
			go func() {
				pc.runEventsLoop()
				close(loopExited)
			}()

			// Terminate the events loop the way a self-closing consumer does.
			pc.Close()
			select {
			case <-loopExited:
			case <-time.After(5 * time.Second):
				t.Fatal("events loop did not exit after Close()")
			}

			// Simulate the racing caller: its state check ran before internalClose
			// flipped the state, so it still sees the consumer as ready.
			pc.setConsumerState(consumerReady)

			errCh := make(chan error, 1)
			go func() { errCh <- call(pc) }()
			select {
			case err := <-errCh:
				assert.Error(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("request blocked forever: the events loop exited but the request was never completed")
			}
		})
	}

	// Close() overlapping Unsubscribe(): the consumer is already closed when the events loop handles
	// a non-unsubscribed closeRequest, which used to leave closeCh open after the loop exited.
	t.Run("UnsubscribeAfterEarlyClose", func(t *testing.T) {
		cnx := newSpyConnection()
		pc := newGrabConnTestConsumer(cnx, &grabConnSpyRPCClient{cnx: cnx})
		pc.eventsCh = make(chan interface{}, 10)
		pc.closeCh = make(chan struct{})
		pc.eventsLoopDone = make(chan struct{})
		pc.ctx, pc.cancelFunc = context.WithCancel(context.Background())
		pc.ackGroupingTracker = &nonPersistentAckGroupingTracker{}
		pc.chunkedMsgCtxMap = newChunkedMsgCtxMap(1, pc)
		pc.setConsumerState(consumerClosed)
		pc.eventsCh <- &closeRequest{doneCh: make(chan struct{})}
		pc.runEventsLoop()

		doneCh := make(chan struct{})
		go func() { pc.closeAndWait(true); close(doneCh) }()
		select {
		case <-doneCh:
		case <-time.After(5 * time.Second):
			t.Fatal("closeAndWait blocked forever: the events loop exited without closing closeCh")
		}
	})

	t.Run("Redeliver", func(t *testing.T) {
		cnx := newSpyConnection()
		pc := newGrabConnTestConsumer(cnx, &grabConnSpyRPCClient{cnx: cnx})
		pc.eventsCh = make(chan interface{}, 1)
		pc.closeCh = make(chan struct{})
		pc.eventsLoopDone = make(chan struct{})
		pc.options.interceptors = defaultConsumerInterceptors
		pc.setConsumerState(consumerReady)
		pc.eventsCh <- &redeliveryRequest{} // the buffer is full and nobody reads it
		close(pc.closeCh)

		done := make(chan struct{})
		go func() {
			pc.Redeliver([]messageID{*id})
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Redeliver blocked forever on a full eventsCh without an events loop")
		}
	})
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
// Assigned brokers without an existing connection use the fresh lookup fallback.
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
	duringLookup    func() error
	beforeClose     func()

	// closeSentOnCnx is true if a CLOSE_CONSUMER was sent via RequestOnCnx
	// (as opposed to RequestWithCnxKeySuffix which could pick a different connection).
	closeSentOnCnx atomic.Bool

	flowMu sync.Mutex
	flows  []uint32
}

func (r *grabConnSpyRPCClient) NewRequestID() uint64 { return 1 }

func (r *grabConnSpyRPCClient) NewConsumerID() uint64 { return 1 }

func (r *grabConnSpyRPCClient) RequestOnCnxNoWait(_ context.Context, cnx internal.Connection,
	kind pb.BaseCommand_Type, cmd proto.Message) error {
	if kind == pb.BaseCommand_CLOSE_CONSUMER && cnx == r.cnx {
		r.closeSentOnCnx.Store(true)
	}
	if kind == pb.BaseCommand_FLOW {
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
		if r.beforeClose != nil {
			r.beforeClose()
		}
		r.closeSentOnCnx.Store(true)
		return nil, nil
	case pb.BaseCommand_UNSUBSCRIBE:
		return &internal.RPCResult{}, nil
	case pb.BaseCommand_SEEK:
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
	return &grabConnMockLookup{result: r.lookupResult, beforeLookup: r.duringLookup}, nil
}

type grabConnMockLookup struct {
	internal.LookupService
	result       *internal.LookupResult
	beforeLookup func() error
}

func (m *grabConnMockLookup) Lookup(_ string) (*internal.LookupResult, error) {
	if m.beforeLookup != nil {
		if err := m.beforeLookup(); err != nil {
			return nil, err
		}
	}
	return m.result, nil
}

type grabConnMockPool struct {
	internal.ConnectionPool
	cnx       internal.Connection
	err       error
	beforeGet func()
}

func (m *grabConnMockPool) GenerateRoundRobinIndex() int32 { return 0 }

func (m *grabConnMockPool) GetConnection(_ *url.URL, _ *url.URL, _ int32) (internal.Connection, error) {
	if m.beforeGet != nil {
		m.beforeGet()
	}
	if m.err != nil {
		return nil, m.err
	}
	return m.cnx, nil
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
		eventsLoopDone:     make(chan struct{}),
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

// topicDeletedRPCClient wraps grabConnSpyRPCClient so that the first topic
// lookup succeeds (the initial subscribe) and every later lookup fails with
// TopicNotFound, as when the topic is deleted while the consumer reconnects.
type topicDeletedRPCClient struct {
	*grabConnSpyRPCClient
	lookups atomic.Int32
}

func (r *topicDeletedRPCClient) LookupService(uri string) (internal.LookupService, error) {
	if r.lookups.Add(1) == 1 {
		return r.grabConnSpyRPCClient.LookupService(uri)
	}
	return &topicDeletedLookupService{}, nil
}

type topicDeletedLookupService struct {
	internal.LookupService
}

func (l *topicDeletedLookupService) Lookup(_ string) (*internal.LookupResult, error) {
	return nil, errors.New("TopicNotFound")
}

// TestReconnectGiveUpDuringSubscribeDoesNotPanic verifies that a partition
// consumer that gives up reconnecting while the parent consumer is still being
// built — newInternalConsumer has not set stopDiscovery yet — closes the parent
// without panicking on the nil stopDiscovery. With the bug the test binary dies
// with "panic: runtime error: invalid memory address or nil pointer dereference"
// in consumer.closeWithCause. This is the regression test for
// https://github.com/apache/pulsar-client-go/issues/1674
func TestReconnectGiveUpDuringSubscribeDoesNotPanic(t *testing.T) {
	brokerURL, _ := url.Parse("pulsar://localhost:6650")
	cnx := newSpyConnection()
	rpc := &topicDeletedRPCClient{
		grabConnSpyRPCClient: &grabConnSpyRPCClient{
			cnx: cnx,
			lookupResult: &internal.LookupResult{
				LogicalAddr:  brokerURL,
				PhysicalAddr: brokerURL,
			},
		},
	}

	c := &client{
		cnxPool:   &grabConnMockPool{cnx: cnx},
		rpcClient: rpc,
		log:       log.DefaultNopLogger(),
	}
	c.handlers = internal.NewClientHandlers()

	// The parent is in the state newInternalConsumer leaves it in while
	// internalTopicSubscribeToPartitions is running: stopDiscovery is still nil.
	parent := &consumer{
		topic:        "persistent://public/default/test",
		client:       c,
		consumerName: "c",
		closeCh:      make(chan struct{}),
		errorCh:      make(chan error),
		dlq:          &dlqRouter{},
		rlq:          &retryRouter{},
		log:          c.log,
		metrics:      newTestMetrics(),
	}

	opts := &partitionConsumerOpts{
		topic:             "persistent://public/default/test-partition-0",
		subscription:      "sub",
		partitionIdx:      0,
		receiverQueueSize: 100,
	}
	pc, err := newPartitionConsumer(parent, c, opts, make(chan ConsumerMessage),
		&dlqRouter{}, newTestMetrics(), false)
	require.NoError(t, err)

	// The connection drops and the reconnect fails with the non-retriable
	// TopicNotFound error, so the partition consumer gives up and closes the
	// parent from a new goroutine.
	pc.connectClosedCh <- &connectionClosed{}

	// The give-up must close the parent cleanly instead of crashing the process
	// on the unset stopDiscovery.
	select {
	case <-parent.closeCh:
	case <-time.After(30 * time.Second):
		t.Fatal("parent consumer was not closed after the partition consumer gave up reconnecting")
	}
}

// newSubscribingConsumer builds a consumer in the state newInternalConsumer leaves it in after
// internalTopicSubscribeToPartitions has returned and before startPartitionDiscovery: numPartitions
// partition consumers are subscribed, stored and counted in the partitions gauge. The gauge lives in
// the returned registry.
func newSubscribingConsumer(t *testing.T, numPartitions int) (*consumer, prometheus.Gatherer) {
	brokerURL, _ := url.Parse("pulsar://localhost:6650")
	cnx := newSpyConnection()
	c := &client{
		cnxPool: &grabConnMockPool{cnx: cnx},
		rpcClient: &grabConnSpyRPCClient{
			cnx: cnx,
			lookupResult: &internal.LookupResult{
				LogicalAddr:  brokerURL,
				PhysicalAddr: brokerURL,
			},
		},
		log: log.DefaultNopLogger(),
	}
	c.handlers = internal.NewClientHandlers()

	registry := prometheus.NewRegistry()
	parent := &consumer{
		topic:        "persistent://public/default/test",
		client:       c,
		consumerName: "c",
		closeCh:      make(chan struct{}),
		errorCh:      make(chan error),
		dlq:          &dlqRouter{},
		rlq:          &retryRouter{},
		log:          c.log,
		metrics:      internal.NewMetricsProvider(4, map[string]string{}, registry).GetLeveledMetrics("topic"),
	}

	pcs := make([]*partitionConsumer, numPartitions)
	for i := range pcs {
		opts := &partitionConsumerOpts{
			topic:             fmt.Sprintf("persistent://public/default/test-partition-%d", i),
			subscription:      "sub",
			partitionIdx:      i,
			receiverQueueSize: 100,
		}
		pc, err := newPartitionConsumer(parent, c, opts, make(chan ConsumerMessage),
			&dlqRouter{}, parent.metrics, false)
		require.NoError(t, err)
		pcs[i] = pc
	}
	parent.consumers.Store(pcs)
	parent.metrics.ConsumersPartitions.Add(float64(numPartitions))
	return parent, registry
}

func activePartitions(t *testing.T, registry prometheus.Gatherer) float64 {
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == "pulsar_client_consumers_partitions_active" {
			require.Len(t, family.GetMetric(), 1)
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatal("pulsar_client_consumers_partitions_active not found")
	return 0
}

func requirePartitionConsumersClosed(t *testing.T, parent *consumer) {
	for _, pc := range parent.partitionConsumers() {
		require.Equal(t, consumerState(consumerClosed), pc.getConsumerState(),
			"partition consumer %d was left open", pc.partitionIdx)
	}
}

// TestConsumerClosedBeforePartitionsStored verifies that when a partition consumer gives up
// reconnecting and closes the parent before the parent has stored its partition consumers, so
// that the close does not see them, startPartitionDiscovery closes them, takes them out of the
// partitions gauge and fails with ConsumerClosed and the give-up cause. See
// https://github.com/apache/pulsar-client-go/issues/1674
func TestConsumerClosedBeforePartitionsStored(t *testing.T) {
	parent, registry := newSubscribingConsumer(t, 3)

	// The close took its snapshot before the partition consumers were stored.
	stored := parent.consumers.Swap([]*partitionConsumer(nil))
	cause := errors.New("TopicNotFound")
	parent.closeWithCause(cause)
	parent.consumers.Store(stored)

	err := parent.startPartitionDiscovery(time.Hour)

	var perr *Error
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, ConsumerClosed, perr.Result())
	assert.ErrorIs(t, err, cause)
	assert.Contains(t, err.Error(), "TopicNotFound")
	assert.Nil(t, parent.stopDiscovery)
	requirePartitionConsumersClosed(t, parent)
	assert.Equal(t, float64(0), activePartitions(t, registry))
}

// TestConsumerClosedWhileStartingPartitionDiscovery verifies that a partition consumer giving up
// reconnecting, which closes the parent from its own goroutine, can race with
// startPartitionDiscovery without closing a partition consumer twice at once: that hung either
// side, or panicked closing the ack grouping tracker twice. Whichever side wins, every partition
// consumer ends up closed and the partitions gauge goes back to zero. See
// https://github.com/apache/pulsar-client-go/issues/1674
func TestConsumerClosedWhileStartingPartitionDiscovery(t *testing.T) {
	for i := 0; i < 100; i++ {
		parent, registry := newSubscribingConsumer(t, 3)

		go parent.closeWithCause(errors.New("TopicNotFound"))
		errCh := make(chan error, 1)
		go func() {
			errCh <- parent.startPartitionDiscovery(time.Hour)
		}()

		var err error
		select {
		case err = <-errCh:
		case <-time.After(10 * time.Second):
			t.Fatalf("iteration %d: startPartitionDiscovery did not return", i)
		}
		if err != nil {
			var perr *Error
			require.ErrorAs(t, err, &perr)
			require.Equal(t, ConsumerClosed, perr.Result())
		}
		select {
		case <-parent.closeCh:
		case <-time.After(10 * time.Second):
			t.Fatalf("iteration %d: the parent consumer was not closed", i)
		}
		requirePartitionConsumersClosed(t, parent)
		require.Eventually(t, func() bool { return activePartitions(t, registry) == 0 },
			5*time.Second, 10*time.Millisecond, "iteration %d: partitions gauge is not zero", i)
	}
}

// getMetricValue sums all samples of the named counter or gauge metric in the
// registry. It returns 0 when the metric has no samples.
func getMetricValue(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	assert.NoError(t, err)
	var value float64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			if counter := m.GetCounter(); counter != nil {
				value += counter.GetValue()
			} else if gauge := m.GetGauge(); gauge != nil {
				value += gauge.GetValue()
			}
		}
	}
	return value
}

// TestDlqCounterNotIncrementedBeforeHandoverToDlqRouter verifies that
// pulsar_client_consumer_dlq_messages goes up only when a message is actually
// handed to the DLQ router, not when the dispatcher merely decides that it
// should. The dispatcher counts the message before it blocks sending it on the
// router's channel; if that hand-over is dropped first (a connection event, a
// queue clear, or a close), the broker redelivers the message and it is counted
// again, so the counter over-reports exactly when the DLQ topic is slow.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1670
func TestDlqCounterNotIncrementedBeforeHandoverToDlqRouter(t *testing.T) {
	registry := prometheus.NewRegistry()
	// A DLQ router with a policy whose channel nobody reads yet, like a router
	// that is still creating its producer: the dispatcher blocks when it tries
	// to hand a message to the DLQ.
	dlq := &dlqRouter{
		policy:    &DLQPolicy{MaxDeliveries: 1, DeadLetterTopic: "persistent://public/default/dlq"},
		messageCh: make(chan ConsumerMessage),
		log:       log.DefaultNopLogger(),
	}
	pc := &partitionConsumer{
		client: &client{
			memLimit: internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold),
			log:      log.DefaultNopLogger(),
		},
		options: &partitionConsumerOpts{
			topic:        "persistent://public/default/test",
			subscription: "sub",
		},
		queueCh:                    make(chan []*message, 1),
		eventsCh:                   make(chan interface{}, 1),
		compressionProviders:       sync.Map{},
		messageCh:                  make(chan ConsumerMessage, 1),
		closeCh:                    make(chan struct{}),
		connectedCh:                make(chan uint64, 1),
		dispatcherSeekingControlCh: make(chan bool),
		clearQueueCh:               make(chan func(id *trackingMessageID)),
		dlq:                        dlq,
		metrics: internal.NewMetricsProvider(4, map[string]string{}, registry).
			GetLeveledMetrics("persistent://public/default/test"),
		decryptor: crypto.NewNoopDecryptor(),
		log:       log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	pc.startDispatcher()
	defer close(pc.closeCh)

	// Deliver a message that already reached the DLQ policy's max deliveries.
	require.NoError(t, pc.MessageReceived(&pb.CommandMessage{RedeliveryCount: proto.Uint32(1)},
		internal.NewBufferWrapper(rawCompatSingleMessage)))

	// Wait until the dispatcher took the batch off the queue. It then routes the
	// message to the DLQ and blocks on the router's channel, which nothing reads
	// yet. The prefetched gauge is not used here because when it is decremented
	// depends on where the dispatcher releases it.
	require.Eventually(t, func() bool {
		return len(pc.queueCh) == 0
	}, 5*time.Second, 10*time.Millisecond)

	// The message has not been handed to the DLQ router yet, so it must not be
	// counted yet. Counting it here over-reports it if the hand-over is dropped
	// and the message is redelivered.
	require.Equal(t, float64(0),
		getMetricValue(t, registry, "pulsar_client_consumer_dlq_messages"),
		"dlq_messages must not be incremented before the message is handed to the DLQ router")

	// Hand the message to the DLQ router.
	select {
	case <-dlq.messageCh:
	case <-time.After(5 * time.Second):
		t.Fatal("message was not handed to the DLQ router")
	}

	// Now that it was handed over, it must be counted exactly once.
	assert.Eventually(t, func() bool {
		return getMetricValue(t, registry, "pulsar_client_consumer_dlq_messages") == 1
	}, 5*time.Second, 10*time.Millisecond)
}

// seekFailRPCClient fails every request on a connection with ErrRequestTimeOut, as when the
// broker does not answer a SEEK within the operation timeout, without the connection being closed.
// Before failing, it waits until the dispatcher has processed the seek pause signal, so the
// failure happens while dispatching is paused, like in the real sequence of a failed seek.
type seekFailRPCClient struct {
	internal.RPCClient
	isSeeking *atomic.Bool
}

func (c *seekFailRPCClient) NewRequestID() uint64 { return 1 }

func (c *seekFailRPCClient) RequestOnCnx(_ context.Context, _ internal.Connection,
	_ uint64, _ pb.BaseCommand_Type, _ proto.Message) (*internal.RPCResult, error) {
	deadline := time.Now().Add(5 * time.Second)
	for !c.isSeeking.Load() {
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("timed out waiting for the dispatcher to pause for the seek")
		}
		time.Sleep(time.Millisecond)
	}
	return nil, internal.ErrRequestTimeOut
}

// TestDispatchResumesAfterFailedSeek verifies that when the SEEK request of Seek or SeekByTime
// fails without the connection being closed, the consumer keeps delivering messages: both the
// batch the dispatcher held when the seek paused it and the messages that arrive afterwards.
// This is the regression test for https://github.com/apache/pulsar-client-go/issues/1699
func TestDispatchResumesAfterFailedSeek(t *testing.T) {
	t.Run("Seek", func(t *testing.T) {
		testDispatchResumesAfterFailedSeek(t, false)
	})
	t.Run("SeekByTime", func(t *testing.T) {
		testDispatchResumesAfterFailedSeek(t, true)
	})
}

// newSeekTestConsumer returns a consumer with one partition consumer whose dispatcher runs.
// The caller sets pc.client before the first seek.
func newSeekTestConsumer(t *testing.T) (*consumer, *partitionConsumer) {
	pc := &partitionConsumer{
		queueCh:                    make(chan []*message, 1),
		eventsCh:                   make(chan interface{}, 1),
		messageCh:                  make(chan ConsumerMessage), // not read until the test reads it
		closeCh:                    make(chan struct{}),
		eventsLoopDone:             make(chan struct{}),
		connectedCh:                make(chan uint64, 1),
		dispatcherSeekingControlCh: make(chan bool),
		compressionProviders:       sync.Map{},
		options:                    &partitionConsumerOpts{},
		metrics:                    newTestMetrics(),
		decryptor:                  crypto.NewNoopDecryptor(),
		log:                        log.DefaultNopLogger(),
		dlq:                        &dlqRouter{},
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	go pc.runEventsLoop()
	pc.startDispatcher()
	t.Cleanup(func() { close(pc.closeCh) })

	c := &consumer{
		topic:     "persistent://public/default/test-topic",
		messageCh: make(chan ConsumerMessage, 1),
	}
	c.consumers.Store([]*partitionConsumer{pc})
	return c, pc
}

func testDispatchResumesAfterFailedSeek(t *testing.T, byTime bool) {
	c, pc := newSeekTestConsumer(t)
	pc.client = &client{rpcClient: &seekFailRPCClient{isSeeking: &pc.isSeeking}}

	// The dispatcher is the only reader of queueCh, so queueCh emptying means it holds the batch.
	pc.queueCh <- []*message{{payLoad: []byte("before-seek")}}
	require.Eventually(t, func() bool { return len(pc.queueCh) == 0 },
		time.Second, time.Millisecond)

	// The seek fails: the SEEK request times out and no reconnection follows.
	var err error
	if byTime {
		err = c.SeekByTime(time.Now())
	} else {
		err = c.Seek(NewMessageID(1, 2, 0, -1))
	}
	require.ErrorContains(t, err, internal.ErrRequestTimeOut.Error())

	receive := func(expected string) {
		select {
		case cm := <-pc.messageCh:
			assert.Equal(t, expected, string(cm.Message.(*message).payLoad))
		case <-time.After(5 * time.Second):
			t.Fatalf("message %q not dispatched after the failed seek (isSeeking=%v)",
				expected, pc.isSeeking.Load())
		}
	}
	receive("before-seek")

	pc.queueCh <- []*message{{payLoad: []byte("after-seek")}}
	receive("after-seek")
}

// gatedSeekRPCClient fails every request on a connection with ErrRequestTimeOut once its gate is
// released. entered receives the number of the request when it reaches the connection.
type gatedSeekRPCClient struct {
	internal.RPCClient
	calls   atomic.Int32
	entered chan int32
	gates   [2]chan struct{}
}

func (c *gatedSeekRPCClient) NewRequestID() uint64 { return 1 }

func (c *gatedSeekRPCClient) RequestOnCnx(_ context.Context, _ internal.Connection,
	_ uint64, _ pb.BaseCommand_Type, _ proto.Message) (*internal.RPCResult, error) {
	n := c.calls.Add(1)
	c.entered <- n
	<-c.gates[n-1]
	return nil, internal.ErrRequestTimeOut
}

// TestFailedSeekKeepsDispatchPausedForPendingSeek verifies that a seek that fails does not resume
// dispatching while another seek of the same partition is still pending: the message the dispatcher
// holds belongs to the position before the seek and must not reach the application before the
// pending seek has returned.
func TestFailedSeekKeepsDispatchPausedForPendingSeek(t *testing.T) {
	c, pc := newSeekTestConsumer(t)
	rpc := &gatedSeekRPCClient{
		entered: make(chan int32, 2),
		gates:   [2]chan struct{}{make(chan struct{}), make(chan struct{})},
	}
	pc.client = &client{rpcClient: rpc}

	// The dispatcher is the only reader of queueCh, so queueCh emptying means it holds the batch.
	pc.queueCh <- []*message{{payLoad: []byte("old-position")}}
	require.Eventually(t, func() bool { return len(pc.queueCh) == 0 },
		time.Second, time.Millisecond)

	waitEntered := func(expected int32) {
		select {
		case n := <-rpc.entered:
			require.Equal(t, expected, n)
		case <-time.After(5 * time.Second):
			t.Fatalf("seek request %d did not reach the connection", expected)
		}
	}

	errA := make(chan error, 1)
	go func() { errA <- c.Seek(NewMessageID(1, 2, 0, -1)) }()
	waitEntered(1)

	// Seek B starts while seek A is pending.
	errB := make(chan error, 1)
	go func() { errB <- c.Seek(NewMessageID(1, 3, 0, -1)) }()
	time.Sleep(50 * time.Millisecond)

	// Seek A fails, which resumes only its own pause.
	close(rpc.gates[0])
	require.ErrorContains(t, <-errA, internal.ErrRequestTimeOut.Error())

	// Seek B is pending now: dispatching has to stay paused.
	waitEntered(2)
	assert.True(t, pc.isSeeking.Load(), "dispatching resumed while seek B is pending")
	select {
	case cm := <-pc.messageCh:
		t.Fatalf("message %q dispatched while seek B is pending", string(cm.Message.(*message).payLoad))
	case <-time.After(200 * time.Millisecond):
	}

	// Seek B fails too: dispatching resumes and delivers the held message.
	close(rpc.gates[1])
	require.ErrorContains(t, <-errB, internal.ErrRequestTimeOut.Error())
	select {
	case cm := <-pc.messageCh:
		assert.Equal(t, "old-position", string(cm.Message.(*message).payLoad))
	case <-time.After(5 * time.Second):
		t.Fatal("message not dispatched after both seeks failed")
	}
}

// Issue 1657: Close() must return even when the consumer's event queue is full.
// When eventsCh is full, the nack tracker goroutine blocks in Redeliver sending
// its redeliveryRequest, and negativeAcksTracker.Close() waits for that goroutine
// to receive on the unbuffered doneCh, while only the events loop, which is the
// caller of Close(), drains eventsCh. The two waits form a cycle and internalClose
// never returns, so the close request never completes.
func TestInternalCloseDoesNotBlockWhenEventQueueIsFullAndNackTrackerBlocked(t *testing.T) {
	// Fill the event queue so every send to it blocks. Nothing consumes the queue:
	// the events loop is replaced by the direct internalClose call below, which is
	// what runEventsLoop does with the dequeued closeRequest.
	eventsCh := make(chan interface{}, 10)
	for i := 0; i < cap(eventsCh); i++ {
		eventsCh <- &ackRequest{}
	}

	pc := &partitionConsumer{
		eventsCh: eventsCh,
		closeCh:  make(chan struct{}),
		log:      log.DefaultNopLogger(),
		options:  &partitionConsumerOpts{},
	}
	// The consumer stays in the init state: Redeliver only rejects closing or
	// closed consumers, so the redelivery attempt proceeds and blocks on the full
	// queue, and internalClose closes the nack tracker on every path.
	pc.nackTracker = newNegativeAcksTracker(pc, time.Millisecond, nil, pc.log, ptr(defaultNackPrecisionBit))
	pc.nackTracker.Add(&messageID{ledgerID: 1, entryID: 1})

	// Wait until the tracker goroutine drains the expired entry. It then calls
	// Redeliver, whose send to the full eventsCh blocks: there is no receiver.
	require.Eventually(t, func() bool {
		pc.nackTracker.Lock()
		defer pc.nackTracker.Unlock()
		return pc.nackTracker.negativeAcks.Size() == 0
	}, 5*time.Second, time.Millisecond, "the expired nack entry was not drained")

	// internalClose is what runEventsLoop runs for the dequeued closeRequest. It
	// must complete even while the tracker goroutine is stuck in Redeliver.
	req := &closeRequest{doneCh: make(chan struct{})}
	go pc.internalClose(req)

	select {
	case <-req.doneCh:
		// The close request completed, as it must.
	case <-time.After(5 * time.Second):
		t.Fatal("internalClose did not complete: negativeAcksTracker.Close() waits for the " +
			"tracker goroutine, which is blocked sending a redelivery request to the full event queue")
	}
}

// TestGetLastMessageIDReturnsErrorWhenEventsLoopExited verifies that
// getLastMessageIDAndMarkDeletePosition - the function Reader.HasNext, Reader.GetLastMessageID
// and Consumer.GetLastMessageID all funnel into - returns an error instead of blocking forever
// when it races with the partition consumer's events loop exiting. The events loop exits when
// the consumer closes itself (closeCh closed), and the state check at the top of the function
// has already passed, so the request is sent to the buffered eventsCh and then waits on a
// doneCh that nobody will ever complete.
// Regression test for https://github.com/apache/pulsar-client-go/issues/1652
func TestGetLastMessageIDReturnsErrorWhenEventsLoopExited(t *testing.T) {
	pc := partitionConsumer{
		eventsCh:          make(chan interface{}, 10), // same buffer size as in newPartitionConsumer
		closeCh:           make(chan struct{}),
		eventsLoopDone:    make(chan struct{}),
		connectClosedCh:   make(chan *connectionClosed),
		options:           &partitionConsumerOpts{},
		metrics:           newTestMetrics(),
		log:               log.DefaultNopLogger(),
		client:            &client{operationTimeout: 30 * time.Second},
		backoffPolicyFunc: backoff.NewDefaultBackoff,
	}

	// Run the real events loop and let it exit, as happens when the consumer closes
	// itself: after that nobody reads eventsCh anymore.
	loopExited := make(chan struct{})
	go func() {
		defer close(loopExited)
		pc.runEventsLoop()
	}()
	close(pc.closeCh)
	<-loopExited

	// The state check at the top of getLastMessageIDAndMarkDeletePosition passes because
	// the state is still consumerReady: the state only turns to closing inside
	// internalClose, which runs on the events loop that has now exited.
	pc.setConsumerState(consumerReady)

	// The call must return with an error ("closing or closed consumer") instead of
	// blocking forever on a request that nobody will complete.
	done := make(chan error, 1)
	go func() {
		_, err := pc.getLastMessageIDAndMarkDeletePosition()
		done <- err
	}()
	select {
	case err := <-done:
		// it must fail right away, not be retried until the operation timeout
		assert.ErrorContains(t, err, "closing or closed consumer")
	case <-time.After(5 * time.Second):
		t.Fatal("getLastMessageIDAndMarkDeletePosition blocked forever after the events loop " +
			"exited; HasNext and GetLastMessageID hang the same way")
	}
}

// TestGetLastMessageIDReturnsResultWhenLoopExitsAfterCompletingRequest verifies that a request the
// events loop completed is not reported as closed when closeCh is closed right after it. The
// caller's wait races with the two closes, so a single run may miss a regression: repeat it.
func TestGetLastMessageIDReturnsResultWhenLoopExitsAfterCompletingRequest(t *testing.T) {
	for i := 0; i < 1000; i++ {
		pc := partitionConsumer{
			eventsCh:          make(chan interface{}),
			closeCh:           make(chan struct{}),
			options:           &partitionConsumerOpts{},
			log:               log.DefaultNopLogger(),
			client:            &client{operationTimeout: 30 * time.Second},
			backoffPolicyFunc: backoff.NewDefaultBackoff,
		}
		pc.setConsumerState(consumerReady)

		go func() {
			req := (<-pc.eventsCh).(*getLastMsgIDRequest)
			req.msgID = &trackingMessageID{messageID: &messageID{ledgerID: 1, entryID: 2}}
			close(req.doneCh)
			close(pc.closeCh)
		}()

		res, err := pc.getLastMessageIDAndMarkDeletePosition()
		if !assert.NoError(t, err, "iteration %d", i) || !assert.NotNil(t, res, "iteration %d", i) {
			return
		}
		assert.Equal(t, int64(2), res.msgID.entryID)
	}
}
