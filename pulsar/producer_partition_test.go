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
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/backoff"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/compression"
	internalcrypto "github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	plog "github.com/apache/pulsar-client-go/pulsar/log"
)

// receiptRaceQueue lets another owner claim the item after the receipt has
// observed it, without introducing hooks into production code.
type receiptRaceQueue struct {
	internal.BlockingQueue
	afterPeek func()
}

func (q *receiptRaceQueue) Peek() interface{} {
	item := q.BlockingQueue.Peek()
	if hook := q.afterPeek; hook != nil {
		q.afterPeek = nil
		hook()
	}
	return item
}

func TestReceivedSendReceiptOwnership(t *testing.T) {
	for _, owner := range []string{"receipt", "timeout", "close", "another receipt"} {
		t.Run(owner, func(t *testing.T) {
			q := &receiptRaceQueue{BlockingQueue: internal.NewBlockingQueue(2)}
			p := &partitionProducer{
				pendingQueue: q,
				options:      &ProducerOptions{SendTimeout: time.Millisecond},
				log:          plog.DefaultNopLogger(),
				metrics:      internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()).GetLeveledMetrics("topic"),
			}
			p.setProducerState(producerReady)
			memory := internal.NewMemoryLimitController(1024, 0)
			semaphore := internal.NewSemaphore(2)
			calls := [2]int{}
			results := [2]error{}
			items := [2]*pendingItem{}
			requests := [2]*sendRequest{}
			for idx := range items {
				ctx, cancel := context.WithCancel(context.Background())
				require.True(t, semaphore.TryAcquire())
				memory.ForceReserveMemory(10)
				p.metrics.MessagesPending.Inc()
				p.metrics.BytesPending.Add(10)
				requests[idx] = &sendRequest{
					producer: p, pool: &sync.Pool{}, msg: &ProducerMessage{},
					callbackOnce: &sync.Once{}, publishTime: time.Now(),
					semaphore: semaphore, reservedSemaphore: 1, memLimit: memory, reservedMem: 10,
					callback: func(_ MessageID, _ *ProducerMessage, err error) {
						calls[idx]++
						results[idx] = err
						if owner == "timeout" && idx == 0 {
							p.setProducerState(producerClosing)
						}
					},
				}
				items[idx] = &pendingItem{
					ctx: ctx, cancel: cancel, buffer: internal.NewBuffer(1),
					sequenceID: uint64(idx + 1), createdAt: time.Now().Add(time.Hour),
					sentAt: time.Now(), sendRequests: []interface{}{requests[idx]},
				}
			}
			for _, item := range items {
				item.buffer.Retain()
			}
			items[0].createdAt = time.Now().Add(-time.Hour)
			q.Put(items[0])
			receipt := func(sequence uint64) *pb.CommandSendReceipt {
				return &pb.CommandSendReceipt{
					SequenceId: proto.Uint64(sequence),
					MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(sequence)},
				}
			}
			// Keep both messages in flight when racing timeout or another receipt.
			// Close drains its snapshot, so its next item is enqueued after the drain.
			if owner != "close" {
				q.Put(items[1])
			}
			if owner != "receipt" {
				q.afterPeek = func() {
					switch owner {
					case "timeout":
						// Wait for the actual timeout worker to claim and complete the head.
						stopped := make(chan struct{})
						go func() {
							defer close(stopped)
							p.failTimeoutMessages()
						}()
						select {
						case <-stopped:
						case <-time.After(5 * time.Second):
							p.setProducerState(producerClosing)
							t.Fatal("timeout worker did not finish")
						}
					case "close":
						p.failPendingMessages(ErrProducerClosed)
					case "another receipt":
						p.ReceivedSendReceipt(receipt(1))
					}
					if owner == "close" {
						q.Put(items[1])
					}
				}
			}
			require.NotPanics(t, func() { p.ReceivedSendReceipt(receipt(1)) })
			require.Equal(t, [2]int{1, 0}, calls)
			switch owner {
			case "timeout":
				require.ErrorIs(t, results[0], ErrSendTimeout)
			case "close":
				require.ErrorIs(t, results[0], ErrProducerClosed)
			default:
				require.NoError(t, results[0])
			}
			require.Nil(t, requests[0].producer, "completed request should be reset for pooling")
			require.Equal(t, 1, q.Size())
			require.Same(t, items[1], q.Peek())
			require.EqualValues(t, 10, memory.CurrentUsage())
			require.True(t, items[0].isDone)
			require.ErrorIs(t, items[0].ctx.Err(), context.Canceled)
			require.Zero(t, items[0].buffer.RefCnt())

			// The next receipt must still complete and release all remaining resources.
			p.ReceivedSendReceipt(receipt(2))
			p.ReceivedSendReceipt(receipt(2)) // A duplicate receipt is harmless.
			require.Equal(t, [2]int{1, 1}, calls)
			require.NoError(t, results[1])
			require.Zero(t, q.Size())
			require.Zero(t, memory.CurrentUsage())
			require.ErrorIs(t, items[1].ctx.Err(), context.Canceled)
			require.Zero(t, items[1].buffer.RefCnt())
			require.True(t, semaphore.TryAcquire())
			require.True(t, semaphore.TryAcquire())
			require.False(t, semaphore.TryAcquire())
		})
	}
}

func TestReceivedSendReceiptAlreadyDone(t *testing.T) {
	q := internal.NewBlockingQueue(1)
	ctx, cancel := context.WithCancel(context.Background())
	pi := &pendingItem{
		ctx: ctx, cancel: cancel, buffer: internal.NewBuffer(1), sequenceID: 1,
		// A completed item may still refer to requests already reset for pooling.
		sendRequests: []interface{}{&sendRequest{}},
	}
	pi.buffer.Retain()
	pi.done(ErrSendTimeout)
	q.Put(pi)
	p := &partitionProducer{pendingQueue: q}
	require.NotPanics(t, func() {
		p.ReceivedSendReceipt(&pb.CommandSendReceipt{SequenceId: proto.Uint64(1)})
	})
	require.Zero(t, q.Size())
	require.Zero(t, pi.buffer.RefCnt())
}

// A send blocked on a full semaphore or memory limit must report the context
// error regardless of which resource blocked it, while staying a *Error whose
// Result() is TimeoutError, as ErrContextExpired was before.
func TestReserveResourcesContextErrorPreservesResult(t *testing.T) {
	for _, blocked := range []string{"semaphore", "memory"} {
		for _, tc := range []struct {
			name    string
			ctx     func() (context.Context, context.CancelFunc)
			wantErr error
		}{
			{
				name: "canceled",
				ctx: func() (context.Context, context.CancelFunc) {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx, cancel
				},
				wantErr: context.Canceled,
			},
			{
				name: "deadline",
				ctx: func() (context.Context, context.CancelFunc) {
					return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				},
				wantErr: context.DeadlineExceeded,
			},
		} {
			t.Run(blocked+"/"+tc.name, func(t *testing.T) {
				semaphore := internal.NewSemaphore(1)
				memory := internal.NewMemoryLimitController(1024, 0)
				if blocked == "semaphore" {
					require.True(t, semaphore.TryAcquire())
				} else {
					require.True(t, memory.TryReserveMemory(1025)) // usage must exceed the limit to block
				}

				p := &partitionProducer{
					publishSemaphore: semaphore,
					client:           &client{memLimit: memory},
					options:          &ProducerOptions{},
					log:              plog.DefaultNopLogger(),
					metrics:          internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()).GetLeveledMetrics("topic"),
				}
				ctx, cancel := tc.ctx()
				defer cancel()
				sr := &sendRequest{
					ctx:              ctx,
					totalChunks:      1,
					uncompressedSize: 1,
					compressedSize:   1,
					sendAsBatch:      true,
				}

				err := p.reserveResources(sr)
				require.Error(t, err)
				pulsarErr, ok := err.(*Error) //nolint:errorlint // direct assertion must keep working
				require.True(t, ok, "expected *Error, got %T", err)
				require.Equal(t, TimeoutError, pulsarErr.Result())
				require.ErrorIs(t, err, ErrContextExpired)
				require.ErrorIs(t, err, tc.wantErr)
				require.Contains(t, err.Error(), ErrContextExpired.Error())
				require.Contains(t, err.Error(), tc.wantErr.Error())
			})
		}
	}
}

// closeTestRPC answers CLOSE_PRODUCER locally so doClose can run without a broker. If closeEntered is set, the
// close RPC signals it and then waits for closeRelease, so a test can act while the RPC is in flight.
type closeTestRPC struct {
	internal.RPCClient
	closeEntered chan struct{}
	closeRelease chan struct{}
}

func (*closeTestRPC) NewRequestID() uint64 { return 1 }

func (r *closeTestRPC) RequestOnCnx(_ context.Context, _ internal.Connection, _ uint64, cmd pb.BaseCommand_Type,
	_ proto.Message) (*internal.RPCResult, error) {
	if cmd == pb.BaseCommand_CLOSE_PRODUCER && r.closeEntered != nil {
		close(r.closeEntered)
		<-r.closeRelease
	}
	return nil, nil
}

// gatedSemaphore signals entered when Acquire is called and waits for release before acquiring, so a test knows the
// sender has passed the producer state check and controls when it continues.
type gatedSemaphore struct {
	internal.Semaphore
	entered chan struct{}
	release chan struct{}
}

func (s *gatedSemaphore) Acquire(ctx context.Context) bool {
	close(s.entered)
	<-s.release
	return s.Semaphore.Acquire(ctx)
}

// doneSignalCtx signals entered the first time Done is called. FlushWithCtx calls Done only in its enqueue select,
// after the producer state check.
type doneSignalCtx struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (c *doneSignalCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

// gatedFlushCtx holds FlushWithCtx after it has queued its request, before it waits for the result. FlushWithCtx
// calls Done a second time when it starts that wait: Done then signals waiting and blocks until release is closed.
type gatedFlushCtx struct {
	context.Context
	calls   atomic.Int32
	waiting chan struct{}
	release chan struct{}
}

func (c *gatedFlushCtx) Done() <-chan struct{} {
	if c.calls.Add(1) == 2 {
		close(c.waiting)
		<-c.release
	}
	return c.Context.Done()
}

// newClosableTestProducer builds a ready partitionProducer that can run its event loop and doClose without a broker.
func newClosableTestProducer(t *testing.T, maxPending int) *partitionProducer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p := &partitionProducer{
		client: &client{
			rpcClient: &closeTestRPC{},
			memLimit:  internal.NewMemoryLimitController(1<<20, 0),
			metrics:   internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()),
		},
		topic:            "topic",
		log:              plog.DefaultNopLogger(),
		options:          &ProducerOptions{},
		dataChan:         make(chan *sendRequest, maxPending),
		cmdChan:          make(chan interface{}, 10),
		closedCh:         make(chan struct{}),
		closingCh:        make(chan struct{}),
		loopDone:         make(chan struct{}),
		connectClosedCh:  make(chan *connectionClosed, 1),
		batchFlushTicker: time.NewTicker(time.Hour),
		publishSemaphore: internal.NewSemaphore(int32(maxPending)),
		pendingQueue:     internal.NewBlockingQueue(maxPending),
		metrics:          internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()).GetLeveledMetrics("topic"),
		ctx:              ctx,
		cancelFunc:       cancel,
	}
	p.setProducerState(producerReady)
	p._setConn(&dummyConnection{})
	return p
}

// newNonBatchingTestProducer is newClosableTestProducer with batching disabled, and with what internalSingleSend
// needs to serialize a message.
func newNonBatchingTestProducer(t *testing.T, maxPending int) *partitionProducer {
	t.Helper()
	p := newClosableTestProducer(t, maxPending)
	p.options = &ProducerOptions{DisableBatching: true}
	p.compressionProvider = internal.GetCompressionProvider(pb.CompressionType_NONE, compression.Level(0))
	p.sequenceIDGenerator = new(uint64)
	p.encryptor = internalcrypto.NewNoopEncryptor()
	p.client.metrics = internal.NewMetricsProvider(4, nil, prometheus.NewRegistry())
	return p
}

// startEventLoop runs the producer event loop and returns a channel that is closed when the loop exits.
func startEventLoop(p *partitionProducer) <-chan struct{} {
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		p.runEventsLoop()
	}()
	return exited
}

// holdCloseAfterStateCheck makes Close stop right after its state check, where it calls cancelFunc. It returns a
// channel that is closed when Close gets there, and a function that lets Close continue.
func holdCloseAfterStateCheck(p *partitionProducer) (<-chan struct{}, func()) {
	entered, release := make(chan struct{}), make(chan struct{})
	cancel := p.cancelFunc
	p.cancelFunc = func() {
		close(entered)
		<-release
		cancel()
	}
	return entered, func() { close(release) }
}

// holdCloseAfterCancel makes Close stop right after it cancelled the producer context, before it queues its close
// request. It returns a channel that is closed when Close gets there, and a function that lets Close continue.
func holdCloseAfterCancel(p *partitionProducer) (<-chan struct{}, func()) {
	cancelled, release := make(chan struct{}), make(chan struct{})
	cancel := p.cancelFunc
	p.cancelFunc = func() {
		cancel()
		close(cancelled)
		<-release
	}
	return cancelled, func() { close(release) }
}

// addPendingSend puts a sent but unacknowledged message in the pending queue, holding one publish permit.
func addPendingSend(t *testing.T, p *partitionProducer, cb func(MessageID, *ProducerMessage, error)) {
	t.Helper()
	addPendingSendWithMemory(t, p, 0, cb)
}

// addPendingSendWithMemory is addPendingSend for a message that also holds mem bytes of the client memory limit.
func addPendingSendWithMemory(t *testing.T, p *partitionProducer, mem int64,
	cb func(MessageID, *ProducerMessage, error)) {
	t.Helper()
	require.True(t, p.publishSemaphore.TryAcquire())
	p.metrics.MessagesPending.Inc()
	sr := &sendRequest{
		producer: p, msg: &ProducerMessage{}, callbackOnce: &sync.Once{}, publishTime: time.Now(),
		semaphore: p.publishSemaphore, reservedSemaphore: 1, callback: cb,
	}
	if mem > 0 {
		require.True(t, p.client.memLimit.TryReserveMemory(mem))
		p.metrics.BytesPending.Add(float64(mem))
		sr.memLimit, sr.reservedMem = p.client.memLimit, mem
	}
	buf := internal.NewBuffer(1)
	buf.Retain()
	p.pendingQueue.Put(&pendingItem{
		buffer: buf, sequenceID: 1, createdAt: time.Now(), sentAt: time.Now(), sendRequests: []interface{}{sr},
	})
}

// newTestTopLevelProducer wraps p in a producer, so a test can call the public Close and its closeOnce.
func newTestTopLevelProducer(p *partitionProducer) *producer {
	p.client.handlers = internal.NewClientHandlers()
	pp := &producer{client: p.client, topic: p.topic, log: p.log, metrics: p.metrics, stopDiscovery: func() {}}
	pp.producers.Store([]Producer{p})
	return pp
}

// runAsync runs f in a goroutine and returns a channel that is closed when it returns.
func runAsync(f func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	return done
}

// callOutcome records what a concurrent call returned, or whether it panicked.
type callOutcome struct {
	err      error
	panicked any
}

func awaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// Regression for #1583: a sender that passed the state check before the producer closed itself must get
// ErrProducerClosed. It must not panic with "send on closed channel".
func TestSendAsyncBlockedWhenProducerClosesDoesNotPanic(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	go p.runEventsLoop()
	sem := &gatedSemaphore{Semaphore: p.publishSemaphore, entered: make(chan struct{}), release: make(chan struct{})}
	p.publishSemaphore = sem

	resCh := make(chan callOutcome, 1)
	go func() {
		var out callOutcome
		defer func() {
			out.panicked = recover()
			resCh <- out
		}()
		p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("blocked")},
			func(_ MessageID, _ *ProducerMessage, err error) { out.err = err })
	}()

	// The sender is in Acquire, so it has passed the state check. Close the producer the way the reconnect path
	// does, and only then let the sender continue to the enqueue.
	awaitSignal(t, sem.entered, "the sender to reach Acquire")
	p.doClose(ErrTopicTerminated)
	close(sem.release)

	select {
	case out := <-resCh:
		require.Nil(t, out.panicked, "SendAsync panicked while the producer was closing")
		require.ErrorIs(t, out.err, ErrProducerClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("SendAsync did not return after the producer closed")
	}
}

// Regression for #1583: a FlushWithCtx blocked on a full cmdChan when the producer closes itself must
// return ErrProducerClosed. It must not panic with "send on closed channel".
func TestFlushBlockedWhenProducerClosesDoesNotPanic(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	// No event loop runs here, so the full cmdChan keeps FlushWithCtx blocked on its send.
	close(p.loopDone)
	for i := 0; i < cap(p.cmdChan); i++ {
		p.cmdChan <- &flushRequest{doneCh: make(chan struct{})}
	}

	ctx := &doneSignalCtx{Context: context.Background(), entered: make(chan struct{})}
	resCh := make(chan callOutcome, 1)
	go func() {
		var out callOutcome
		defer func() {
			out.panicked = recover()
			resCh <- out
		}()
		out.err = p.FlushWithCtx(ctx)
	}()

	awaitSignal(t, ctx.entered, "FlushWithCtx to reach its enqueue")
	p.doClose(ErrTopicTerminated)

	select {
	case out := <-resCh:
		require.Nil(t, out.panicked, "FlushWithCtx panicked while the producer was closing")
		require.ErrorIs(t, out.err, ErrProducerClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("FlushWithCtx did not return after the producer closed")
	}
}

// Close passes its state check, then the producer starts closing itself. Close queues its request while the close
// RPC is in flight, and must return once the producer is closed.
func TestCloseQueuedDuringSelfCloseRPCReturns(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	rpc := &closeTestRPC{closeEntered: make(chan struct{}), closeRelease: make(chan struct{})}
	p.client.rpcClient = rpc
	startEventLoop(p)
	closeEntered, releaseClose := holdCloseAfterStateCheck(p)

	closeDone := runAsync(p.Close)
	awaitSignal(t, closeEntered, "Close to pass its state check")
	selfCloseDone := runAsync(func() { p.doClose(ErrTopicTerminated) })
	awaitSignal(t, rpc.closeEntered, "the self-close RPC to start")

	releaseClose()
	close(rpc.closeRelease)
	awaitSignal(t, closeDone, "Close to return")
	awaitSignal(t, selfCloseDone, "the self-close to finish")
}

// Regression for #1584: Close passes its state check, then the producer closes itself and the event loop exits.
// Close then queues its request into the buffered cmdChan, where nobody takes it. Close must still return.
func TestCloseAfterSelfCloseFinishedReturns(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	loopExited := startEventLoop(p)
	closeEntered, releaseClose := holdCloseAfterStateCheck(p)

	closeDone := runAsync(p.Close)
	awaitSignal(t, closeEntered, "Close to pass its state check")
	p.doClose(ErrTopicTerminated)
	awaitSignal(t, loopExited, "the event loop to exit")

	releaseClose()
	awaitSignal(t, closeDone, "Close to return after the producer closed itself")
}

// Regression for #1584: Close blocked on a full cmdChan must return when the producer closes itself.
func TestCloseBlockedOnFullCmdChanReturnsWhenProducerClosesItself(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	// No event loop runs, so the full cmdChan keeps Close blocked on its send.
	close(p.loopDone)
	for i := 0; i < cap(p.cmdChan); i++ {
		p.cmdChan <- &flushRequest{doneCh: make(chan struct{})}
	}
	closeEntered, releaseClose := holdCloseAfterStateCheck(p)

	closeDone := runAsync(p.Close)
	awaitSignal(t, closeEntered, "Close to pass its state check")
	releaseClose()
	p.doClose(ErrTopicTerminated)
	awaitSignal(t, closeDone, "Close to return after the producer closed itself")
}

// A pending message fails while the producer closes itself, and its callback makes the first public Close call.
// Close must not wait for the teardown that is running the callback.
func TestPendingCallbackClosesProducerDuringSelfClose(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	pp := newTestTopLevelProducer(p)
	startEventLoop(p)
	cbErr := make(chan error, 1)
	addPendingSend(t, p, func(_ MessageID, _ *ProducerMessage, err error) {
		pp.Close()
		cbErr <- err
	})

	selfCloseDone := runAsync(func() { p.doClose(ErrTopicTerminated) })
	awaitSignal(t, selfCloseDone, "the self-close to finish")
	require.ErrorIs(t, <-cbErr, ErrTopicTerminated)
}

// A public Close passes the partition state check, then the producer closes itself. A pending message's callback
// calls the public Close too, and waits for the first call to leave closeOnce. The first call must return once the
// producer is closed, without waiting for the callbacks.
func TestPendingCallbackClosesProducerWhileCloseRacesSelfClose(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	pp := newTestTopLevelProducer(p)
	startEventLoop(p)
	cbEntered, cbErr := make(chan struct{}), make(chan error, 1)
	addPendingSend(t, p, func(_ MessageID, _ *ProducerMessage, err error) {
		close(cbEntered)
		pp.Close()
		cbErr <- err
	})
	closeEntered, releaseClose := holdCloseAfterStateCheck(p)

	closeDone := runAsync(pp.Close)
	awaitSignal(t, closeEntered, "Close to pass its state check")
	selfCloseDone := runAsync(func() { p.doClose(ErrTopicTerminated) })
	awaitSignal(t, cbEntered, "the pending callback to run")

	releaseClose()
	awaitSignal(t, closeDone, "the first Close to return")
	awaitSignal(t, selfCloseDone, "the self-close to finish")
	require.ErrorIs(t, <-cbErr, ErrTopicTerminated)
}

// An explicit Close fails a pending message. Close returns only after the message's callback has run, as before.
// The callback calls Close again, which must not wait for the teardown that runs it.
func TestExplicitCloseReturnsAfterPendingCallbacks(t *testing.T) {
	p := newClosableTestProducer(t, 2)
	startEventLoop(p)
	closeDone := make(chan struct{})
	cbErr, closedBeforeCallback := make(chan error, 1), make(chan bool, 1)
	addPendingSend(t, p, func(_ MessageID, _ *ProducerMessage, err error) {
		// Close must not return while this callback runs. The bound only limits how long that is checked.
		select {
		case <-closeDone:
			closedBeforeCallback <- true
		case <-time.After(200 * time.Millisecond):
			closedBeforeCallback <- false
		}
		p.Close()
		cbErr <- err
	})

	go func() {
		defer close(closeDone)
		p.Close()
	}()
	awaitSignal(t, closeDone, "Close to return")
	require.False(t, <-closedBeforeCallback, "Close returned before the pending callback finished")
	require.ErrorIs(t, <-cbErr, ErrProducerClosed)
	for i := 0; i < 2; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released", i)
	}
}

// A public Close queues its request after it cancelled the context, and the event loop handles a send before it
// would take the request. The send is not written, and the event loop runs no callback for it. Then the producer
// closes itself: the send fails with the self-close reason, and its callback calls the public Close while the first
// call holds closeOnce. Both calls must return.
func TestSendAfterCloseCancelFailsWhenSelfCloseWins(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	p.options = &ProducerOptions{DisableBatching: true}
	p.compressionProvider = internal.GetCompressionProvider(pb.CompressionType_NONE, compression.Level(0))
	p.sequenceIDGenerator = new(uint64)
	p.encryptor = internalcrypto.NewNoopEncryptor()
	p.client.metrics = internal.NewMetricsProvider(4, nil, prometheus.NewRegistry())
	conn := &countingWriteConnection{}
	p._setConn(conn)
	pp := newTestTopLevelProducer(p)
	cbErr := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("late")},
		func(_ MessageID, _ *ProducerMessage, err error) {
			pp.Close()
			cbErr <- err
		})
	require.Len(t, p.dataChan, 1)

	closeDone := runAsync(pp.Close)
	// No event loop runs. Wait until Close has cancelled the context and queued its request, and leave it queued.
	select {
	case cmd := <-p.cmdChan:
		p.cmdChan <- cmd
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not queue its request")
	}
	// Play the event loop: it handles the send first, then sees closingCh and exits without taking the request.
	p.internalSend(<-p.dataChan)
	close(p.loopDone)

	p.doClose(ErrTopicTerminated)
	awaitSignal(t, closeDone, "the first Close to return after the producer closed itself")
	require.ErrorIs(t, <-cbErr, ErrTopicTerminated)
	require.Zero(t, conn.writes.Load(), "a message was written after Close")
}

// Regression for the retryable backlog-quota path: failPendingMessages fails the pending messages but the producer
// keeps running. A Flush that runs while a callback is still running must not return nil while later pending
// messages are being failed.
func TestFlushWhilePendingMessagesFailReturnsError(t *testing.T) {
	p := newClosableTestProducer(t, 2)
	p.options = &ProducerOptions{DisableBatching: true}
	cbEntered, cbRelease := make(chan struct{}), make(chan struct{})
	addPendingSend(t, p, func(_ MessageID, _ *ProducerMessage, _ error) {
		close(cbEntered)
		<-cbRelease
	})
	addPendingSend(t, p, nil)

	failDone := runAsync(func() { p.failPendingMessages(ErrProducerBlockedQuotaExceeded) })
	awaitSignal(t, cbEntered, "the first pending callback to run")

	// Flush the way the event loop does, while the first callback is held.
	fr := &flushRequest{doneCh: make(chan struct{})}
	p.internalFlush(fr)
	select {
	case <-fr.doneCh:
		t.Fatalf("Flush completed with %v while the pending messages were being failed", fr.err)
	default:
	}

	close(cbRelease)
	awaitSignal(t, failDone, "failPendingMessages to return")
	awaitSignal(t, fr.doneCh, "Flush to complete")
	require.ErrorIs(t, fr.err, ErrProducerBlockedQuotaExceeded)
	for i := 0; i < 2; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released", i)
	}
}

// The producer closes itself with two pending messages, and the first callback is held. A Flush queued before that
// can still be handled by the event loop once the producer is closing. The teardown waits for the loop to exit
// before it takes the pending messages, so the flush waits for them. It must not report success for messages that
// are being failed.
func TestQueuedFlushDuringSelfCloseReturnsError(t *testing.T) {
	p := newClosableTestProducer(t, 2)
	p.options = &ProducerOptions{DisableBatching: true}
	cbEntered, cbRelease := make(chan struct{}), make(chan struct{})
	addPendingSend(t, p, func(_ MessageID, _ *ProducerMessage, _ error) {
		close(cbEntered)
		<-cbRelease
	})
	cbErr := make(chan error, 1)
	addPendingSend(t, p, func(_ MessageID, _ *ProducerMessage, err error) { cbErr <- err })

	// No event loop runs. Flush queues its request and is held before it waits for the result.
	ctx := &gatedFlushCtx{Context: context.Background(), waiting: make(chan struct{}), release: make(chan struct{})}
	flushErr := make(chan error, 1)
	go func() { flushErr <- p.FlushWithCtx(ctx) }()
	var fr *flushRequest
	select {
	case cmd := <-p.cmdChan:
		fr = cmd.(*flushRequest)
	case <-time.After(5 * time.Second):
		t.Fatal("Flush did not queue its request")
	}
	awaitSignal(t, ctx.waiting, "Flush to wait for its request")

	selfCloseDone := runAsync(func() { p.doClose(ErrTopicTerminated) })
	// Play the event loop, which may still pick the flush request after closingCh is closed, and then exits.
	awaitSignal(t, p.closingCh, "the producer to start closing")
	p.internalFlush(fr)
	close(p.loopDone)
	awaitSignal(t, cbEntered, "the first pending callback to run")

	// Let Flush see closedCh and its request.
	close(ctx.release)
	select {
	case err := <-flushErr:
		require.ErrorIs(t, err, ErrProducerClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("Flush did not return")
	}

	close(cbRelease)
	awaitSignal(t, selfCloseDone, "the self-close to finish")
	require.ErrorIs(t, <-cbErr, ErrTopicTerminated)
	// The flush request waited for the last pending message, and got its error.
	awaitSignal(t, fr.doneCh, "the flush request to complete")
	require.ErrorIs(t, fr.err, ErrTopicTerminated)
}

// The producer closes itself with two pending messages, and the first callback is held. The teardown returns the
// publish permits right away, but the second message keeps its share of the client memory limit until it fails. It
// still holds its payload, and other producers of the client share that limit.
func TestSelfCloseKeepsMemoryOfPendingMessagesUntilTheyFail(t *testing.T) {
	p := newClosableTestProducer(t, 2)
	// No event loop runs. Mark the loop as already exited.
	close(p.loopDone)
	memory := p.client.memLimit
	cbEntered, cbRelease := make(chan struct{}), make(chan struct{})
	addPendingSendWithMemory(t, p, 100, func(_ MessageID, _ *ProducerMessage, _ error) {
		close(cbEntered)
		<-cbRelease
	})
	usageInSecondCallback := make(chan int64, 1)
	addPendingSendWithMemory(t, p, 200, func(_ MessageID, _ *ProducerMessage, _ error) {
		usageInSecondCallback <- memory.CurrentUsage()
	})
	require.EqualValues(t, 300, memory.CurrentUsage())

	selfCloseDone := runAsync(func() { p.doClose(ErrTopicTerminated) })
	awaitSignal(t, cbEntered, "the first pending callback to run")

	require.EqualValues(t, 200, memory.CurrentUsage(), "the memory of a message that has not failed yet was released")
	for i := 0; i < 2; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released before the callbacks", i)
	}

	close(cbRelease)
	awaitSignal(t, selfCloseDone, "the self-close to finish")
	require.Zero(t, <-usageInSecondCallback)
	require.Zero(t, memory.CurrentUsage())
}

// Regression for #1582: send requests still buffered in dataChan when the producer closes itself must fail
// with the close reason, and must release their permits and memory reservations.
func TestBufferedSendRequestsFailWhenProducerCloses(t *testing.T) {
	p := newClosableTestProducer(t, 10)
	// No event loop runs, so the requests stay in dataChan. Mark the loop as already exited.
	close(p.loopDone)

	const n = 3
	results := make(chan error, n)
	for i := 0; i < n; i++ {
		p.SendAsync(context.Background(), &ProducerMessage{Payload: make([]byte, 1024)},
			func(_ MessageID, _ *ProducerMessage, err error) { results <- err })
	}
	require.Len(t, p.dataChan, n)
	require.Positive(t, p.client.memLimit.CurrentUsage())

	p.doClose(ErrTopicTerminated)

	for i := 0; i < n; i++ {
		select {
		case err := <-results:
			require.ErrorIs(t, err, ErrTopicTerminated)
		case <-time.After(5 * time.Second):
			t.Fatalf("callback %d of %d was never invoked", i+1, n)
		}
	}
	require.Zero(t, p.client.memLimit.CurrentUsage())
	for i := 0; i < 10; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released", i)
	}
}

// countingEncryptor counts Encrypt calls and fails them, so a test can see whether a batch was encoded.
type countingEncryptor struct {
	calls atomic.Int32
}

func (e *countingEncryptor) Encrypt([]byte, *pb.MessageMetadata) ([]byte, error) {
	e.calls.Add(1)
	return nil, errors.New("encrypt failed")
}

// countingGauge tracks the value of a gauge that is only incremented and decremented.
type countingGauge struct {
	prometheus.Gauge
	v atomic.Int64
}

func (g *countingGauge) Inc() { g.v.Add(1) }
func (g *countingGauge) Dec() { g.v.Add(-1) }

// countPendingMessages replaces the MessagesPending gauge of p with one the test can read.
func countPendingMessages(p *partitionProducer) *countingGauge {
	g := &countingGauge{Gauge: p.metrics.MessagesPending}
	p.metrics.MessagesPending = g
	return g
}

// setTestBatchBuilder gives p a batch builder of the given type whose encryptor is enc.
func setTestBatchBuilder(t *testing.T, p *partitionProducer, typ BatcherBuilderType, enc internalcrypto.Encryptor) {
	t.Helper()
	provider, err := GetBatcherBuilderProvider(typ)
	require.NoError(t, err)
	p.batchBuilder, err = provider(1000, 128*1024, 5*1024*1024, "test", 1, pb.CompressionType_NONE,
		compression.Level(0), buffersPool, p.client.metrics, p.log, enc)
	require.NoError(t, err)
	p.encryptor = enc
	p.sequenceIDGenerator = new(uint64)
}

func awaitErrors(t *testing.T, results <-chan error, n int, want error) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case err := <-results:
			require.ErrorIs(t, err, want)
		case <-time.After(5 * time.Second):
			t.Fatalf("callback %d of %d was never invoked", i+1, n)
		}
	}
}

// Regression for #1582: messages still in the open batch when the producer closes itself must fail their
// callbacks and release their memory reservations. The batch is discarded without being encoded.
func TestBatchedMessagesFailWhenProducerCloses(t *testing.T) {
	builders := map[string]BatcherBuilderType{"default": DefaultBatchBuilder, "key_based": KeyBasedBatchBuilder}
	for name, typ := range builders {
		t.Run(name, func(t *testing.T) {
			p := newClosableTestProducer(t, 10)
			enc := &countingEncryptor{}
			setTestBatchBuilder(t, p, typ, enc)
			// No event loop runs. Feed requests into the batch builder the way the loop does, one at a time.
			close(p.loopDone)

			const n = 5
			results := make(chan error, n)
			for i := 0; i < n; i++ {
				p.SendAsync(context.Background(), &ProducerMessage{Key: fmt.Sprint(i % 2), Payload: make([]byte, 1024)},
					func(_ MessageID, _ *ProducerMessage, err error) { results <- err })
			}
			for i := 0; i < n; i++ {
				p.internalSend(<-p.dataChan)
			}
			// The messages must be held in the open batch, not in pendingQueue, or this does not test the batch path.
			require.Zero(t, p.pendingQueue.Size())
			require.Positive(t, p.client.memLimit.CurrentUsage())

			p.doClose(ErrTopicTerminated)

			awaitErrors(t, results, n, ErrTopicTerminated)
			require.Zero(t, enc.calls.Load(), "the open batch was encoded on close")
			require.Zero(t, p.client.memLimit.CurrentUsage())
			for i := 0; i < 10; i++ {
				require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released", i)
			}
		})
	}
}

// A queued send fails while the producer closes itself, and its callback calls the public Close. Close must not
// wait for the teardown that runs the callback.
func TestQueuedSendCallbackClosesProducerDuringSelfClose(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	pp := newTestTopLevelProducer(p)
	// No event loop runs, so the request stays in dataChan. Mark the loop as already exited.
	close(p.loopDone)
	cbErr := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("queued")},
		func(_ MessageID, _ *ProducerMessage, err error) {
			pp.Close()
			cbErr <- err
		})
	require.Len(t, p.dataChan, 1)

	selfCloseDone := runAsync(func() { p.doClose(ErrTopicTerminated) })
	awaitSignal(t, selfCloseDone, "the self-close to finish")
	require.ErrorIs(t, <-cbErr, ErrTopicTerminated)
}

// expectCloseAfterCallback returns a callback that fails the test if Close has already returned when it runs, then
// calls Close itself and reports its error. closeDone must be closed when the outer Close returns.
func expectCloseAfterCallback(t *testing.T, p *partitionProducer, closeDone <-chan struct{}) (
	func(MessageID, *ProducerMessage, error), <-chan error) {
	t.Helper()
	cbErr := make(chan error, 1)
	return func(_ MessageID, _ *ProducerMessage, err error) {
		// Close must not return while this callback runs. The bound only limits how long that is checked.
		select {
		case <-closeDone:
			cbErr <- errors.New("Close returned before the callback ran")
			return
		case <-time.After(200 * time.Millisecond):
		}
		p.Close()
		cbErr <- err
	}, cbErr
}

// playEventLoopClose takes the close request that Close queued, and closes the producer the way the event loop does.
func playEventLoopClose(t *testing.T, p *partitionProducer) {
	t.Helper()
	select {
	case cmd := <-p.cmdChan:
		require.IsType(t, &closeProducer{}, cmd)
		p.internalClose(cmd.(*closeProducer))
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not queue its request")
	}
}

// An explicit Close fails a queued send, and its callback calls Close again. The outer Close returns after the
// callback, and the nested call must not wait for the teardown that runs it.
func TestQueuedSendCallbackClosesProducerDuringExplicitClose(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	closeDone := make(chan struct{})
	cb, cbErr := expectCloseAfterCallback(t, p, closeDone)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("queued")}, cb)
	require.Len(t, p.dataChan, 1)

	// No event loop runs. The test plays the loop, so the send request is still queued when the producer closes.
	go func() {
		defer close(closeDone)
		p.Close()
	}()
	playEventLoopClose(t, p)

	awaitSignal(t, closeDone, "Close to return")
	require.ErrorIs(t, <-cbErr, ErrProducerClosed)
}

// A send request reaches the event loop after Close cancelled the producer context but before the loop takes the
// close request. It must not be sent, and its callback must run before Close returns.
func TestSendAfterCloseCancelFailsBeforeCloseReturns(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	p.options = &ProducerOptions{DisableBatching: true}
	p.compressionProvider = internal.GetCompressionProvider(pb.CompressionType_NONE, compression.Level(0))
	p.sequenceIDGenerator = new(uint64)
	p.encryptor = internalcrypto.NewNoopEncryptor()
	p.client.metrics = internal.NewMetricsProvider(4, nil, prometheus.NewRegistry())
	conn := &countingWriteConnection{}
	p._setConn(conn)
	closeDone := make(chan struct{})
	cb, cbErr := expectCloseAfterCallback(t, p, closeDone)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("late")}, cb)
	require.Len(t, p.dataChan, 1)

	go func() {
		defer close(closeDone)
		p.Close()
	}()
	// Close cancels the context before it queues the close request. Play the loop: handle the send first.
	select {
	case cmd := <-p.cmdChan:
		p.internalSend(<-p.dataChan)
		p.internalClose(cmd.(*closeProducer))
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not queue its request")
	}

	awaitSignal(t, closeDone, "Close to return")
	require.ErrorIs(t, <-cbErr, ErrProducerClosed)
	require.Zero(t, conn.writes.Load(), "a message was written after Close")
	require.True(t, p.publishSemaphore.TryAcquire(), "the permit was not released")
}

// countingWriteConnection counts WriteData calls.
type countingWriteConnection struct {
	dummyConnection
	writes atomic.Int32
}

func (c *countingWriteConnection) WriteData(_ context.Context, _ internal.Buffer) { c.writes.Add(1) }

// A batch fails to serialize on the event loop, and the failed message's callback calls Close. Close needs the event
// loop, so the callback must not run on it, and Close must not wait for the callback that calls it.
func TestBatchErrorCallbackClosesProducer(t *testing.T) {
	for _, public := range []bool{false, true} {
		t.Run(fmt.Sprintf("public=%v", public), func(t *testing.T) {
			p := newClosableTestProducer(t, 1)
			closeProducer := p.Close
			if public {
				closeProducer = newTestTopLevelProducer(p).Close
			}
			enc := &countingEncryptor{}
			setTestBatchBuilder(t, p, DefaultBatchBuilder, enc)
			startEventLoop(p)

			cbErr := make(chan error, 1)
			p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("batched")},
				func(_ MessageID, _ *ProducerMessage, err error) {
					closeProducer()
					cbErr <- err
				})
			// Flush makes the event loop serialize the batch, which fails in the encryptor.
			flushDone := runAsync(func() { _ = p.Flush() })

			select {
			case err := <-cbErr:
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrProducerClosed)
			case <-time.After(5 * time.Second):
				t.Fatal("Close called from the batch error callback did not return")
			}
			awaitSignal(t, flushDone, "Flush to return")
			require.EqualValues(t, 1, enc.calls.Load())
		})
	}
}

// A batch fails to serialize on the event loop, and another goroutine calls the public Close while the failed
// message's callback is still running. Close must not return before the callback, as when the callback ran on the
// event loop, because the caller may then release what the callback uses. The callback then calls Close itself.
func TestCloseWaitsForBatchErrorCallback(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	pp := newTestTopLevelProducer(p)
	enc := &countingEncryptor{}
	setTestBatchBuilder(t, p, DefaultBatchBuilder, enc)
	startEventLoop(p)

	cbEntered, cbRelease, cbErr := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("batched")},
		func(_ MessageID, _ *ProducerMessage, err error) {
			close(cbEntered)
			<-cbRelease
			pp.Close()
			cbErr <- err
		})
	// Flush makes the event loop serialize the batch, which fails in the encryptor.
	flushDone := runAsync(func() { _ = p.Flush() })
	awaitSignal(t, cbEntered, "the batch error callback to run")

	closeDone := runAsync(pp.Close)
	// Close must not return while the callback runs. The bound only limits how long that is checked.
	returnedEarly := false
	select {
	case <-closeDone:
		returnedEarly = true
	case <-time.After(200 * time.Millisecond):
	}
	close(cbRelease)
	require.False(t, returnedEarly, "Close returned before the batch error callback finished")

	awaitSignal(t, closeDone, "Close to return after the callback")
	err := <-cbErr
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrProducerClosed)
	awaitSignal(t, flushDone, "Flush to return")
	require.EqualValues(t, 1, enc.calls.Load())
}

// expandingEncryptor prepends overhead bytes to every payload, so a payload that fits the max
// message size uncompressed can exceed it once encrypted, which is when serializeMessage returns
// ErrExceedMaxMessageSize.
type expandingEncryptor struct {
	overhead int
}

func (e *expandingEncryptor) Encrypt(payload []byte, _ *pb.MessageMetadata) ([]byte, error) {
	out := make([]byte, e.overhead, e.overhead+len(payload))
	return append(out, payload...), nil
}

// smallMaxWriteConnection reports a small max message size and counts the frames written to it.
type smallMaxWriteConnection struct {
	dummyConnection
	writes atomic.Int32
}

func (c *smallMaxWriteConnection) WriteData(_ context.Context, _ internal.Buffer) { c.writes.Add(1) }

func (c *smallMaxWriteConnection) GetMaxMessageSize() int32 { return 1024 }

// Regression for #1642: when one batch of the key-based batcher fails to serialize with
// ErrExceedMaxMessageSize, the remaining batches must still be written, so their send callbacks
// run. FlushBatches has already reset the builder, so a flush that returns after failing the
// oversized batch drops the remaining batches: they are never written and never failed, and their
// callbacks never run.
func TestFlushWritesRemainingBatchesWhenOneExceedsMaxMessageSize(t *testing.T) {
	p := newClosableTestProducer(t, 10)
	cnx := &smallMaxWriteConnection{}
	p._setConn(cnx)

	// The builder's max message size matches the connection's, as when the producer connects. The
	// overhead pushes a 900-byte payload past the 1024-byte limit once encrypted.
	enc := &expandingEncryptor{overhead: 512}
	bb, err := internal.NewKeyBasedBatchBuilder(1000, 128*1024, 1024, "test", 1,
		pb.CompressionType_NONE, compression.Level(0), buffersPool, p.client.metrics, p.log, enc)
	require.NoError(t, err)
	p.batchBuilder = bb
	p.encryptor = enc
	p.sequenceIDGenerator = new(uint64)

	// The payload of key "big" fits the max message size uncompressed (900 <= 1024), but its
	// encrypted payload (900 + 512) plus metadata does not, so its batch fails to serialize.
	bigErr := make(chan error, 1)
	bigSR := prepareSend(t, p, &ProducerMessage{Key: "big", Payload: make([]byte, 900)}, false)
	bigSR.callback = func(_ MessageID, _ *ProducerMessage, err error) { bigErr <- err }
	p.internalSend(bigSR)

	// The payload of key "small" fits even encrypted, so its batch serializes fine.
	smallErr := make(chan error, 1)
	smallSR := prepareSend(t, p, &ProducerMessage{Key: "small", Payload: []byte("payload")}, false)
	smallSR.callback = func(_ MessageID, _ *ProducerMessage, err error) { smallErr <- err }
	p.internalSend(smallSR)
	require.Zero(t, p.pendingQueue.Size(), "the messages must be held in the open batches")

	// The flush the event loop runs for the batch ticker or an explicit Flush.
	p.internalFlushCurrentBatch()

	// The oversized batch fails its callback with the serialize error.
	select {
	case err := <-bigErr:
		require.ErrorIs(t, err, internal.ErrExceedMaxMessageSize)
	case <-time.After(5 * time.Second):
		t.Fatal("the oversized batch did not fail its callback")
	}

	// The remaining batch must be written, not dropped.
	require.EqualValues(t, 1, cnx.writes.Load(), "the batch of the second key was dropped without being written")
	require.Equal(t, 1, p.pendingQueue.Size())

	// The broker's receipt for the written batch completes the send.
	p.ReceivedSendReceipt(&pb.CommandSendReceipt{
		SequenceId: proto.Uint64(1),
		MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(1)},
	})
	select {
	case err := <-smallErr:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the send of the second key never completed")
	}
}

// goroutineID must tell goroutines apart. Otherwise Close stops waiting for the send error callbacks.
func TestGoroutineID(t *testing.T) {
	id := goroutineID()
	require.NotZero(t, id)
	require.Equal(t, id, goroutineID())
	other := make(chan uint64)
	go func() { other <- goroutineID() }()
	otherID := <-other
	require.NotZero(t, otherID)
	require.NotEqual(t, id, otherID)
}

// Regression for #1582: a chunked send still queued in dataChan holds one permit per chunk. Failing it on close must
// return all of them.
func TestQueuedChunkedSendReleasesAllPermitsWhenProducerCloses(t *testing.T) {
	const chunks = 3
	p := newClosableTestProducer(t, chunks)
	p.options = &ProducerOptions{DisableBatching: true, EnableChunking: true, ChunkMaxMessageSize: 1024}
	p.compressionProvider = internal.GetCompressionProvider(pb.CompressionType_NONE, compression.Level(0))
	p.sequenceIDGenerator = new(uint64)
	// No event loop runs, so the request stays in dataChan. Mark the loop as already exited.
	close(p.loopDone)
	pending := countPendingMessages(p)

	results := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: make([]byte, 1024*chunks-100)},
		func(_ MessageID, _ *ProducerMessage, err error) { results <- err })
	require.Len(t, p.dataChan, 1)
	require.False(t, p.publishSemaphore.TryAcquire(), "the chunked send should hold every permit")
	require.EqualValues(t, chunks, pending.v.Load())

	p.doClose(ErrTopicTerminated)

	awaitErrors(t, results, 1, ErrTopicTerminated)
	for i := 0; i < chunks; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released", i)
	}
	require.Zero(t, pending.v.Load())
	require.Zero(t, p.client.memLimit.CurrentUsage())
}

// A chunked send already split into chunks by the event loop holds one permit per pending chunk. Failing the
// chunks on close must return all of them.
func TestPendingChunksReleaseAllPermitsWhenProducerCloses(t *testing.T) {
	const chunks = 3
	p := newClosableTestProducer(t, chunks)
	p.options = &ProducerOptions{DisableBatching: true, EnableChunking: true, ChunkMaxMessageSize: 1024}
	p.compressionProvider = internal.GetCompressionProvider(pb.CompressionType_NONE, compression.Level(0))
	p.sequenceIDGenerator = new(uint64)
	p.encryptor = internalcrypto.NewNoopEncryptor()
	p.client.metrics = internal.NewMetricsProvider(4, nil, prometheus.NewRegistry())
	close(p.loopDone)
	pending := countPendingMessages(p)

	results := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: make([]byte, 1024*chunks-100)},
		func(_ MessageID, _ *ProducerMessage, err error) { results <- err })
	// Split the request into chunks the way the event loop does. The producer is not connected, so the chunks
	// stay in pendingQueue.
	p.setProducerState(producerConnecting)
	p.internalSend(<-p.dataChan)
	require.Equal(t, chunks, p.pendingQueue.Size())

	p.doClose(ErrTopicTerminated)

	awaitErrors(t, results, 1, ErrTopicTerminated)
	for i := 0; i < chunks; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released", i)
	}
	require.False(t, p.publishSemaphore.TryAcquire(), "more permits were released than acquired")
	require.Zero(t, pending.v.Load())
	require.Zero(t, p.client.memLimit.CurrentUsage())
}

// An explicit public Close fails a pending message and a queued send, and both callbacks call the public Close
// again. The nested calls must return although the outer call has not returned yet, and the outer call must return
// after the callbacks.
func TestShutdownCallbacksCallPublicCloseDuringExplicitClose(t *testing.T) {
	p := newClosableTestProducer(t, 2)
	pp := newTestTopLevelProducer(p)
	closeDone := make(chan struct{})
	cbErrs := make(chan error, 2)
	cb := func(_ MessageID, _ *ProducerMessage, err error) {
		// The outer Close must not return while this callback runs. The bound only limits how long that is checked.
		select {
		case <-closeDone:
			cbErrs <- errors.New("Close returned before the callback ran")
			return
		case <-time.After(200 * time.Millisecond):
		}
		pp.Close()
		cbErrs <- err
	}
	addPendingSend(t, p, cb)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("queued")}, cb)
	require.Len(t, p.dataChan, 1)

	go func() {
		defer close(closeDone)
		pp.Close()
	}()
	// No event loop runs. Play it, so the send request is still queued when the producer closes.
	loopClosed := runAsync(func() {
		cmd := <-p.cmdChan
		p.internalClose(cmd.(*closeProducer))
	})

	awaitSignal(t, closeDone, "the outer public Close to return")
	awaitSignal(t, loopClosed, "the event loop to finish the close")
	for i := 0; i < 2; i++ {
		require.ErrorIs(t, <-cbErrs, ErrProducerClosed)
	}
}

// reconnectTestRPC lets grabCnx reconnect the producer without a broker. If producerErr is set, the broker rejects
// the PRODUCER command with it.
type reconnectTestRPC struct {
	closeTestRPC
	cnx         internal.Connection
	producerErr error
}

func (r *reconnectTestRPC) LookupService(_ string) (internal.LookupService, error) {
	u, _ := url.Parse("pulsar://localhost:6650")
	return &grabConnMockLookup{result: &internal.LookupResult{LogicalAddr: u, PhysicalAddr: u}}, nil
}

func (r *reconnectTestRPC) RequestOnCnx(ctx context.Context, cnx internal.Connection, id uint64,
	cmd pb.BaseCommand_Type, msg proto.Message) (*internal.RPCResult, error) {
	if cmd == pb.BaseCommand_PRODUCER {
		if r.producerErr != nil {
			return nil, r.producerErr
		}
		return &internal.RPCResult{Cnx: r.cnx, Response: &pb.BaseCommand{
			ProducerSuccess: &pb.CommandProducerSuccess{ProducerName: proto.String("test")},
		}}, nil
	}
	return r.closeTestRPC.RequestOnCnx(ctx, cnx, id, cmd, msg)
}

// peekSignalQueue signals peeked on each Peek until stop is closed, so a test can follow the polls of the send
// timeout.
type peekSignalQueue struct {
	internal.BlockingQueue
	peeked chan struct{}
	stop   chan struct{}
}

func (q *peekSignalQueue) Peek() interface{} {
	select {
	case q.peeked <- struct{}{}:
	case <-q.stop:
	}
	return q.BlockingQueue.Peek()
}

// A send reaches the event loop after Close cancelled the producer context, so it is not written, and the close
// request is still queued. Meanwhile, a reconnect that was already running resends the pending messages, or fails
// them because the broker rejects the producer on its backlog quota, and the send timeout polls them. None of them may
// write or complete that send: Close fails it with ErrProducerClosed before it returns. A caller that retries could
// otherwise duplicate a message the reconnect wrote, and the callback would run on another goroutine, after Close.
func TestSendAfterCloseCancelIsLeftToClose(t *testing.T) {
	for _, tc := range []struct {
		name string
		race func(t *testing.T, p *partitionProducer, rpc *reconnectTestRPC)
	}{
		{"reconnect", func(_ *testing.T, p *partitionProducer, _ *reconnectTestRPC) {
			p.reconnectToBroker(nil)
		}},
		{"backlog quota rejection", func(_ *testing.T, p *partitionProducer, rpc *reconnectTestRPC) {
			rpc.producerErr = errors.New(errMsgProducerBlockedQuotaExceededException + ": backlog quota exceeded")
			p.reconnectToBroker(nil)
		}},
		{"send timeout", func(t *testing.T, p *partitionProducer, _ *reconnectTestRPC) {
			q := &peekSignalQueue{BlockingQueue: p.pendingQueue, peeked: make(chan struct{}), stop: make(chan struct{})}
			defer close(q.stop)
			p.pendingQueue = q
			p.options.SendTimeout = time.Millisecond
			skippedAt := time.Now()
			// The worker exits at its next poll once the producer is closing.
			go p.failTimeoutMessages()
			// Wait for a poll that starts when the send is older than SendTimeout, then for the next one, which starts
			// only after the first has handled every timed out message.
			for {
				awaitSignal(t, q.peeked, "the send timeout to poll")
				if time.Since(skippedAt) > 2*time.Millisecond {
					break
				}
			}
			awaitSignal(t, q.peeked, "the send timeout to poll again")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newNonBatchingTestProducer(t, 1)
			p.backOffPolicyFunc = backoff.NewDefaultBackoff
			conn := &countingWriteConnection{}
			p._setConn(conn)
			rpc := &reconnectTestRPC{cnx: conn}
			p.client.rpcClient = rpc
			p.client.cnxPool = &grabConnMockPool{cnx: conn}
			cbErr := make(chan error, 1)
			p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("late")},
				func(_ MessageID, _ *ProducerMessage, err error) { cbErr <- err })
			require.Len(t, p.dataChan, 1)

			cancelled, releaseClose := holdCloseAfterCancel(p)
			closeDone := runAsync(p.Close)
			awaitSignal(t, cancelled, "Close to cancel the context")

			// Play the event loop: the send reaches it after the context was cancelled.
			p.internalSend(<-p.dataChan)
			tc.race(t, p, rpc)
			select {
			case err := <-cbErr:
				t.Fatalf("the send skipped because of Close was completed with %v", err)
			default:
			}
			require.Zero(t, conn.writes.Load(), "a message sent after Close was written")

			releaseClose()
			playEventLoopClose(t, p)
			awaitSignal(t, closeDone, "Close to return")
			require.ErrorIs(t, <-cbErr, ErrProducerClosed)
			require.Zero(t, conn.writes.Load(), "a message was written after Close")
			require.True(t, p.publishSemaphore.TryAcquire(), "the permit was not released")
		})
	}
}

// A send with an application-provided sequence ID times out, and a later send with the same ID reaches the event loop
// after Close cancelled the producer context, so it is not written. The broker then acknowledges the first send. That
// late receipt must not complete the second send, which Close fails with ErrProducerClosed.
func TestLateReceiptDoesNotCompleteSendSkippedByClose(t *testing.T) {
	p := newNonBatchingTestProducer(t, 2)
	conn := &countingWriteConnection{}
	p._setConn(conn)
	sequenceID := int64(7)

	firstErr := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("first"), SequenceID: &sequenceID},
		func(_ MessageID, _ *ProducerMessage, err error) { firstErr <- err })
	p.internalSend(<-p.dataChan)
	require.EqualValues(t, 1, conn.writes.Load())
	// Time the first send out the way failTimeoutMessages does: take it out of pendingQueue and fail it.
	timedOut := p.pendingQueue.Poll().(*pendingItem)
	for _, sr := range timedOut.sendRequests {
		sr.(*sendRequest).done(nil, ErrSendTimeout)
	}
	timedOut.done(ErrSendTimeout)
	require.ErrorIs(t, <-firstErr, ErrSendTimeout)

	secondErr := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("second"), SequenceID: &sequenceID},
		func(_ MessageID, _ *ProducerMessage, err error) { secondErr <- err })
	cancelled, releaseClose := holdCloseAfterCancel(p)
	closeDone := runAsync(p.Close)
	awaitSignal(t, cancelled, "Close to cancel the context")
	// Play the event loop: the second send reaches it after the context was cancelled.
	p.internalSend(<-p.dataChan)

	p.ReceivedSendReceipt(&pb.CommandSendReceipt{
		SequenceId: proto.Uint64(uint64(sequenceID)),
		MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(1)},
	})
	select {
	case err := <-secondErr:
		t.Fatalf("the late receipt of the first send completed the second one with %v", err)
	default:
	}

	releaseClose()
	playEventLoopClose(t, p)
	awaitSignal(t, closeDone, "Close to return")
	require.ErrorIs(t, <-secondErr, ErrProducerClosed)
	require.EqualValues(t, 1, conn.writes.Load(), "the second send was written")
}

// The producer closes itself with a pending message, a message in the open batch and a send request still in
// dataChan, and the pending message's callback is held. The teardown returns the publish permits right away, but the
// batched and the queued sends keep their share of the client memory limit until each of them fails.
func TestSelfCloseKeepsMemoryOfBatchedAndQueuedSendsUntilTheyFail(t *testing.T) {
	p := newClosableTestProducer(t, 3)
	setTestBatchBuilder(t, p, DefaultBatchBuilder, internalcrypto.NewNoopEncryptor())
	// No event loop runs. The test feeds the batch the way the loop does. Mark the loop as already exited.
	close(p.loopDone)
	memory := p.client.memLimit
	cbEntered, cbRelease := make(chan struct{}), make(chan struct{})
	addPendingSendWithMemory(t, p, 100, func(_ MessageID, _ *ProducerMessage, _ error) {
		close(cbEntered)
		<-cbRelease
	})

	// The batched and the queued callbacks record the memory usage they see.
	usage := make(chan int64, 2)
	record := func(_ MessageID, _ *ProducerMessage, _ error) { usage <- memory.CurrentUsage() }
	p.SendAsync(context.Background(), &ProducerMessage{Payload: make([]byte, 1000)}, record)
	p.internalSend(<-p.dataChan)
	batchedMem := memory.CurrentUsage() - 100
	p.SendAsync(context.Background(), &ProducerMessage{Payload: make([]byte, 2000)}, record)
	queuedMem := memory.CurrentUsage() - 100 - batchedMem
	require.Positive(t, batchedMem)
	require.Positive(t, queuedMem)
	require.Equal(t, 1, p.pendingQueue.Size(), "the batched message must stay in the open batch")
	require.Len(t, p.dataChan, 1)

	selfCloseDone := runAsync(func() { p.doClose(ErrTopicTerminated) })
	awaitSignal(t, cbEntered, "the pending callback to run")

	require.Equal(t, batchedMem+queuedMem, memory.CurrentUsage(),
		"the memory of sends that have not failed yet was released")
	for i := 0; i < 3; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released before the callbacks", i)
	}

	close(cbRelease)
	awaitSignal(t, selfCloseDone, "the self-close to finish")
	// The batched send fails first, then the queued one. Each returns its own memory right before its callback.
	require.Equal(t, queuedMem, <-usage)
	require.Zero(t, <-usage)
	require.Zero(t, memory.CurrentUsage())
}

// A batch of two messages fails to serialize on the event loop, and the first message's callback is held. The
// callbacks run off the loop, and the publish permits of the batch are returned before the first callback, but the
// second message keeps its share of the client memory limit until its own callback, as when the callbacks ran on the
// loop one after another.
func TestBatchErrorKeepsMemoryOfLaterSendsUntilTheirCallbacks(t *testing.T) {
	p := newClosableTestProducer(t, 2)
	setTestBatchBuilder(t, p, DefaultBatchBuilder, &countingEncryptor{})
	memory := p.client.memLimit
	cbEntered, cbRelease := make(chan struct{}), make(chan struct{})
	p.SendAsync(context.Background(), &ProducerMessage{Payload: make([]byte, 1000)},
		func(_ MessageID, _ *ProducerMessage, _ error) {
			close(cbEntered)
			<-cbRelease
		})
	firstMem := memory.CurrentUsage()
	secondUsage := make(chan int64, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: make([]byte, 2000)},
		func(_ MessageID, _ *ProducerMessage, _ error) { secondUsage <- memory.CurrentUsage() })
	secondMem := memory.CurrentUsage() - firstMem
	require.Positive(t, firstMem)
	require.Positive(t, secondMem)

	// No event loop runs. Play the loop: add both messages to the batch, then flush it, which fails in the encryptor.
	p.internalSend(<-p.dataChan)
	p.internalSend(<-p.dataChan)
	p.internalFlushCurrentBatch()
	awaitSignal(t, cbEntered, "the first batch error callback to run")

	require.Equal(t, secondMem, memory.CurrentUsage(), "the memory of a send that has not failed yet was released")
	for i := 0; i < 2; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released before the callbacks", i)
	}

	close(cbRelease)
	select {
	case u := <-secondUsage:
		require.Zero(t, u)
	case <-time.After(5 * time.Second):
		t.Fatal("the second batch error callback did not run")
	}
	p.sendErrorCallbacks.wait()
	require.Zero(t, memory.CurrentUsage())
}

// peekLastHookQueue runs afterPeekLast once, right after PeekLast, so a test can act between internalFlush finding the
// last pending message and taking its lock.
type peekLastHookQueue struct {
	internal.BlockingQueue
	afterPeekLast func()
}

func (q *peekLastHookQueue) PeekLast() interface{} {
	item := q.BlockingQueue.PeekLast()
	if hook := q.afterPeekLast; hook != nil {
		q.afterPeekLast = nil
		hook()
	}
	return item
}

// The event loop handles a Flush and finds a pending message as the last one, just before a receipt, the send timeout
// or a backlog-quota rejection completes that message. The message's callback calls the public Close. The loop must
// not wait for the callback to take the message's lock: that Close needs the event loop or, when the producer closes
// itself at the same time, waits for the teardown, which waits for the event loop to exit.
func TestCallbackClosesProducerWhileLoopFlushesItsMessage(t *testing.T) {
	owners := []struct {
		name     string
		complete func(p *partitionProducer)
	}{
		{"receipt", func(p *partitionProducer) {
			p.ReceivedSendReceipt(&pb.CommandSendReceipt{
				SequenceId: proto.Uint64(1),
				MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(1)},
			})
		}},
		{"send timeout", func(p *partitionProducer) { p.failTimeoutMessages() }},
		{"backlog quota", func(p *partitionProducer) { p.failPendingMessages(ErrProducerBlockedQuotaExceeded) }},
	}
	for _, owner := range owners {
		for _, selfClose := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/selfClose=%v", owner.name, selfClose), func(t *testing.T) {
				p := newClosableTestProducer(t, 1)
				p.options = &ProducerOptions{DisableBatching: true, SendTimeout: time.Millisecond}
				pp := newTestTopLevelProducer(p)
				cbEntered, cbRelease, cbDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
				addPendingSend(t, p, func(_ MessageID, _ *ProducerMessage, _ error) {
					close(cbEntered)
					<-cbRelease
					pp.Close()
					close(cbDone)
				})
				// Once the loop's Flush has found the message, let the owner complete it, and wait until the callback
				// runs before the loop goes on to take the message's lock.
				ownerDone, hookDone := make(chan struct{}), make(chan struct{})
				p.pendingQueue = &peekLastHookQueue{BlockingQueue: p.pendingQueue, afterPeekLast: func() {
					defer close(hookDone)
					go func() {
						defer close(ownerDone)
						owner.complete(p)
					}()
					select {
					case <-cbEntered:
					case <-time.After(5 * time.Second):
						t.Error("the callback did not run")
					}
				}}
				startEventLoop(p)
				flushDone := runAsync(func() { _ = p.Flush() })
				awaitSignal(t, hookDone, "the loop's Flush to find the message while its callback runs")

				var selfCloseDone <-chan struct{}
				if selfClose {
					selfCloseDone = runAsync(func() { p.doClose(ErrTopicTerminated) })
					awaitSignal(t, p.closingCh, "the producer to start closing")
				}
				close(cbRelease)
				awaitSignal(t, cbDone, "the Close called from the callback to return")
				if selfCloseDone != nil {
					awaitSignal(t, selfCloseDone, "the self-close to finish")
				}
				awaitSignal(t, ownerDone, "the owner to complete the message")
				awaitSignal(t, flushDone, "Flush to return")
			})
		}
	}
}

// A batch fails to serialize on the event loop, and its callback is held. Then another send fails the same way. Its
// callback must not start before the first one returns, and it keeps its publish permit until it starts. So with
// MaxPendingMessages=1, a third send is rejected instead of starting one more callback, as when the callbacks ran on
// the loop, but the event loop is not blocked.
func TestSendErrorCallbacksKeepPermitsUntilTheyStart(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	p.options.DisableBlockIfQueueFull = true
	setTestBatchBuilder(t, p, DefaultBatchBuilder, &countingEncryptor{})
	// No event loop runs. Play it: add the send to the batch, then flush the batch, which fails in the encryptor.
	playFailedSend := func() {
		p.internalSend(<-p.dataChan)
		p.internalFlushCurrentBatch()
	}

	firstEntered, firstRelease := make(chan struct{}), make(chan struct{})
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("first")},
		func(_ MessageID, _ *ProducerMessage, _ error) {
			close(firstEntered)
			<-firstRelease
		})
	playFailedSend()
	awaitSignal(t, firstEntered, "the first send error callback to run")

	// The first callback has started, so its permit is free again.
	secondErr := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("second")},
		func(_ MessageID, _ *ProducerMessage, err error) { secondErr <- err })
	require.Len(t, p.dataChan, 1, "the second send did not get the permit back")
	playFailedSend()

	thirdErr := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("third")},
		func(_ MessageID, _ *ProducerMessage, err error) { thirdErr <- err })
	select {
	case err := <-thirdErr:
		require.ErrorIs(t, err, ErrSendQueueIsFull)
	default:
		t.Fatal("a send was accepted while a failed send was still waiting for its callback")
	}
	select {
	case err := <-secondErr:
		t.Fatalf("the second callback ran with %v before the first one returned", err)
	default:
	}

	close(firstRelease)
	select {
	case err := <-secondErr:
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrSendQueueIsFull)
	case <-time.After(5 * time.Second):
		t.Fatal("the second send error callback did not run")
	}
	p.sendErrorCallbacks.wait()
	require.True(t, p.publishSemaphore.TryAcquire(), "the permit was not released")
	require.Zero(t, p.client.memLimit.CurrentUsage())
}

// A send fails to serialize on the event loop while its callback is held: the batch that a Flush makes the loop
// serialize, or a single send that the loop failed just before it handles the Flush. The callbacks run off the loop,
// so the Flush must report the failure instead of success, without waiting for the held callback.
func TestFlushReportsSerializationFailureWithoutWaitingForCallback(t *testing.T) {
	for _, batching := range []bool{true, false} {
		t.Run(fmt.Sprintf("batching=%v", batching), func(t *testing.T) {
			var p *partitionProducer
			enc := &countingEncryptor{}
			if batching {
				p = newClosableTestProducer(t, 1)
				setTestBatchBuilder(t, p, DefaultBatchBuilder, enc)
			} else {
				p = newNonBatchingTestProducer(t, 1)
				p.encryptor = enc
			}
			startEventLoop(p)

			cbErr, cbEntered, cbRelease := make(chan error, 1), make(chan struct{}), make(chan struct{})
			p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("unsent")},
				func(_ MessageID, _ *ProducerMessage, err error) {
					cbErr <- err
					close(cbEntered)
					<-cbRelease
				})
			if !batching {
				// The loop serializes a single send as soon as it takes it.
				awaitSignal(t, cbEntered, "the send error callback to run")
			}

			flushErr := make(chan error, 1)
			go func() { flushErr <- p.Flush() }()
			var err error
			select {
			case err = <-flushErr:
			case <-time.After(5 * time.Second):
				t.Fatal("Flush waited for the send error callback")
			}
			close(cbRelease)
			require.Error(t, err, "Flush reported success for a send that failed")
			require.Equal(t, <-cbErr, err)
			require.EqualValues(t, 1, enc.calls.Load())
			p.Close()
		})
	}
}

func TestRaiseLastSequenceID(t *testing.T) {
	p := &partitionProducer{lastSequenceID: -1}

	// A new or reconnected producer adopts the last sequence id the broker reports.
	p.raiseLastSequenceID(9)
	require.Equal(t, int64(9), p.LastSequenceID())

	// The value never moves backwards, including when the broker reports -1.
	p.raiseLastSequenceID(5)
	p.raiseLastSequenceID(-1)
	require.Equal(t, int64(9), p.LastSequenceID())

	p.raiseLastSequenceID(12)
	require.Equal(t, int64(12), p.LastSequenceID())
}

// TestReceivedSendReceiptKeepsRecoveredLastSequenceID covers a reconnect where the broker already
// persisted sequence ids 8 and 9 before their receipts arrived. The handshake seeds LastSequenceID to 9
// and the producer replays both sends; the duplicate receipt for 8 must complete normally without
// lowering LastSequenceID, including when it is read from the send callback.
func TestReceivedSendReceiptKeepsRecoveredLastSequenceID(t *testing.T) {
	p, q := newReceiptTestProducer()
	p.topic = "persistent://public/default/topic"
	p.raiseLastSequenceID(9)

	seenInCallback, callbackErrs := enqueuePendingSends(p, 8, 9)
	receipt := func(seq uint64) *pb.CommandSendReceipt {
		return &pb.CommandSendReceipt{
			SequenceId: proto.Uint64(seq),
			// The broker answers a duplicate send with ledger and entry id -1.
			MessageId: &pb.MessageIdData{LedgerId: proto.Uint64(^uint64(0)), EntryId: proto.Uint64(^uint64(0))},
		}
	}

	p.ReceivedSendReceipt(receipt(8))
	require.NoError(t, callbackErrs[8])
	require.Equal(t, int64(9), seenInCallback[8], "duplicate receipt must not lower the recovered id")
	require.Equal(t, int64(9), p.LastSequenceID())

	p.ReceivedSendReceipt(receipt(9))
	require.NoError(t, callbackErrs[9])
	require.Equal(t, int64(9), seenInCallback[9])
	require.Equal(t, int64(9), p.LastSequenceID())
	require.Zero(t, q.Size())
}

// TestReceivedSendReceiptNonPersistentDropStoresSequenceID covers a non-persistent topic, where the
// broker also answers with ledger and entry id -1 when it drops a send at its per-connection in-flight
// limit. Non-persistent topics have no deduplication, so that receipt is not a replay and keeps the
// plain store: the callback for custom id 8 observes 8 even though LastSequenceID was 9.
func TestReceivedSendReceiptNonPersistentDropStoresSequenceID(t *testing.T) {
	p, q := newReceiptTestProducer()
	p.topic = "non-persistent://public/default/topic"
	atomic.StoreInt64(&p.lastSequenceID, 9)

	seenInCallback, callbackErrs := enqueuePendingSends(p, 8)
	p.ReceivedSendReceipt(&pb.CommandSendReceipt{
		SequenceId: proto.Uint64(8),
		MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(^uint64(0)), EntryId: proto.Uint64(^uint64(0))},
	})
	require.NoError(t, callbackErrs[8])
	require.Equal(t, int64(8), seenInCallback[8])
	require.Equal(t, int64(8), p.LastSequenceID())
	require.Zero(t, q.Size())
}

// TestReceivedSendReceiptTracksLatestPublishedSequenceID covers ordinary (non-duplicate) receipts:
// LastSequenceID reports the most recently published and acknowledged id, even when explicit
// sequence ids go backwards, e.g. 9 and then 8 with deduplication disabled.
func TestReceivedSendReceiptTracksLatestPublishedSequenceID(t *testing.T) {
	p, q := newReceiptTestProducer()
	seenInCallback, callbackErrs := enqueuePendingSends(p, 9, 8)
	receipt := func(seq, entryID uint64) *pb.CommandSendReceipt {
		return &pb.CommandSendReceipt{
			SequenceId: proto.Uint64(seq),
			MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(3), EntryId: proto.Uint64(entryID)},
		}
	}

	p.ReceivedSendReceipt(receipt(9, 0))
	require.NoError(t, callbackErrs[9])
	require.Equal(t, int64(9), seenInCallback[9])
	require.Equal(t, int64(9), p.LastSequenceID())

	p.ReceivedSendReceipt(receipt(8, 1))
	require.NoError(t, callbackErrs[8])
	require.Equal(t, int64(8), seenInCallback[8])
	require.Equal(t, int64(8), p.LastSequenceID())
	require.Zero(t, q.Size())
}

// A send error that refuses one message fails that message at once with the
// broker's reason and leaves the later messages pending for their receipts.
func TestReceivedSendErrorFailsRefusedMessageAndKeepsProducer(t *testing.T) {
	p, q := newReceiptTestProducer()
	_, callbackErrs := enqueuePendingSends(p, 1, 2)

	p.ReceivedSendError(&pb.CommandSendError{
		SequenceId: proto.Uint64(1),
		Error:      pb.ServerError_NotAllowedError.Enum(),
		Message:    proto.String("delay is larger than the allowed maximum"),
	})
	p.sendErrorCallbacks.wait()

	err := callbackErrs[1]
	require.Error(t, err)
	require.Contains(t, err.Error(), "NotAllowedError")
	require.Contains(t, err.Error(), "delay is larger than the allowed maximum")
	var pulsarErr *Error
	require.ErrorAs(t, err, &pulsarErr)
	require.Equal(t, NotAllowedError, pulsarErr.Result())
	require.NoError(t, callbackErrs[2])
	require.Equal(t, 1, q.Size())

	p.ReceivedSendReceipt(&pb.CommandSendReceipt{
		SequenceId: proto.Uint64(2),
		MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(2)},
	})
	require.NoError(t, callbackErrs[2])
	require.Zero(t, q.Size())
}

// enqueuePendingItem queues one pending item holding a send request per sequence id, sent with
// highestSequenceID as the batch's highest_sequence_id, and records each callback's error.
func enqueuePendingItem(p *partitionProducer, highestSequenceID uint64, seqs ...uint64) map[uint64]error {
	callbackErrs := map[uint64]error{}
	ctx, cancel := context.WithCancel(context.Background())
	pi := &pendingItem{
		ctx: ctx, cancel: cancel, buffer: internal.NewBuffer(1),
		sequenceID: seqs[0], highestSequenceID: highestSequenceID,
		createdAt: time.Now(), sentAt: time.Now(),
	}
	for _, seq := range seqs {
		seq := seq
		pi.sendRequests = append(pi.sendRequests, &sendRequest{
			producer: p, pool: &sync.Pool{}, msg: &ProducerMessage{},
			callbackOnce: &sync.Once{}, publishTime: time.Now(),
			callback: func(_ MessageID, _ *ProducerMessage, err error) {
				callbackErrs[seq] = err
			},
		})
	}
	pi.buffer.Retain()
	p.pendingQueue.Put(pi)
	return callbackErrs
}

// The broker answers a refused batch with the highest_sequence_id the SEND carried, not with the
// batch's first sequence id. The refusal has to fail every message of the batch and leave the
// messages written after it pending for their receipts.
func TestReceivedSendErrorFailsRefusedBatchByHighestSequenceID(t *testing.T) {
	p, q := newReceiptTestProducer()
	batchErrs := enqueuePendingItem(p, 7, 5, 6, 7)
	_, nextErrs := enqueuePendingSends(p, 8)

	p.ReceivedSendError(&pb.CommandSendError{
		SequenceId: proto.Uint64(7),
		Error:      pb.ServerError_NotAllowedError.Enum(),
		Message:    proto.String("delay is larger than the allowed maximum"),
	})
	p.sendErrorCallbacks.wait()

	for _, seq := range []uint64{5, 6, 7} {
		require.Error(t, batchErrs[seq])
		require.Same(t, batchErrs[5], batchErrs[seq])
	}
	require.Equal(t, 1, q.Size())

	p.ReceivedSendReceipt(&pb.CommandSendReceipt{
		SequenceId: proto.Uint64(8),
		MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(8)},
	})
	require.NoError(t, nextErrs[8])
	require.Zero(t, q.Size())
}

// The broker refuses a message at once but sends its receipt only after persisting, so the
// refusal of a message usually arrives before the receipts of the messages written before it.
// The refused message is failed when it reaches the head, and the receipt of the message before
// it completes normally instead of looking ahead of the head.
func TestReceivedSendErrorAheadOfEarlierReceiptFailsAtHead(t *testing.T) {
	p, q := newReceiptTestProducer()
	_, callbackErrs := enqueuePendingSends(p, 1, 2)

	// Message 2 is refused while message 1 is still waiting for its receipt.
	p.ReceivedSendError(&pb.CommandSendError{
		SequenceId: proto.Uint64(2),
		Error:      pb.ServerError_NotAllowedError.Enum(),
		Message:    proto.String("delay is larger than the allowed maximum"),
	})
	require.Equal(t, 2, q.Size())
	require.Nil(t, callbackErrs[1])
	require.Nil(t, callbackErrs[2])

	// The receipt of message 1 completes it, and message 2 fails as it reaches the head.
	p.ReceivedSendReceipt(&pb.CommandSendReceipt{
		SequenceId: proto.Uint64(1),
		MessageId:  &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(1)},
	})
	p.sendErrorCallbacks.wait()

	require.NoError(t, callbackErrs[1])
	require.Error(t, callbackErrs[2])
	require.Contains(t, callbackErrs[2].Error(), "delay is larger than the allowed maximum")
	require.Zero(t, q.Size())
}

// A refused message's callback runs off the connection's read goroutine: the read goroutine must
// not wait for a callback that blocks, which would stall every producer on the connection.
func TestReceivedSendErrorRunsCallbackOffTheReadGoroutine(t *testing.T) {
	p, q := newReceiptTestProducer()
	cbEntered, cbRelease := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	pi := &pendingItem{
		ctx: ctx, cancel: cancel, buffer: internal.NewBuffer(1),
		sequenceID: 1, highestSequenceID: 1, createdAt: time.Now(), sentAt: time.Now(),
		sendRequests: []interface{}{&sendRequest{
			producer: p, pool: &sync.Pool{}, msg: &ProducerMessage{},
			callbackOnce: &sync.Once{}, publishTime: time.Now(),
			callback: func(_ MessageID, _ *ProducerMessage, _ error) {
				close(cbEntered)
				<-cbRelease
			},
		}},
	}
	pi.buffer.Retain()
	q.Put(pi)

	sendErrorDone := runAsync(func() {
		p.ReceivedSendError(&pb.CommandSendError{
			SequenceId: proto.Uint64(1),
			Error:      pb.ServerError_NotAllowedError.Enum(),
			Message:    proto.String("delay is larger than the allowed maximum"),
		})
	})
	awaitSignal(t, cbEntered, "the refused message callback to run")
	awaitSignal(t, sendErrorDone, "ReceivedSendError to return while the callback runs")
	require.Zero(t, q.Size())

	close(cbRelease)
	p.sendErrorCallbacks.wait()
	require.Zero(t, pi.buffer.RefCnt())
	require.ErrorIs(t, pi.ctx.Err(), context.Canceled)
}

// The callback of a refused message may close the producer. It runs on the send error callbacks
// goroutine, so Close does not wait for a response only the connection's read goroutine can
// receive, and it still completes.
func TestRefusedMessageCallbackClosesProducer(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	pp := newTestTopLevelProducer(p)
	startEventLoop(p)
	cbErr := make(chan error, 1)
	addPendingSend(t, p, func(_ MessageID, _ *ProducerMessage, err error) {
		pp.Close()
		cbErr <- err
	})

	p.ReceivedSendError(&pb.CommandSendError{
		SequenceId: proto.Uint64(1),
		Error:      pb.ServerError_NotAllowedError.Enum(),
		Message:    proto.String("delay is larger than the allowed maximum"),
	})

	select {
	case err := <-cbErr:
		var pulsarErr *Error
		require.ErrorAs(t, err, &pulsarErr)
		require.Equal(t, NotAllowedError, pulsarErr.Result())
	case <-time.After(5 * time.Second):
		t.Fatal("Close called from the refused message callback did not return")
	}
}

// A batch is sent with highest_sequence_id and the pending item records it, so a refusal the
// broker sends for that id fails every message of the batch.
func TestReceivedSendErrorFailsRefusedBatchSentWithHighestSequenceID(t *testing.T) {
	p := newClosableTestProducer(t, 4)
	cnx := &frameRecordingConnection{}
	p._setConn(cnx)
	setTestBatchBuilder(t, p, DefaultBatchBuilder, internalcrypto.NewNoopEncryptor())

	const messages = 3
	results := make(chan error, messages)
	for i := 0; i < messages; i++ {
		p.SendAsync(context.Background(), &ProducerMessage{Payload: []byte("batched")},
			func(_ MessageID, _ *ProducerMessage, err error) { results <- err })
		p.internalSend(<-p.dataChan)
	}
	p.internalFlushCurrentBatch()

	require.Len(t, cnx.sends, 1)
	require.Equal(t, uint64(0), cnx.sends[0].GetSequenceId())
	require.Equal(t, uint64(messages-1), cnx.sends[0].GetHighestSequenceId())
	require.Equal(t, 1, p.pendingQueue.Size())
	item := p.pendingQueue.Peek().(*pendingItem)
	require.Equal(t, uint64(0), item.sequenceID)
	require.Equal(t, uint64(messages-1), item.highestSequenceID)

	p.ReceivedSendError(&pb.CommandSendError{
		SequenceId: proto.Uint64(messages - 1),
		Error:      pb.ServerError_NotAllowedError.Enum(),
		Message:    proto.String("delay is larger than the allowed maximum"),
	})
	p.sendErrorCallbacks.wait()
	require.Zero(t, p.pendingQueue.Size())

	for i := 0; i < messages; i++ {
		select {
		case err := <-results:
			var pulsarErr *Error
			require.ErrorAs(t, err, &pulsarErr)
			require.Equal(t, NotAllowedError, pulsarErr.Result())
			require.Contains(t, err.Error(), "delay is larger than the allowed maximum")
		case <-time.After(5 * time.Second):
			t.Fatalf("callback %d of %d was never invoked", i+1, messages)
		}
	}
	for i := 0; i < 4; i++ {
		require.True(t, p.publishSemaphore.TryAcquire(), "permit %d was not released", i)
	}
}

func newReceiptTestProducer() (*partitionProducer, internal.BlockingQueue) {
	q := internal.NewBlockingQueue(2)
	p := &partitionProducer{
		pendingQueue:   q,
		options:        &ProducerOptions{},
		log:            plog.DefaultNopLogger(),
		metrics:        internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()).GetLeveledMetrics("topic"),
		lastSequenceID: -1,
	}
	p.setProducerState(producerReady)
	return p, q
}

// enqueuePendingSends queues one single-message pending item per sequence id and records, per id,
// the error and the LastSequenceID observed in its send callback.
func enqueuePendingSends(p *partitionProducer, seqs ...uint64) (map[uint64]int64, map[uint64]error) {
	seenInCallback := map[uint64]int64{}
	callbackErrs := map[uint64]error{}
	for _, seq := range seqs {
		seq := seq
		ctx, cancel := context.WithCancel(context.Background())
		sr := &sendRequest{
			producer: p, pool: &sync.Pool{}, msg: &ProducerMessage{},
			callbackOnce: &sync.Once{}, publishTime: time.Now(),
			callback: func(_ MessageID, _ *ProducerMessage, err error) {
				seenInCallback[seq] = p.LastSequenceID()
				callbackErrs[seq] = err
			},
		}
		pi := &pendingItem{
			ctx: ctx, cancel: cancel, buffer: internal.NewBuffer(1),
			sequenceID: seq, createdAt: time.Now(), sentAt: time.Now(),
			sendRequests: []interface{}{sr},
		}
		pi.buffer.Retain()
		p.pendingQueue.Put(pi)
	}
	return seenInCallback, callbackErrs
}

func TestReceivedSendReceiptUpdatesLastSequenceIDToHighest(t *testing.T) {
	for _, tc := range []struct {
		name            string
		highest         *uint64
		expectedLastSeq int64
	}{
		// A batch of sequence ids 5..7 is acknowledged with highest_sequence_id 7.
		{name: "highest echoed by broker", highest: proto.Uint64(7), expectedLastSeq: 7},
		// Without highest_sequence_id the first sequence id of the item is used.
		{name: "highest not echoed", highest: nil, expectedLastSeq: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := internal.NewBlockingQueue(1)
			p := &partitionProducer{
				pendingQueue:   q,
				lastSequenceID: -1,
				options:        &ProducerOptions{SendTimeout: time.Minute},
				log:            plog.DefaultNopLogger(),
				metrics:        internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()).GetLeveledMetrics("topic"),
			}
			p.setProducerState(producerReady)
			memory := internal.NewMemoryLimitController(1024, 0)
			semaphore := internal.NewSemaphore(2)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			require.True(t, semaphore.TryAcquire())
			memory.ForceReserveMemory(10)
			p.metrics.MessagesPending.Inc()
			p.metrics.BytesPending.Add(10)
			var result error
			req := &sendRequest{
				producer: p, pool: &sync.Pool{}, msg: &ProducerMessage{},
				callbackOnce: &sync.Once{}, publishTime: time.Now(),
				semaphore: semaphore, memLimit: memory, reservedMem: 10,
				callback: func(_ MessageID, _ *ProducerMessage, err error) { result = err },
			}
			pi := &pendingItem{
				ctx: ctx, cancel: cancel, buffer: internal.NewBuffer(1), sequenceID: 5,
				sentAt: time.Now(), sendRequests: []interface{}{req},
			}
			pi.buffer.Retain()
			q.Put(pi)

			p.ReceivedSendReceipt(&pb.CommandSendReceipt{
				SequenceId:        proto.Uint64(5),
				HighestSequenceId: tc.highest,
				MessageId:         &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(7)},
			})

			require.NoError(t, result)
			require.Equal(t, tc.expectedLastSeq, p.LastSequenceID())
		})
	}
}

// frameRecordingConnection records the SEND commands written to the connection, and the size of
// each message's metadata and payload, which the broker limits to the max message size.
type frameRecordingConnection struct {
	dummyConnection
	sends     []*pb.CommandSend
	metadatas []*pb.MessageMetadata
	msgSizes  []int
}

func (c *frameRecordingConnection) WriteData(_ context.Context, data internal.Buffer) {
	frame := data.ReadableSlice()
	cmdSize := binary.BigEndian.Uint32(frame[4:8])
	cmd := &pb.BaseCommand{}
	if err := proto.Unmarshal(frame[8:8+cmdSize], cmd); err != nil {
		panic(err)
	}
	c.sends = append(c.sends, cmd.GetSend())
	// [TOTAL_SIZE] [CMD_SIZE][CMD] [MAGIC_NUMBER][CHECKSUM] [METADATA_SIZE][METADATA] [PAYLOAD]
	c.msgSizes = append(c.msgSizes, len(frame)-8-int(cmdSize)-2-4-4)
	metadataStart := 8 + cmdSize + 2 + 4 + 4
	metadataSize := binary.BigEndian.Uint32(frame[metadataStart-4 : metadataStart])
	metadata := &pb.MessageMetadata{}
	if err := proto.Unmarshal(frame[metadataStart:metadataStart+metadataSize], metadata); err != nil {
		panic(err)
	}
	c.metadatas = append(c.metadatas, metadata)
}

func newSequenceTestProducer(t *testing.T, cnx internal.Connection) *partitionProducer {
	metrics := internal.NewMetricsProvider(4, nil, prometheus.NewRegistry())
	p := &partitionProducer{
		client:              &client{metrics: metrics},
		ctx:                 context.Background(),
		pendingQueue:        internal.NewBlockingQueue(10),
		lastSequenceID:      -1,
		options:             &ProducerOptions{SendTimeout: time.Minute},
		log:                 plog.DefaultNopLogger(),
		metrics:             metrics.GetLeveledMetrics("topic"),
		compressionProvider: compression.NewNoopProvider(),
		encryptor:           internalcrypto.NewNoopEncryptor(),
		sequenceIDGenerator: new(uint64),
	}
	p._setConn(cnx)
	p.setProducerState(producerReady)
	var err error
	p.batchBuilder, err = internal.NewBatchBuilder(10, 128*1024, uint32(cnx.GetMaxMessageSize()), "producer", 1,
		pb.CompressionType_NONE, compression.Level(0), buffersPool, metrics, p.log, p.encryptor)
	require.NoError(t, err)
	return p
}

// prepareSend runs the part of SendAsync that happens on the caller's goroutine, before the
// request is handed to the producer event loop.
func prepareSend(t *testing.T, p *partitionProducer, msg *ProducerMessage, flushImmediately bool) *sendRequest {
	return prepareSendWithSchemaVersion(t, p, msg, flushImmediately, nil)
}

func prepareSendWithSchemaVersion(t *testing.T, p *partitionProducer, msg *ProducerMessage, flushImmediately bool,
	schemaVersion []byte) *sendRequest {
	sr := &sendRequest{
		pool: &sync.Pool{}, msg: msg, producer: p, callbackOnce: &sync.Once{},
		flushImmediately: flushImmediately, publishTime: time.Now(), chunkID: -1,
		uncompressedPayload: msg.Payload, uncompressedSize: int64(len(msg.Payload)),
		schemaVersion: schemaVersion,
	}
	p.updateMetaData(sr)
	require.NoError(t, p.updateChunkInfo(sr))
	return sr
}

// A send prepared on the caller's goroutine can reach the event loop after a later send. The
// sequence ids must still go out in increasing order, or the broker's deduplication drops the
// message whose id is below a batch's highest_sequence_id that it has already persisted.
func TestSequenceIDsOnTheWireAreMonotonicWhenUnbatchedSendIsDelayed(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)

	// Message 0 is buffered in the batch.
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("batched")}, false))

	// A delayed message is prepared, but pauses before it reaches the event loop.
	delayed := prepareSend(t, p, &ProducerMessage{Payload: []byte("delayed"), DeliverAfter: time.Minute}, false)
	require.False(t, delayed.sendAsBatch)

	// A synchronous send joins the batch and flushes it.
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("sync")}, true))

	// The delayed message reaches the event loop.
	p.internalSend(delayed)

	require.Len(t, cnx.sends, 2)
	var previousHighest int64 = -1
	for i, send := range cnx.sends {
		lowest := int64(send.GetSequenceId())
		highest := lowest
		if send.HighestSequenceId != nil {
			highest = int64(send.GetHighestSequenceId())
		}
		require.Greater(t, lowest, previousHighest,
			"send %d has sequence ids [%d, %d] after a send with highest sequence id %d",
			i, lowest, highest, previousHighest)
		previousHighest = highest
	}
	require.Equal(t, uint64(2), cnx.sends[1].GetSequenceId())
}

// Buffered batch messages are written before an unbatched send, so a batch never carries
// sequence ids lower than an unbatched send written before it.
func TestUnbatchedSendFlushesBufferedBatchFirst(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)

	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("batched")}, false))
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("delayed"), DeliverAfter: time.Minute}, false))
	p.internalFlushCurrentBatch()

	require.Len(t, cnx.sends, 2)
	require.Equal(t, uint64(0), cnx.sends[0].GetSequenceId())
	require.Equal(t, int32(1), cnx.sends[0].GetNumMessages())
	require.Equal(t, uint64(1), cnx.sends[1].GetSequenceId())
}

// A sequence id set by the application is used as is, whichever path the message takes.
func TestExplicitSequenceIDIsKeptForUnbatchedSend(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)

	id := int64(42)
	p.internalSend(prepareSend(t, p,
		&ProducerMessage{Payload: []byte("delayed"), DeliverAfter: time.Minute, SequenceID: &id}, false))
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("auto"), DeliverAfter: time.Minute}, false))

	require.Len(t, cnx.sends, 2)
	require.Equal(t, uint64(42), cnx.sends[0].GetSequenceId())
	require.Equal(t, uint64(43), cnx.sends[1].GetSequenceId())
}

// An automatic id and an application-provided id 100 share a batch, which goes out with sequence id 0
// and highest_sequence_id 100. With deduplication the broker then drops any id up to 100 from the
// producer as a duplicate, so the automatic id of the next message must be above 100.
func TestAutomaticSequenceIDAfterApplicationProvidedIDInBatch(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)

	id := int64(100)
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("auto")}, false))
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("explicit"), SequenceID: &id}, false))
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("delayed"), DeliverAfter: time.Minute}, false))

	require.Len(t, cnx.sends, 2)
	require.Equal(t, int32(2), cnx.sends[0].GetNumMessages())
	require.Equal(t, uint64(0), cnx.sends[0].GetSequenceId())
	require.Equal(t, uint64(100), cnx.sends[0].GetHighestSequenceId())
	require.Equal(t, uint64(101), cnx.sends[1].GetSequenceId(),
		"the broker would drop an automatic id up to 100 as a duplicate")
}

// An automatic id taken on the event loop after an application-provided one is above it, whether
// the message with the application-provided id is batched or not. A chunking producer takes its ids
// before the request is enqueued, where an application-provided id leaves the automatic ids as they
// are (see TestChunkingProducerExplicitSequenceIDHeldBeforeEnqueue).
func TestAutomaticSequenceIDFollowsApplicationProvidedID(t *testing.T) {
	for _, tc := range []struct {
		name         string
		chunking     bool
		deliverAfter time.Duration // of the message with the application-provided id
		autoID       uint64        // of the message sent after it
	}{
		{name: "batched", autoID: 101},
		{name: "unbatched", deliverAfter: time.Minute, autoID: 101},
		{name: "chunking", chunking: true, autoID: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cnx := &frameRecordingConnection{}
			p := newSequenceTestProducer(t, cnx)
			if tc.chunking {
				p.options.EnableChunking = true
				p.options.DisableBatching = true
			}

			id := int64(100)
			p.internalSend(prepareSend(t, p,
				&ProducerMessage{Payload: []byte("explicit"), SequenceID: &id, DeliverAfter: tc.deliverAfter}, false))
			p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("auto"), DeliverAfter: time.Minute}, false))

			require.Len(t, cnx.sends, 2)
			require.Equal(t, uint64(100), cnx.sends[0].GetSequenceId())
			require.Equal(t, tc.autoID, cnx.sends[1].GetSequenceId())
		})
	}
}

// An application-provided id at or below the next automatic id, or a negative one, leaves the
// automatic ids as they are.
func TestApplicationProvidedSequenceIDDoesNotLowerAutomaticIDs(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)
	*p.sequenceIDGenerator = 10

	for _, id := range []int64{3, 9, -2} {
		id := id
		p.internalSend(prepareSend(t, p,
			&ProducerMessage{Payload: []byte("explicit"), SequenceID: &id, DeliverAfter: time.Minute}, false))
	}
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("auto"), DeliverAfter: time.Minute}, false))

	require.Len(t, cnx.sends, 4)
	require.Equal(t, uint64(10), cnx.sends[3].GetSequenceId())
}

// exactFitPayloadSize returns the payload size that, with the metadata of msg carrying sequence id
// seqID, makes a message of exactly the connection's max message size.
func exactFitPayloadSize(p *partitionProducer, msg *ProducerMessage, seqID uint64) int {
	maxSize := int(p._getConn().GetMaxMessageSize())
	size := maxSize
	if msg.Payload == nil {
		msg.Payload = []byte{} // a nil payload would mark the metadata null_value
	}
	for i := 0; i < 3; i++ { // the uncompressed size field depends on the payload size
		mm := p.genMetadata(msg, size, time.Time{})
		mm.SequenceId = proto.Uint64(seqID)
		size = maxSize - proto.Size(mm)
	}
	return size
}

// A chunking producer takes the automatic sequence id when it sizes the chunks, so the id on the
// wire is the one the size was computed for. A message that fits exactly with id 127 is sent whole
// with id 127, even when a send prepared after it reaches the event loop first and takes 128, whose
// varint is one byte longer.
func TestChunkSizingUsesTheAutomaticSequenceIDItSends(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)
	p.options.EnableChunking = true
	p.options.DisableBatching = true
	*p.sequenceIDGenerator = 127

	msg := &ProducerMessage{}
	msg.Payload = make([]byte, exactFitPayloadSize(p, msg, 127))
	var sendErr error
	sr := prepareSend(t, p, msg, false)
	sr.callback = func(_ MessageID, _ *ProducerMessage, err error) { sendErr = err }
	require.Equal(t, 1, sr.totalChunks)

	// A send prepared later reaches the event loop first.
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("intervening")}, false))
	require.Len(t, cnx.sends, 1)
	require.Equal(t, uint64(128), cnx.sends[0].GetSequenceId())

	p.internalSend(sr)

	require.NoError(t, sendErr)
	require.Len(t, cnx.sends, 2)
	require.Equal(t, uint64(127), cnx.sends[1].GetSequenceId())
	require.Equal(t, int(cnx.GetMaxMessageSize()), cnx.msgSizes[1])
}

// A sequence id set by the application is known when the chunks are sized, so a message that fits
// exactly with it is still sent as a single message.
func TestChunkSizingIsExactForExplicitSequenceID(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)
	p.options.EnableChunking = true
	p.options.DisableBatching = true

	id := int64(128)
	msg := &ProducerMessage{SequenceID: &id}
	msg.Payload = make([]byte, exactFitPayloadSize(p, msg, uint64(id)))
	var sendErr error
	sr := prepareSend(t, p, msg, false)
	sr.callback = func(_ MessageID, _ *ProducerMessage, err error) { sendErr = err }
	require.Equal(t, 1, sr.totalChunks)

	p.internalSend(sr)

	require.NoError(t, sendErr)
	require.Len(t, cnx.sends, 1)
	require.Equal(t, uint64(id), cnx.sends[0].GetSequenceId())
	require.Equal(t, int(cnx.GetMaxMessageSize()), cnx.msgSizes[0])
}

// A chunking producer takes sequence ids before the request is enqueued, so a send with an
// application-provided id can pause there while an automatic send prepared after it is written
// first. If the application-provided id 100 raised the automatic ids, the automatic send would go
// out with 101 before 100, and with deduplication the broker would drop the fresh 100 as a
// duplicate. The automatic send keeps the id it has without the application-provided one.
func TestChunkingProducerExplicitSequenceIDHeldBeforeEnqueue(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)
	p.options.EnableChunking = true
	p.options.DisableBatching = true

	// The send with id 100 has its metadata prepared, then pauses before it is enqueued.
	id := int64(100)
	held := prepareSend(t, p, &ProducerMessage{Payload: []byte("explicit"), SequenceID: &id}, false)

	// An automatic send is prepared and written meanwhile.
	p.internalSend(prepareSend(t, p, &ProducerMessage{Payload: []byte("auto")}, false))

	// The held send is enqueued and written.
	p.internalSend(held)

	ids := make([]uint64, 0, len(cnx.sends))
	for _, send := range cnx.sends {
		ids = append(ids, send.GetSequenceId())
	}
	require.Equal(t, []uint64{0, 100}, ids)
}

// A chunking producer with a single queue slot must send a message that fits exactly in one frame:
// planning it as two chunks would need two permits and fail with ErrSendQueueIsFull on an empty queue.
func TestChunkingProducerSendsExactFitMessageWithOneQueueSlot(t *testing.T) {
	cnx := &frameRecordingConnection{}
	p := newSequenceTestProducer(t, cnx)
	p.options.EnableChunking = true
	p.options.DisableBatching = true
	p.options.MaxPendingMessages = 1
	p.options.DisableBlockIfQueueFull = true
	p.publishSemaphore = internal.NewSemaphore(1)
	p.client.memLimit = internal.NewMemoryLimitController(64*1024*1024, 0)

	msg := &ProducerMessage{}
	msg.Payload = make([]byte, exactFitPayloadSize(p, msg, 0))
	var sendErr error
	sr := prepareSend(t, p, msg, false)
	sr.ctx = context.Background()
	sr.callback = func(_ MessageID, _ *ProducerMessage, err error) { sendErr = err }

	require.NoError(t, p.reserveResources(sr))
	require.Equal(t, 1, sr.totalChunks)
	p.internalSend(sr)

	require.NoError(t, sendErr)
	require.Len(t, cnx.sends, 1)
	require.Equal(t, uint64(0), cnx.sends[0].GetSequenceId())
	require.Equal(t, int(cnx.GetMaxMessageSize()), cnx.msgSizes[0])
}

func TestSendCarriesSchemaVersionInMetadata(t *testing.T) {
	schemaVersion := []byte{0, 0, 0, 0, 0, 0, 0, 3}
	tests := []struct {
		name    string
		options func(*ProducerOptions)
		msg     *ProducerMessage
	}{
		{name: "batched", msg: &ProducerMessage{Payload: []byte("m")}},
		{
			name:    "batching disabled",
			options: func(o *ProducerOptions) { o.DisableBatching = true },
			msg:     &ProducerMessage{Payload: []byte("m")},
		},
		{
			name: "delayed delivery on a batching producer",
			msg:  &ProducerMessage{Payload: []byte("m"), DeliverAfter: time.Minute},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cnx := &frameRecordingConnection{}
			p := newSequenceTestProducer(t, cnx)
			if tt.options != nil {
				tt.options(p.options)
			}

			p.internalSend(prepareSendWithSchemaVersion(t, p, tt.msg, true, schemaVersion))

			require.Len(t, cnx.metadatas, 1)
			require.Equal(t, schemaVersion, cnx.metadatas[0].GetSchemaVersion())
		})
	}
}

// The producer sizes the chunks with the schema version in the metadata. Otherwise it would send
// a message one byte over the limit whole, in a frame above the max message size.
func TestChunkSizingCountsSchemaVersion(t *testing.T) {
	schemaVersion := []byte{0, 0, 0, 0, 0, 0, 0, 3}
	schemaVersionFieldSize := proto.Size(&pb.MessageMetadata{SchemaVersion: schemaVersion})

	for _, tt := range []struct {
		name           string
		extraBytes     int
		expectedChunks int
	}{
		{name: "fits exactly", extraBytes: 0, expectedChunks: 1},
		{name: "one byte over", extraBytes: 1, expectedChunks: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cnx := &frameRecordingConnection{}
			p := newSequenceTestProducer(t, cnx)
			p.options.EnableChunking = true
			p.options.DisableBatching = true

			msg := &ProducerMessage{}
			msg.Payload = make([]byte, exactFitPayloadSize(p, msg, 0)-schemaVersionFieldSize+tt.extraBytes)
			sr := prepareSendWithSchemaVersion(t, p, msg, false, schemaVersion)
			require.Equal(t, tt.expectedChunks, sr.totalChunks)

			p.internalSend(sr)

			require.Len(t, cnx.metadatas, tt.expectedChunks)
			for i, metadata := range cnx.metadatas {
				require.Equal(t, schemaVersion, metadata.GetSchemaVersion(), "chunk %d", i)
			}
			if tt.expectedChunks == 1 {
				require.Equal(t, int(cnx.GetMaxMessageSize()), cnx.msgSizes[0])
			}
		})
	}
}
