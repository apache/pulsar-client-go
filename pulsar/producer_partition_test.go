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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/compression"
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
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
					semaphore: semaphore, memLimit: memory, reservedMem: 10,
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

// newClosableTestProducer builds a ready partitionProducer that can run its event loop and doClose without a broker.
func newClosableTestProducer(t *testing.T, maxPending int) *partitionProducer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p := &partitionProducer{
		client: &client{
			rpcClient: &closeTestRPC{},
			memLimit:  internal.NewMemoryLimitController(1<<20, 0),
		},
		topic:            "topic",
		log:              plog.DefaultNopLogger(),
		options:          &ProducerOptions{},
		dataChan:         make(chan *sendRequest, maxPending),
		cmdChan:          make(chan interface{}, 10),
		closedCh:         make(chan struct{}),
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

// Close passes its state check, then the producer starts closing itself. While the close RPC is in flight, Close
// queues its request. The event loop must still be running to take it, so Close returns.
func TestCloseQueuedDuringSelfCloseRPCReturns(t *testing.T) {
	p := newClosableTestProducer(t, 1)
	rpc := &closeTestRPC{closeEntered: make(chan struct{}), closeRelease: make(chan struct{})}
	p.client.rpcClient = rpc
	go p.runEventsLoop()

	// Close calls cancelFunc right after its state check. Hold it there.
	cancelEntered, cancelRelease := make(chan struct{}), make(chan struct{})
	cancel := p.cancelFunc
	p.cancelFunc = func() {
		close(cancelEntered)
		<-cancelRelease
		cancel()
	}

	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		p.Close()
	}()
	awaitSignal(t, cancelEntered, "Close to pass its state check")

	selfCloseDone := make(chan struct{})
	go func() {
		defer close(selfCloseDone)
		p.doClose(ErrTopicTerminated)
	}()
	awaitSignal(t, rpc.closeEntered, "the self-close RPC to start")

	close(cancelRelease)
	awaitSignal(t, closeDone, "Close to return while the self-close RPC is in flight")

	close(rpc.closeRelease)
	awaitSignal(t, selfCloseDone, "the self-close to finish")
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
	sends    []*pb.CommandSend
	msgSizes []int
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
		encryptor:           crypto.NewNoopEncryptor(),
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
	sr := &sendRequest{
		pool: &sync.Pool{}, msg: msg, producer: p, callbackOnce: &sync.Once{},
		flushImmediately: flushImmediately, publishTime: time.Now(), chunkID: -1,
		uncompressedPayload: msg.Payload, uncompressedSize: int64(len(msg.Payload)),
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
