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

package pulsarv5

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTransactionLifecycle(t *testing.T) {
	c := newTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	txn, err := c.NewTransaction(ctx, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, TransactionStateOpen, txn.State())
	require.NoError(t, txn.Commit(ctx))
	assert.Equal(t, TransactionStateCommitted, txn.State())
	assert.ErrorIs(t, txn.Commit(ctx), ErrTransactionConflict)

	txn, err = c.NewTransaction(ctx, time.Minute)
	require.NoError(t, err)
	require.NoError(t, txn.Abort(ctx))
	assert.Equal(t, TransactionStateAborted, txn.State())
	assert.ErrorIs(t, txn.Commit(ctx), ErrTransactionConflict)

	txn, err = c.NewTransaction(ctx, time.Second)
	require.NoError(t, err)
	time.Sleep(2 * time.Second)
	assert.Equal(t, TransactionStateTimedOut, txn.State())
	assert.ErrorIs(t, txn.Commit(ctx), ErrTransactionConflict)
}

// txnSendFixture is a pinned topic with a producer and a stream consumer at Earliest.
type txnSendFixture struct {
	c        *Client
	topic    string
	producer *Producer[string]
	consumer *StreamConsumer[string]
}

// newTxnSendFixture makes a txnSendFixture on a new topic with the given number of segments.
func newTxnSendFixture(t *testing.T, segments int, po ProducerOptions) *txnSendFixture {
	t.Helper()
	c := newTestClient(t)
	topic := newTopicName(t, "txn-send")
	createScalableTopic(t, topic, segments)
	pinSegments(t, c, topic)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	consumer := subscribeStringStream(ctx, t, c, StreamConsumerOptions{
		Topic: topic, Subscription: "sub", InitialPosition: SubscriptionPositionEarliest,
	})
	po.Topic = topic
	p, err := NewProducer(ctx, c, StringSchema(), po)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return &txnSendFixture{c: c, topic: topic, producer: p, consumer: consumer}
}

// quietPeriod is how long a consumer is given to receive the messages that must not arrive.
const quietPeriod = 2 * time.Second

// receiveFor returns the values that s receives within d, until a Receive times out.
func receiveFor(t *testing.T, s *StreamConsumer[string], d time.Duration) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	var got []string
	for {
		m, err := s.Receive(ctx)
		if err != nil {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			return got
		}
		v, err := m.Value()
		require.NoError(t, err)
		got = append(got, v)
	}
}

// receiveAll receives n values from s, each within 10 s, and returns them with the values that s
// receives within quietPeriod after them, which delivering each message once leaves empty. It
// acknowledges each message cumulatively: the controller gives the subscription the children of a
// split segment only once the segment is acknowledged to its end.
func receiveAll(t *testing.T, s *StreamConsumer[string], n int) []string {
	t.Helper()
	got := make([]string, 0, n)
	for len(got) < n {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		m, err := s.Receive(ctx)
		if err == nil {
			err = s.AckCumulative(ctx, m.ID())
		}
		cancel()
		require.NoError(t, err, "received and acknowledged %d of %d messages", len(got), n)
		v, err := m.Value()
		require.NoError(t, err)
		got = append(got, v)
	}
	return append(got, receiveFor(t, s, quietPeriod)...)
}

func (f *txnSendFixture) begin(t *testing.T) *Transaction {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	txn, err := f.c.NewTransaction(ctx, time.Minute)
	require.NoError(t, err)
	return txn
}

// sendKeyed sends the values txn-<i> with the keys k-<i> in txn, for i from from to to-1, waiting for
// each send. It returns the values, and the segment of each published message.
func (f *txnSendFixture) sendKeyed(t *testing.T, txn *Transaction, from, to int) ([]string, []int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	want := make([]string, 0, to-from)
	segs := make([]int64, 0, to-from)
	for i := from; i < to; i++ {
		v := fmt.Sprintf("txn-%d", i)
		id, err := f.producer.Send(ctx, &ProducerMessage[string]{Key: fmt.Sprintf("k-%d", i), Value: v, Transaction: txn})
		require.NoError(t, err)
		want = append(want, v)
		segs = append(segs, id.segment())
	}
	return want, segs
}

func TestTransactionalSendCommit(t *testing.T) {
	f := newTxnSendFixture(t, 2, ProducerOptions{})
	txn := f.begin(t)
	want, _ := f.sendKeyed(t, txn, 0, 10)
	assert.Empty(t, receiveFor(t, f.consumer, time.Second), "nothing is delivered before the commit")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, txn.Commit(ctx))

	got := receiveFor(t, f.consumer, 10*time.Second)
	sort.Strings(got)
	sort.Strings(want)
	assert.Equal(t, want, got, "every message arrives exactly once")
}

func TestTransactionalSendAbort(t *testing.T) {
	f := newTxnSendFixture(t, 2, ProducerOptions{})
	txn := f.begin(t)
	f.sendKeyed(t, txn, 0, 10)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, txn.Abort(ctx))
	_, err := f.producer.Send(ctx, &ProducerMessage[string]{Key: "plain", Value: "plain"})
	require.NoError(t, err)

	assert.Equal(t, []string{"plain"}, receiveFor(t, f.consumer, 5*time.Second), "only the plain message is delivered")
}

// skipBrokerBefore skips t against a broker older than major.minor, for the reason why.
func skipBrokerBefore(t *testing.T, major, minor int, why string) {
	t.Helper()
	data := adminDo(t, http.MethodGet, "/admin/v2/brokers/version", nil, http.StatusOK)
	v := strings.Trim(strings.TrimSpace(string(data)), `"`)
	var gotMajor, gotMinor int
	_, err := fmt.Sscanf(v, "%d.%d", &gotMajor, &gotMinor)
	require.NoError(t, err, "broker version %q", v)
	if gotMajor < major || gotMajor == major && gotMinor < minor {
		t.Skipf("broker %s is older than %d.%d: %s", v, major, minor, why)
	}
}

// TestTransactionalSendKeepsBatchesApart interleaves plain and transactional batches on each segment.
// A broker without apache/pulsar#27082 (fixed in 5.1.0) can hold back a transactional send on a
// segment and let the plain sends behind it overtake it. The producer then gets the receipts out of
// order, closes the connection and sends both again, and this repeats on every reconnection, so Flush
// never completes. Warming the segments up with a committed transaction, as the v4 tests do, is not
// enough: on 5.0.1 the sends of the next transaction are held back again.
func TestTransactionalSendKeepsBatchesApart(t *testing.T) {
	skipBrokerBefore(t, 5, 1, "plain sends overtake held-back transactional ones (apache/pulsar#27082)")
	f := newTxnSendFixture(t, 2, ProducerOptions{BatchingMaxPublishDelay: 100 * time.Millisecond})
	txn := f.begin(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var (
		mu    sync.Mutex
		errs  []error
		plain []string
	)
	for i := 1; i <= 20; i++ {
		m := &ProducerMessage[string]{Key: fmt.Sprintf("k-%d", i%4), Value: fmt.Sprintf("m-%d", i)}
		if i%2 == 1 {
			m.Transaction = txn
		} else {
			plain = append(plain, m.Value)
		}
		f.producer.SendAsync(ctx, m, func(_ MessageID, _ *ProducerMessage[string], err error) {
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		})
	}
	require.NoError(t, f.producer.Flush(ctx))
	mu.Lock()
	require.Empty(t, errs)
	mu.Unlock()
	require.NoError(t, txn.Abort(ctx))

	got := receiveFor(t, f.consumer, 5*time.Second)
	sort.Strings(got)
	sort.Strings(plain)
	assert.Equal(t, plain, got, "exactly the plain messages are delivered")
}

// queueTxnFixture is a pinned 2-segment topic with 5 messages published and a queue consumer at
// Earliest that has received them.
type queueTxnFixture struct {
	c     *Client
	topic string
	sub   string
	q     *QueueConsumer[string]
	got   map[string]*Message[string]
}

func newQueueTxnFixture(t *testing.T, name string) *queueTxnFixture {
	t.Helper()
	c := newTestClient(t)
	topic := newTopicName(t, name)
	createScalableTopic(t, topic, 2)
	pinSegments(t, c, topic)
	ctx := testContext(t)
	f := &queueTxnFixture{c: c, topic: topic, sub: "sub"}
	f.q = subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic: topic, Subscription: f.sub, InitialPosition: SubscriptionPositionEarliest,
	})
	sendValues(ctx, t, newStringProducer(ctx, t, c, topic), false, values("txn-ack", 5)...)
	f.got = receiveValues(ctx, t, f.q, 5)
	return f
}

// ackAllWithTxn acknowledges every received message in txn.
func (f *queueTxnFixture) ackAllWithTxn(t *testing.T, txn *Transaction) {
	t.Helper()
	ctx := testContext(t)
	for _, m := range f.got {
		require.NoError(t, f.q.AckWithTxn(ctx, m.ID(), txn))
	}
}

func (f *queueTxnFixture) begin(t *testing.T) *Transaction {
	t.Helper()
	txn, err := f.c.NewTransaction(testContext(t), time.Minute)
	require.NoError(t, err)
	return txn
}

func TestQueueAckWithTxnAbortRedelivers(t *testing.T) {
	f := newQueueTxnFixture(t, "txn-ack-abort")
	txn := f.begin(t)
	f.ackAllWithTxn(t, txn)
	require.NoError(t, txn.Abort(testContext(t)))

	// Decision 7: the messages acknowledged in an aborted transaction are redelivered.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	again := receiveValues(ctx, t, f.q, 5)
	for v := range f.got {
		assert.Contains(t, again, v)
	}
}

func TestQueueAckWithTxnCommit(t *testing.T) {
	f := newQueueTxnFixture(t, "txn-ack-commit")
	txn := f.begin(t)
	f.ackAllWithTxn(t, txn)
	require.NoError(t, txn.Commit(testContext(t)))
	require.NoError(t, f.q.Close())

	require.Eventually(t, func() bool { return subscriptionBacklog(t, f.topic, f.sub) == 0 },
		10*time.Second, 200*time.Millisecond, "the committed acknowledgments clear the backlog")

	ctx := testContext(t)
	q := subscribeStringQueue(ctx, t, f.c, QueueConsumerOptions{Topic: f.topic, Subscription: f.sub})
	recvCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	m, err := q.Receive(recvCtx)
	assert.ErrorIs(t, err, context.DeadlineExceeded, "nothing is redelivered, got %v", m)
}

// batchTail is the value of the message that sendOneBatch publishes after the batch.
const batchTail = "tail"

// sendOneBatch publishes values as one batch on a new producer of topic, then a message with value
// batchTail in an entry of its own. The producer sends a batch once it holds len(values) messages
// and the next one arrives, so the batch goes out whole, whatever the pace at which its messages reach
// the producer of the segment. A Flush could send the messages that this producer holds before the
// last ones reach it.
func sendOneBatch(ctx context.Context, t *testing.T, c *Client, topic string, values ...string) {
	t.Helper()
	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{
		Topic: topic, BatchingMaxPublishDelay: time.Hour, BatchingMaxMessages: uint(len(values)),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	sent := make(chan error, len(values)+1)
	for _, v := range append(slices.Clone(values), batchTail) {
		p.SendAsync(ctx, &ProducerMessage[string]{Value: v}, func(_ MessageID, _ *ProducerMessage[string], err error) {
			sent <- err
		})
	}
	for range values {
		select {
		case err := <-sent:
			require.NoError(t, err)
		case <-ctx.Done():
			require.FailNow(t, "the batch was not sent", ctx.Err())
		}
	}
	require.NoError(t, p.Flush(ctx), "sending the tail")
	require.NoError(t, <-sent)
}

// requireOneBatch requires that ids are the messages of one batch of n messages.
func requireOneBatch(t *testing.T, ids []MessageID, n int) {
	t.Helper()
	require.Len(t, ids, n)
	v4 := make([]string, len(ids))
	for i, id := range ids {
		v4[i] = fmt.Sprintf("%d:%d:%d/%d", id.v4.LedgerID(), id.v4.EntryID(), id.v4.BatchIdx(), id.v4.BatchSize())
	}
	for _, id := range ids {
		require.EqualValues(t, n, id.v4.BatchSize(), "the messages are one batch: %v", v4)
		require.Equal(t, ids[0].v4.LedgerID(), id.v4.LedgerID(), "the messages are one batch: %v", v4)
		require.Equal(t, ids[0].v4.EntryID(), id.v4.EntryID(), "the messages are one batch: %v", v4)
	}
}

// newQueueBatchFixture makes a queueTxnFixture whose topic has one segment, with n messages
// published as one batch. The message that follows the batch is acknowledged, and not in f.got.
func newQueueBatchFixture(t *testing.T, name string, n int) (*queueTxnFixture, []string) {
	t.Helper()
	c := newTestClient(t)
	topic := newTopicName(t, name)
	createScalableTopic(t, topic, 1)
	pinSegments(t, c, topic)
	ctx := testContext(t)
	f := &queueTxnFixture{c: c, topic: topic, sub: "sub"}
	f.q = subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic: topic, Subscription: f.sub, InitialPosition: SubscriptionPositionEarliest,
	})
	vs := values(name, n)
	sendOneBatch(ctx, t, c, topic, vs...)
	f.got = receiveValues(ctx, t, f.q, n+1)
	require.NoError(t, f.q.Ack(ctx, f.got[batchTail].ID()))
	delete(f.got, batchTail)
	ids := make([]MessageID, 0, n)
	for _, m := range f.got {
		ids = append(ids, m.ID())
	}
	requireOneBatch(t, ids, n)
	return f, vs
}

// TestQueueAckWithTxnBatch acknowledges every message of a batch in one transaction: each
// acknowledgment covers its own message, so an abort redelivers the whole batch, and a commit
// acknowledges it.
func TestQueueAckWithTxnBatch(t *testing.T) {
	f, _ := newQueueBatchFixture(t, "txn-ack-batch", 5)
	txn := f.begin(t)
	f.ackAllWithTxn(t, txn)
	require.NoError(t, txn.Abort(testContext(t)))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f.got = receiveValues(ctx, t, f.q, 5) // every message of the batch is redelivered

	txn = f.begin(t)
	f.ackAllWithTxn(t, txn)
	require.NoError(t, txn.Commit(testContext(t)))
	require.Eventually(t, func() bool { return subscriptionBacklog(t, f.topic, f.sub) == 0 },
		10*time.Second, 200*time.Millisecond, "the committed acknowledgments clear the backlog")
	recvCtx, cancelRecv := context.WithTimeout(testContext(t), quietPeriod)
	defer cancelRecv()
	m, err := f.q.Receive(recvCtx)
	assert.ErrorIs(t, err, context.DeadlineExceeded, "nothing is redelivered, got %v", m)
}

// TestQueueAckWithTxnBatchSeparateTransactions acknowledges each message of a batch in a transaction
// of its own, as the consume-transform-produce example of the package docs does: the commits of the
// others do not acknowledge the message of the first transaction, which aborts. The abort redelivers
// the batch's entry, with the messages that are not acknowledged yet, so the subscription is checked
// by a new consumer, once every transaction has ended.
func TestQueueAckWithTxnBatchSeparateTransactions(t *testing.T) {
	f, vs := newQueueBatchFixture(t, "txn-ack-batch-each", 3)
	ctx := testContext(t)
	aborted := f.begin(t)
	require.NoError(t, f.q.AckWithTxn(ctx, f.got[vs[0]].ID(), aborted))
	require.NoError(t, aborted.Abort(ctx))
	for _, v := range vs[1:] {
		txn := f.begin(t)
		require.NoError(t, f.q.AckWithTxn(ctx, f.got[v].ID(), txn), "acknowledging %s", v)
		require.NoError(t, txn.Commit(ctx), "committing the acknowledgment of %s", v)
	}
	require.NoError(t, f.q.Close())

	q := subscribeStringQueue(ctx, t, f.c, QueueConsumerOptions{Topic: f.topic, Subscription: f.sub})
	recvCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	again := receiveValues(recvCtx, t, q, 1)
	require.Contains(t, again, vs[0], "the message acknowledged in the aborted transaction is delivered again")
	quiet, cancelQuiet := context.WithTimeout(ctx, quietPeriod)
	defer cancelQuiet()
	m, err := q.Receive(quiet)
	assert.ErrorIs(t, err, context.DeadlineExceeded, "the committed messages are not delivered again, got %v", m)

	require.NoError(t, q.Ack(ctx, again[vs[0]].ID()))
	require.Eventually(t, func() bool { return subscriptionBacklog(t, f.topic, f.sub) == 0 },
		10*time.Second, 200*time.Millisecond, "every message of the batch is acknowledged")
}

// streamTxnFixture is a pinned 2-segment topic with 20 keyed messages published, and a stream
// consumer at Earliest that owns both segments and has received every message.
type streamTxnFixture struct {
	c    *Client
	opts StreamConsumerOptions
	segs []int64
	s    *StreamConsumer[string]
	want []string
	msgs []*Message[string]
}

func newStreamTxnFixture(t *testing.T, name string) *streamTxnFixture {
	t.Helper()
	c := newTestClient(t)
	topic := newTopicName(t, name)
	createScalableTopic(t, topic, 2)
	pinSegments(t, c, topic)
	ctx := testContext(t)
	f := &streamTxnFixture{
		c:    c,
		opts: StreamConsumerOptions{Topic: topic, Subscription: "sub", InitialPosition: SubscriptionPositionEarliest},
		segs: activeSegmentIDs(t, topic),
	}
	f.want = produceKeyed(t, newStringProducer(ctx, t, c, topic), 20, 1)
	f.s = subscribeStringStream(ctx, t, c, f.opts)
	recvCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	f.msgs = receiveStream(recvCtx, t, f.s, len(f.want), false)
	require.ElementsMatch(t, f.want, streamValues(t, f.msgs))
	return f
}

// ackAllWithTxn acknowledges every received message in a new transaction, cumulatively through
// the last one, and returns the transaction.
func (f *streamTxnFixture) ackAllWithTxn(t *testing.T) *Transaction {
	t.Helper()
	ctx := testContext(t)
	txn, err := f.c.NewTransaction(ctx, time.Minute)
	require.NoError(t, err)
	last := f.msgs[len(f.msgs)-1].ID()
	require.Len(t, last.positions, 2, "the position vector of the last message covers both segments")
	require.NoError(t, f.s.AckCumulativeWithTxn(ctx, last, txn))
	return txn
}

// resubscribe closes the consumer, subscribes to the same subscription again and waits until the
// new consumer owns both segments.
func (f *streamTxnFixture) resubscribe(t *testing.T) *StreamConsumer[string] {
	t.Helper()
	require.NoError(t, f.s.Close())
	again := subscribeStringStream(testContext(t), t, f.c, f.opts)
	awaitStreamModes(t, again, owned(f.segs...))
	return again
}

func TestStreamAckCumulativeWithTxnCommit(t *testing.T) {
	f := newStreamTxnFixture(t, "stream-txn-ack-commit")
	txn := f.ackAllWithTxn(t)
	require.NoError(t, txn.Commit(testContext(t)))

	again := f.resubscribe(t)
	requireNothingReceived(testContext(t), t, again, time.Second, "the committed acknowledgment covers every message")
	require.Eventually(t, func() bool { return subscriptionBacklog(t, f.opts.Topic, f.opts.Subscription) == 0 },
		10*time.Second, 200*time.Millisecond, "the committed acknowledgment clears the backlog")
}

func TestStreamAckCumulativeWithTxnAbort(t *testing.T) {
	f := newStreamTxnFixture(t, "stream-txn-ack-abort")
	txn := f.ackAllWithTxn(t)
	require.NoError(t, txn.Abort(testContext(t)))

	// Decision 7: the messages acknowledged cumulatively in an aborted transaction, on a segment
	// owned alone, are redelivered once the segment's consumer reconnects.
	again := f.resubscribe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	redelivered := receiveStream(ctx, t, again, len(f.want), false)
	assert.ElementsMatch(t, f.want, streamValues(t, redelivered), "every message is redelivered")
}

// TestStreamAckCumulativeWithTxnBatch acknowledges cumulatively, in a transaction, a message in the
// middle of a batch on a segment owned alone: a commit acknowledges the batch up to that message, and
// an abort none of it. The message after the batch is never acknowledged.
func TestStreamAckCumulativeWithTxnBatch(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprintf("commit=%v", commit), func(t *testing.T) {
			c := newTestClient(t)
			topic := newTopicName(t, "stream-txn-ack-batch")
			createScalableTopic(t, topic, 1)
			pinSegments(t, c, topic)
			ctx := testContext(t)
			opts := StreamConsumerOptions{Topic: topic, Subscription: "sub", InitialPosition: SubscriptionPositionEarliest}
			s := subscribeStringStream(ctx, t, c, opts)
			want := values("stream-txn-ack-batch", 5)
			sendOneBatch(ctx, t, c, topic, want...)
			recvCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			msgs := receiveStream(recvCtx, t, s, len(want)+1, false)
			require.Equal(t, append(slices.Clone(want), batchTail), streamValues(t, msgs))
			ids := make([]MessageID, len(want))
			for i, m := range msgs[:len(want)] {
				ids[i] = m.ID()
			}
			requireOneBatch(t, ids, len(want))

			txn, err := c.NewTransaction(ctx, time.Minute)
			require.NoError(t, err)
			require.NoError(t, s.AckCumulativeWithTxn(ctx, msgs[2].ID(), txn))
			rest := append(slices.Clone(want), batchTail)
			if commit {
				require.NoError(t, txn.Commit(ctx))
				rest = rest[3:]
			} else {
				require.NoError(t, txn.Abort(ctx))
			}

			segs := activeSegmentIDs(t, topic)
			require.NoError(t, s.Close())
			again := subscribeStringStream(ctx, t, c, opts)
			awaitStreamModes(t, again, owned(segs...))
			got := receiveStream(recvCtx, t, again, len(rest), false)
			assert.Equal(t, rest, streamValues(t, got))
			requireNothingReceived(ctx, t, again, quietPeriod, "no other message of the batch is redelivered")
		})
	}
}

// TestTransactionAtomicAcrossSplit splits the only segment of a topic halfway through the sends of a
// transaction: either Commit succeeds and every message is delivered exactly once, or Commit fails
// with ErrTransactionConflict and, after Abort, none is delivered (decision 8).
func TestTransactionAtomicAcrossSplit(t *testing.T) {
	f := newTxnSendFixture(t, 1, ProducerOptions{})
	parent := scalableMetadata(t, f.topic).active()
	require.Len(t, parent, 1)
	txn := f.begin(t)

	ctx := testContext(t)
	const n = 200
	var (
		mu         sync.Mutex
		errs       []error
		perSegment = make(map[int64]int)
	)
	cb := func(id MessageID, _ *ProducerMessage[string], err error) {
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			errs = append(errs, err)
		} else {
			perSegment[id.segment()]++
		}
	}
	want := make([]string, 0, n)
	for i := range n {
		if i == n/2 {
			splitSegment(t, f.topic, parent[0].SegmentID)
		}
		v := fmt.Sprintf("txn-%d", i)
		f.producer.SendAsync(ctx, &ProducerMessage[string]{Key: fmt.Sprintf("k-%d", i), Value: v, Transaction: txn}, cb)
		want = append(want, v)
	}
	require.NoError(t, f.producer.Flush(ctx))
	mu.Lock()
	failed := slices.Clone(errs)
	counts := maps.Clone(perSegment)
	mu.Unlock()

	err := txn.Commit(ctx)
	switch {
	case err == nil:
		t.Logf("branch: commit; messages per segment %v", counts)
		assert.Empty(t, failed, "a send that fails makes Commit fail")
		assert.ElementsMatch(t, want, receiveAll(t, f.consumer, n), "every message is delivered exactly once")
	case errors.Is(err, ErrTransactionConflict):
		t.Logf("branch: conflict (%v); messages per segment %v, %d sends failed, the first: %v",
			err, counts, len(failed), failed[:min(1, len(failed))])
		require.NoError(t, txn.Abort(ctx))
		require.Equal(t, TransactionStateAborted, txn.State())
		assert.Empty(t, receiveFor(t, f.consumer, quietPeriod), "no message is delivered")
	default:
		require.FailNow(t, "Commit either succeeds or fails with ErrTransactionConflict", "%v", err)
	}
}

// TestTransactionAbortAfterFailedSend seals a segment under transactional sends that are still in
// their batch: they fail, so Commit fails, and Abort ends the transaction on the coordinator. Its
// messages are never delivered, and they do not hold back a message published after the Abort,
// which the consumer receives only once the sealed segment is read to its end (decision 8).
func TestTransactionAbortAfterFailedSend(t *testing.T) {
	// The batches wait far longer than the split takes, unless a Send flushes them.
	f := newTxnSendFixture(t, 1, ProducerOptions{BatchingMaxPublishDelay: time.Minute})
	parent := scalableMetadata(t, f.topic).active()
	require.Len(t, parent, 1)
	txn := f.begin(t)
	// Send flushes each message: these are written to the segment, in the open transaction.
	f.sendKeyed(t, txn, 0, 5)

	ctx := testContext(t)
	var (
		mu   sync.Mutex
		errs []error
	)
	for i := 5; i < 10; i++ {
		m := &ProducerMessage[string]{Key: fmt.Sprintf("k-%d", i), Value: fmt.Sprintf("txn-%d", i), Transaction: txn}
		f.producer.SendAsync(ctx, m, func(_ MessageID, _ *ProducerMessage[string], err error) {
			mu.Lock()
			defer mu.Unlock()
			errs = append(errs, err)
		})
	}
	// Once the producer of the segment has the sends, the transaction counts them as in flight.
	d := f.producer.dispatch
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		x := d.segs[parent[0].SegmentID]
		return x != nil && len(x.queue) == 0 && x.sender != nil && x.sender.ops == 0
	}, 10*time.Second, 10*time.Millisecond, "the producer of the segment has the sends")
	splitSegment(t, f.topic, parent[0].SegmentID)
	require.NoError(t, f.producer.Flush(ctx))
	mu.Lock()
	results := slices.Clone(errs)
	mu.Unlock()
	require.Len(t, results, 5)
	// The seal fails the sends in the segment, which leaves the transaction in error; the producer
	// then retries them on the children, where they fail because the transaction is not open.
	for _, err := range results {
		require.ErrorIs(t, err, ErrTransactionConflict, "a send sealed in its batch fails")
	}

	require.ErrorIs(t, txn.Commit(ctx), ErrTransactionConflict)
	require.NoError(t, txn.Abort(ctx))
	require.Equal(t, TransactionStateAborted, txn.State())

	_, err := f.producer.Send(ctx, &ProducerMessage[string]{Key: "plain", Value: "plain"})
	require.NoError(t, err)
	assert.Equal(t, []string{"plain"}, receiveAll(t, f.consumer, 1), "only the plain message is delivered")
}

// TestTransactionSuccessorSegmentJoins sends in a transaction before and after a split that the
// producer has followed: the children of the split segment join the transaction, and the commit
// delivers the messages of both.
func TestTransactionSuccessorSegmentJoins(t *testing.T) {
	f := newTxnSendFixture(t, 1, ProducerOptions{})
	parent := scalableMetadata(t, f.topic).active()
	require.Len(t, parent, 1)
	txn := f.begin(t)
	want, segs := f.sendKeyed(t, txn, 0, 5)
	for _, seg := range segs {
		require.Equal(t, parent[0].SegmentID, seg, "a send before the split goes to the parent")
	}

	splitSegment(t, f.topic, parent[0].SegmentID)
	children := scalableMetadata(t, f.topic).active()
	require.Len(t, children, 2)
	d := f.producer.dispatch
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.layout != nil && len(d.layout.active) == 2
	}, 10*time.Second, 10*time.Millisecond, "the producer follows the split")

	more, segs := f.sendKeyed(t, txn, 5, 10)
	for _, seg := range segs {
		require.Contains(t, []int64{children[0].SegmentID, children[1].SegmentID}, seg,
			"a send after the split goes to a child")
	}
	want = append(want, more...)
	assert.Empty(t, receiveFor(t, f.consumer, quietPeriod), "nothing is delivered before the commit")

	require.NoError(t, txn.Commit(testContext(t)))
	assert.ElementsMatch(t, want, receiveAll(t, f.consumer, len(want)), "every message is delivered exactly once")
}

// TestTransactionConsumeTransformProduce receives messages from one topic and, in a transaction,
// sends a transformed message to another topic for each and acknowledges it: the commit publishes
// the results and acknowledges the inputs, and the abort does neither.
func TestTransactionConsumeTransformProduce(t *testing.T) {
	c := newTestClient(t)
	in, out := newTopicName(t, "txn-ctp-in"), newTopicName(t, "txn-ctp-out")
	for _, topic := range []string{in, out} {
		createScalableTopic(t, topic, 2)
		pinSegments(t, c, topic)
	}
	ctx := testContext(t)
	q := subscribeStringQueue(ctx, t, c, QueueConsumerOptions{
		Topic: in, Subscription: "sub", InitialPosition: SubscriptionPositionEarliest,
	})
	results := subscribeStringStream(ctx, t, c, StreamConsumerOptions{
		Topic: out, Subscription: "sub", InitialPosition: SubscriptionPositionEarliest,
	})
	inputs, p := newStringProducer(ctx, t, c, in), newStringProducer(ctx, t, c, out)

	// consumeTransformProduce publishes the inputs to in, receives them, and in a new transaction
	// sends each transformed to out and acknowledges it. It returns the transaction and the values
	// sent to out.
	consumeTransformProduce := func(inputValues []string) (*Transaction, []string) {
		t.Helper()
		sendValues(ctx, t, inputs, false, inputValues...)
		txn, err := c.NewTransaction(ctx, time.Minute)
		require.NoError(t, err)
		recvCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		got := receiveValues(recvCtx, t, q, len(inputValues))
		require.ElementsMatch(t, inputValues, slices.Collect(maps.Keys(got)), "every input is received once")
		transformed := make([]string, 0, len(got))
		for v, m := range got {
			_, err := p.Send(ctx, &ProducerMessage[string]{Value: strings.ToUpper(v), Transaction: txn})
			require.NoError(t, err)
			require.NoError(t, q.AckWithTxn(ctx, m.ID(), txn))
			transformed = append(transformed, strings.ToUpper(v))
		}
		return txn, transformed
	}

	txn, transformed := consumeTransformProduce(values("commit", 10))
	require.NoError(t, txn.Commit(ctx))
	assert.ElementsMatch(t, transformed, receiveAll(t, results, len(transformed)),
		"each result is published exactly once")
	require.Eventually(t, func() bool { return subscriptionBacklog(t, in, "sub") == 0 },
		10*time.Second, 200*time.Millisecond, "the committed acknowledgments clear the backlog of the inputs")

	aborted := values("abort", 10)
	txn, _ = consumeTransformProduce(aborted)
	require.NoError(t, txn.Abort(ctx))
	assert.Empty(t, receiveFor(t, results, quietPeriod), "no result of the aborted transaction is published")
	recvCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	again := receiveValues(recvCtx, t, q, len(aborted))
	assert.ElementsMatch(t, aborted, slices.Collect(maps.Keys(again)),
		"the inputs of the aborted transaction are redelivered")
}

// TestTransactionUseAfterEnd uses a transaction after it committed, after it aborted and after it
// timed out: every send, acknowledgment and commit in it fails promptly with ErrTransactionConflict.
func TestTransactionUseAfterEnd(t *testing.T) {
	f := newStreamTxnFixture(t, "txn-use-after-end")
	ctx := testContext(t)
	q := subscribeStringQueue(ctx, t, f.c, QueueConsumerOptions{
		Topic: f.opts.Topic, Subscription: "queue", InitialPosition: SubscriptionPositionEarliest,
	})
	recvCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	queued := receiveValues(recvCtx, t, q, len(f.want))
	p := newStringProducer(ctx, t, f.c, f.opts.Topic)
	// Received messages that no transaction has acknowledged, so that each acknowledgment fails
	// for its transaction only.
	queuedID := queued[f.want[0]].ID()
	streamID := f.msgs[len(f.msgs)-1].ID()

	newTxn := func(t *testing.T, timeout time.Duration) *Transaction {
		t.Helper()
		txn, err := f.c.NewTransaction(ctx, timeout)
		require.NoError(t, err)
		return txn
	}
	ends := []struct {
		name string
		end  func(t *testing.T) *Transaction
	}{
		{"Commit", func(t *testing.T) *Transaction {
			txn := newTxn(t, time.Minute)
			require.NoError(t, txn.Commit(ctx))
			return txn
		}},
		{"Abort", func(t *testing.T) *Transaction {
			txn := newTxn(t, time.Minute)
			require.NoError(t, txn.Abort(ctx))
			return txn
		}},
		{"Timeout", func(t *testing.T) *Transaction {
			txn := newTxn(t, time.Second)
			require.Eventually(t, func() bool { return txn.State() == TransactionStateTimedOut },
				10*time.Second, 50*time.Millisecond, "the transaction times out")
			return txn
		}},
	}
	for _, e := range ends {
		t.Run("After"+e.name, func(t *testing.T) {
			txn := e.end(t)
			requireConflictPromptly(t, "Send", func(ctx context.Context) error {
				_, err := p.Send(ctx, &ProducerMessage[string]{Key: "k", Value: "after-" + e.name, Transaction: txn})
				return err
			})
			requireConflictPromptly(t, "AckWithTxn", func(ctx context.Context) error {
				return q.AckWithTxn(ctx, queuedID, txn)
			})
			requireConflictPromptly(t, "AckCumulativeWithTxn", func(ctx context.Context) error {
				return f.s.AckCumulativeWithTxn(ctx, streamID, txn)
			})
			requireConflictPromptly(t, "Commit", txn.Commit)
		})
	}
	requireNothingReceived(ctx, t, f.s, quietPeriod, "no send in an ended transaction is delivered")
}

// requireConflictPromptly requires that call returns ErrTransactionConflict within 5 s, which is when
// the ctx it is given ends. name names the call in the failure.
func requireConflictPromptly(t *testing.T, name string, call func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- call(ctx) }()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, ErrTransactionConflict, "%s", name)
	case <-ctx.Done():
		assert.Fail(t, name+" does not return within 5 s")
	}
}
