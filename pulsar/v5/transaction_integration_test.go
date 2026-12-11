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
	"fmt"
	"sort"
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

// txnSendFixture is a pinned 2-segment topic with a producer and a stream consumer at Earliest.
type txnSendFixture struct {
	c        *Client
	producer *Producer[string]
	consumer *StreamConsumer[string]
}

func newTxnSendFixture(t *testing.T, po ProducerOptions) *txnSendFixture {
	t.Helper()
	c := newTestClient(t)
	topic := newTopicName(t, "txn-send")
	createScalableTopic(t, topic, 2)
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
	return &txnSendFixture{c: c, producer: p, consumer: consumer}
}

// receive returns the values received within d, until a Receive times out.
func (f *txnSendFixture) receive(t *testing.T, d time.Duration) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	var got []string
	for {
		m, err := f.consumer.Receive(ctx)
		if err != nil {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			return got
		}
		v, err := m.Value()
		require.NoError(t, err)
		got = append(got, v)
	}
}

func (f *txnSendFixture) begin(t *testing.T) *Transaction {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	txn, err := f.c.NewTransaction(ctx, time.Minute)
	require.NoError(t, err)
	return txn
}

func (f *txnSendFixture) sendKeyed(t *testing.T, txn *Transaction, n int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	want := make([]string, 0, n)
	for i := range n {
		v := fmt.Sprintf("txn-%d", i)
		_, err := f.producer.Send(ctx, &ProducerMessage[string]{Key: fmt.Sprintf("k-%d", i), Value: v, Transaction: txn})
		require.NoError(t, err)
		want = append(want, v)
	}
	return want
}

func TestTransactionalSendCommit(t *testing.T) {
	f := newTxnSendFixture(t, ProducerOptions{})
	txn := f.begin(t)
	want := f.sendKeyed(t, txn, 10)
	assert.Empty(t, f.receive(t, time.Second), "nothing is delivered before the commit")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, txn.Commit(ctx))

	got := f.receive(t, 10*time.Second)
	sort.Strings(got)
	sort.Strings(want)
	assert.Equal(t, want, got, "every message arrives exactly once")
}

func TestTransactionalSendAbort(t *testing.T) {
	f := newTxnSendFixture(t, ProducerOptions{})
	txn := f.begin(t)
	f.sendKeyed(t, txn, 10)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, txn.Abort(ctx))
	_, err := f.producer.Send(ctx, &ProducerMessage[string]{Key: "plain", Value: "plain"})
	require.NoError(t, err)

	assert.Equal(t, []string{"plain"}, f.receive(t, 5*time.Second), "only the plain message is delivered")
}

func TestTransactionalSendKeepsBatchesApart(t *testing.T) {
	f := newTxnSendFixture(t, ProducerOptions{BatchingMaxPublishDelay: 100 * time.Millisecond})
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

	got := f.receive(t, 5*time.Second)
	sort.Strings(got)
	sort.Strings(plain)
	assert.Equal(t, plain, got, "exactly the plain messages are delivered")
}
