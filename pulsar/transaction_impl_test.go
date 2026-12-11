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
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

type endTxnCall struct {
	ctx    context.Context
	id     TxnID
	action pb.TxnAction
}

type recordingTxnCoordinator struct {
	calls  []endTxnCall
	endErr error // what endTxn returns
}

func (r *recordingTxnCoordinator) addPublishPartitionToTxn(*TxnID, []string) error { return nil }

func (r *recordingTxnCoordinator) addSubscriptionToTxn(*TxnID, string, string) error { return nil }

func (r *recordingTxnCoordinator) endTxn(ctx context.Context, id *TxnID, action pb.TxnAction) error {
	r.calls = append(r.calls, endTxnCall{ctx: ctx, id: *id, action: action})
	return r.endErr
}

// actions returns the actions of the recorded endTxn calls.
func (r *recordingTxnCoordinator) actions() []pb.TxnAction {
	actions := make([]pb.TxnAction, 0, len(r.calls))
	for _, c := range r.calls {
		actions = append(actions, c.action)
	}
	return actions
}

type txnCtxKey struct{}

func TestTransactionPassesContextToEndTxn(t *testing.T) {
	ctx := context.WithValue(context.Background(), txnCtxKey{}, "v")
	for _, tc := range []struct {
		name   string
		end    func(*transaction, context.Context) error
		action pb.TxnAction
		state  TxnState
	}{
		{"commit", (*transaction).Commit, pb.TxnAction_COMMIT, TxnCommitted},
		{"abort", (*transaction).Abort, pb.TxnAction_ABORT, TxnAborted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &recordingTxnCoordinator{}
			txn := newTransactionWith(TxnID{MostSigBits: 1, LeastSigBits: 2}, fake, time.Second,
				log.DefaultNopLogger(), time.Minute)
			require.NoError(t, tc.end(txn, ctx))
			require.Len(t, fake.calls, 1)
			assert.Equal(t, ctx, fake.calls[0].ctx)
			assert.Equal(t, TxnID{MostSigBits: 1, LeastSigBits: 2}, fake.calls[0].id)
			assert.Equal(t, tc.action, fake.calls[0].action)
			assert.Equal(t, tc.state, txn.GetState())
		})
	}
}

// registerCountingCoordinator counts the registrations that reach the coordinator.
type registerCountingCoordinator struct {
	recordingTxnCoordinator
	mu     sync.Mutex
	topics map[string]int
	subs   map[subscription]int
}

func (r *registerCountingCoordinator) addPublishPartitionToTxn(_ *TxnID, partitions []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range partitions {
		r.topics[p]++
	}
	return nil
}

func (r *registerCountingCoordinator) addSubscriptionToTxn(_ *TxnID, topic string, sub string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.subs[subscription{topic: topic, subscription: sub}]++
	return nil
}

func TestTransactionRegisterTopicConcurrently(t *testing.T) {
	fake := &registerCountingCoordinator{topics: map[string]int{}, subs: map[subscription]int{}}
	txn := newTransactionWith(TxnID{MostSigBits: 1, LeastSigBits: 2}, fake, time.Second,
		log.DefaultNopLogger(), time.Minute)

	const goroutines, kinds = 32, 5
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range kinds {
				topic := fmt.Sprintf("topic-%d", (g+k)%kinds)
				assert.NoError(t, txn.registerProducerTopic(topic))
				assert.NoError(t, txn.registerAckTopic(topic, fmt.Sprintf("sub-%d", (g+k)%kinds)))
			}
		}()
	}
	wg.Wait()

	assert.Len(t, fake.topics, kinds)
	assert.Len(t, fake.subs, kinds)
	for topic, n := range fake.topics {
		assert.Equal(t, 1, n, "topic %s is registered once", topic)
	}
	for sub, n := range fake.subs {
		assert.Equal(t, 1, n, "subscription %v is registered once", sub)
	}
}

// newRecordedTxn returns a transaction on a recordingTxnCoordinator whose endTxn returns endErr.
func newRecordedTxn(endErr error, opTimeout time.Duration) (*transaction, *recordingTxnCoordinator) {
	fake := &recordingTxnCoordinator{endErr: endErr}
	txn := newTransactionWith(TxnID{MostSigBits: 1, LeastSigBits: 2}, fake, opTimeout,
		log.DefaultNopLogger(), time.Minute)
	return txn, fake
}

// newFailedTxn is newRecordedTxn with ops operations registered, the first of which failed.
func newFailedTxn(t *testing.T, endErr error, ops int, opTimeout time.Duration) (*transaction,
	*recordingTxnCoordinator) {
	t.Helper()
	txn, fake := newRecordedTxn(endErr, opTimeout)
	for range ops {
		require.NoError(t, txn.registerSendOrAckOp())
	}
	txn.endSendOrAckOp(errors.New("send failed"))
	require.Equal(t, TxnError, txn.GetState())
	return txn, fake
}

// requireResult requires that err is an *Error with the result want.
func requireResult(t *testing.T, err error, want Result) {
	t.Helper()
	var e *Error
	require.ErrorAs(t, err, &e)
	require.Equal(t, want, e.Result(), "%v", err)
}

// goCall runs call on a new goroutine, and returns the channel that gets its result.
func goCall(call func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- call() }()
	return done
}

// awaitCall returns the result of a call that goCall started. It fails the test if the result does
// not arrive within a second.
func awaitCall(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(time.Second):
		require.FailNow(t, "the call does not return within a second")
		return nil
	}
}

// TestTransactionAbortAfterFailedOp checks that a transaction whose send or acknowledgment failed
// cannot be committed, but can be aborted, which ends it on the coordinator.
func TestTransactionAbortAfterFailedOp(t *testing.T) {
	t.Run("abort ends it", func(t *testing.T) {
		txn, fake := newFailedTxn(t, nil, 1, time.Second)
		requireResult(t, txn.Commit(context.Background()), InvalidStatus)
		assert.Empty(t, fake.calls, "Commit does not reach the coordinator")
		assert.Equal(t, TxnError, txn.GetState())

		require.NoError(t, txn.Abort(context.Background()))
		assert.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, fake.actions())
		assert.Equal(t, TxnAborted, txn.GetState())
	})

	t.Run("ended ctx keeps the error", func(t *testing.T) {
		txn, fake := newFailedTxn(t, nil, 2, time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		assert.ErrorIs(t, txn.Abort(ctx), context.Canceled, "an operation is still registered")
		assert.Equal(t, TxnError, txn.GetState())
		assert.Empty(t, fake.calls)

		txn.endSendOrAckOp(nil)
		require.NoError(t, txn.Abort(context.Background()))
		assert.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, fake.actions())
		assert.Equal(t, TxnAborted, txn.GetState())
	})

	t.Run("op timeout keeps the error", func(t *testing.T) {
		txn, fake := newFailedTxn(t, nil, 2, 50*time.Millisecond)
		requireResult(t, txn.Abort(context.Background()), TimeoutError)
		assert.Equal(t, TxnError, txn.GetState())
		assert.Empty(t, fake.calls)
	})
}

// TestTransactionAbortAfterEndRejected checks that a transaction that the coordinator refused to end,
// as one it no longer knows, refuses Abort at once instead of waiting for operations.
func TestTransactionAbortAfterEndRejected(t *testing.T) {
	notFound := newError(TransactionNoFoundError, "not found")
	t.Run("commit", func(t *testing.T) {
		txn, fake := newRecordedTxn(notFound, 5*time.Second)
		requireResult(t, txn.Commit(context.Background()), TransactionNoFoundError)
		require.Equal(t, TxnError, txn.GetState())

		abort := goCall(func() error { return txn.Abort(context.Background()) })
		requireResult(t, awaitCall(t, abort), InvalidStatus)
		assert.Equal(t, []pb.TxnAction{pb.TxnAction_COMMIT}, fake.actions())
		assert.Equal(t, TxnError, txn.GetState())
	})

	t.Run("abort after a failed op", func(t *testing.T) {
		txn, fake := newFailedTxn(t, notFound, 1, 5*time.Second)
		requireResult(t, txn.Abort(context.Background()), TransactionNoFoundError)
		require.Equal(t, TxnError, txn.GetState())

		abort := goCall(func() error { return txn.Abort(context.Background()) })
		requireResult(t, awaitCall(t, abort), InvalidStatus)
		assert.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, fake.actions())
		assert.Equal(t, TxnError, txn.GetState())
	})
}

// TestTransactionCommitRefusesOpFailedWhileWaiting checks that Commit does not commit a transaction
// whose operation fails while Commit waits for it: the transaction is left in TxnError, and Abort
// ends it.
func TestTransactionCommitRefusesOpFailedWhileWaiting(t *testing.T) {
	txn, fake := newRecordedTxn(nil, 5*time.Second)
	require.NoError(t, txn.registerSendOrAckOp())
	commit := goCall(func() error { return txn.Commit(context.Background()) })
	require.Eventually(t, func() bool { return txn.GetState() == TxnCommitting }, time.Second, time.Millisecond)

	txn.endSendOrAckOp(errors.New("send failed"))
	requireResult(t, awaitCall(t, commit), InvalidStatus)
	assert.Empty(t, fake.calls, "Commit does not reach the coordinator")
	assert.Equal(t, TxnError, txn.GetState())

	require.NoError(t, txn.Abort(context.Background()))
	assert.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, fake.actions())
	assert.Equal(t, TxnAborted, txn.GetState())
}

// TestTransactionCommitCancelledAfterOpFailed checks that a Commit whose ctx ends after an operation
// failed, while it waits for another, leaves the transaction in TxnError rather than open.
func TestTransactionCommitCancelledAfterOpFailed(t *testing.T) {
	txn, fake := newRecordedTxn(nil, 5*time.Second)
	require.NoError(t, txn.registerSendOrAckOp())
	require.NoError(t, txn.registerSendOrAckOp())
	ctx, cancel := context.WithCancel(context.Background())
	commit := goCall(func() error { return txn.Commit(ctx) })
	require.Eventually(t, func() bool { return txn.GetState() == TxnCommitting }, time.Second, time.Millisecond)

	txn.endSendOrAckOp(errors.New("send failed"))
	cancel()
	assert.ErrorIs(t, awaitCall(t, commit), context.Canceled)
	assert.Equal(t, TxnError, txn.GetState())

	txn.endSendOrAckOp(nil)
	require.NoError(t, txn.Abort(context.Background()))
	assert.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, fake.actions())
	assert.Equal(t, TxnAborted, txn.GetState())
}

// TestTransactionConcurrentAbortAfterFailedOp checks that an Abort that waits for the operations of a
// transaction keeps it, also once one of them fails: a second Abort is refused at once, and the
// first ends the transaction.
func TestTransactionConcurrentAbortAfterFailedOp(t *testing.T) {
	txn, fake := newRecordedTxn(nil, 5*time.Second)
	require.NoError(t, txn.registerSendOrAckOp())
	require.NoError(t, txn.registerSendOrAckOp())
	first := goCall(func() error { return txn.Abort(context.Background()) })
	require.Eventually(t, func() bool { return txn.GetState() == TxnAborting }, time.Second, time.Millisecond)

	txn.endSendOrAckOp(errors.New("send failed"))
	second := goCall(func() error { return txn.Abort(context.Background()) })
	requireResult(t, awaitCall(t, second), InvalidStatus)

	txn.endSendOrAckOp(nil)
	require.NoError(t, awaitCall(t, first))
	assert.Equal(t, TxnAborted, txn.GetState())
	assert.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, fake.actions())
}
