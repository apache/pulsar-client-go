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
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/require"
)

// txnRecorder is a fake transaction coordinator that records END_TXN requests
// instead of sending them to a broker, so the transaction state handling can
// be tested without a Pulsar cluster.
type txnRecorder struct {
	mu      sync.Mutex
	actions []pb.TxnAction
	// endErr is what the coordinator answers to END_TXN; nil accepts it.
	endErr error
}

func (r *txnRecorder) record(action pb.TxnAction) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.actions = append(r.actions, action)
}

func (r *txnRecorder) snapshot() []pb.TxnAction {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]pb.TxnAction(nil), r.actions...)
}

// newRecordedTxn creates a transaction whose coordinator client records the
// END_TXN requests. The coordinator handler answers every request successfully
// without talking to a broker.
func newRecordedTxn(t *testing.T, endErr error) (*transaction, *txnRecorder) {
	t.Helper()
	return newRecordedTxnWithTimeouts(t, endErr, 30*time.Second, txnTimeout)
}

func newRecordedTxnWithTimeouts(
	t *testing.T, endErr error, opTimeout, ttl time.Duration,
) (*transaction, *txnRecorder) {
	t.Helper()
	recorder := &txnRecorder{endErr: endErr}
	handler := &transactionHandler{
		partition:       0,
		closeCh:         make(chan any),
		requestCh:       make(chan any),
		connectClosedCh: make(chan *connectionClosed),
		log:             log.DefaultNopLogger(),
	}
	go func() {
		for op := range handler.requestCh {
			endOp, ok := op.(*endTxnOp)
			if !ok {
				continue
			}
			recorder.record(endOp.action)
			if recorder.endErr != nil {
				endOp.errCh <- recorder.endErr
			}
			close(endOp.errCh)
		}
	}()
	tc := &transactionCoordinatorClient{
		client:    &client{operationTimeout: opTimeout},
		handlers:  []*transactionHandler{handler},
		semaphore: internal.NewSemaphore(1000),
		log:       log.DefaultNopLogger(),
	}
	return newTransaction(TxnID{MostSigBits: 0, LeastSigBits: 42}, tc, ttl), recorder
}

// TestTransactionAbortAfterFailedOp reproduces apache/pulsar-client-go#1678:
// when a send or ack operation fails, Abort must still end the transaction on
// the coordinator, so the application can redo the work in a new transaction.
func TestTransactionAbortAfterFailedOp(t *testing.T) {
	txn, recorder := newRecordedTxn(t, nil)

	// One send operation is registered and then fails, as a send timeout or
	// an ack on a closed connection does.
	require.NoError(t, txn.registerSendOrAckOp())
	txn.endSendOrAckOp(errors.New("send failed"))

	// Abort must end the transaction even though an operation failed.
	require.NoError(t, txn.Abort(context.Background()),
		"Abort must end the transaction after a failed operation")

	require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot(),
		"Abort must send END_TXN with ABORT to the coordinator")
	require.Equal(t, TxnAborted, txn.GetState())
}

func requireResult(t *testing.T, err error, expected Result) {
	t.Helper()
	var e *Error
	require.ErrorAs(t, err, &e)
	require.Equal(t, expected, e.Result())
}

func commitInBackground(ctx context.Context, txn *transaction) <-chan error {
	done := make(chan error, 1)
	go func() { done <- txn.Commit(ctx) }()
	return done
}

func waitForState(t *testing.T, txn *transaction, state TxnState) {
	t.Helper()
	require.Eventually(t, func() bool { return txn.GetState() == state }, 5*time.Second, time.Millisecond)
}

func awaitResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the call does not return")
		return nil
	}
}

// A failed operation makes Commit fail without reaching the coordinator, and Abort still ends the
// transaction.
func TestTransactionCommitRefusedAfterFailedOp(t *testing.T) {
	txn, recorder := newRecordedTxn(t, nil)
	require.NoError(t, txn.registerSendOrAckOp())
	txn.endSendOrAckOp(errors.New("send failed"))

	requireResult(t, txn.Commit(context.Background()), InvalidStatus)
	require.Empty(t, recorder.snapshot())
	require.Equal(t, TxnError, txn.GetState())

	require.NoError(t, txn.Abort(context.Background()))
	require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
}

// An operation that fails while Commit waits for it must not be left out of a committed transaction.
func TestTransactionCommitRefusesOpFailedWhileWaiting(t *testing.T) {
	txn, recorder := newRecordedTxn(t, nil)
	require.NoError(t, txn.registerSendOrAckOp())
	commit := commitInBackground(context.Background(), txn)
	waitForState(t, txn, TxnCommitting)

	txn.endSendOrAckOp(errors.New("send failed"))
	requireResult(t, awaitResult(t, commit), InvalidStatus)
	require.Empty(t, recorder.snapshot())
	require.Equal(t, TxnError, txn.GetState())

	require.NoError(t, txn.Abort(context.Background()))
	require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
}

// A Commit whose ctx ends after an operation failed must not reopen the transaction.
func TestTransactionCommitCancelledAfterOpFailed(t *testing.T) {
	txn, recorder := newRecordedTxn(t, nil)
	require.NoError(t, txn.registerSendOrAckOp())
	require.NoError(t, txn.registerSendOrAckOp())
	ctx, cancel := context.WithCancel(context.Background())
	commit := commitInBackground(ctx, txn)
	waitForState(t, txn, TxnCommitting)

	txn.endSendOrAckOp(errors.New("send failed"))
	cancel()
	require.ErrorIs(t, awaitResult(t, commit), context.Canceled)
	require.Equal(t, TxnError, txn.GetState())

	txn.endSendOrAckOp(nil)
	requireResult(t, txn.Commit(context.Background()), InvalidStatus)
	require.NoError(t, txn.Abort(context.Background()))
	require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
}

// An Abort that the coordinator rejected must not be repeated on a transaction in TxnError.
func TestTransactionAbortRefusedAfterEndRejected(t *testing.T) {
	txn, recorder := newRecordedTxn(t, newError(TransactionNoFoundError, "not found"))
	require.NoError(t, txn.registerSendOrAckOp())
	txn.endSendOrAckOp(errors.New("send failed"))

	requireResult(t, txn.Abort(context.Background()), TransactionNoFoundError)
	requireResult(t, txn.Abort(context.Background()), InvalidStatus)
	require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
	require.Equal(t, TxnError, txn.GetState())
}

func abortInBackground(ctx context.Context, txn *transaction) <-chan error {
	done := make(chan error, 1)
	go func() { done <- txn.Abort(ctx) }()
	return done
}

func TestTransactionCommitOpTimeoutAllowsAbortAfterFailedOp(t *testing.T) {
	txn, recorder := newRecordedTxnWithTimeouts(t, nil, 80*time.Millisecond, txnTimeout)
	require.NoError(t, txn.registerSendOrAckOp())
	require.NoError(t, txn.registerSendOrAckOp())

	commit := commitInBackground(context.Background(), txn)
	waitForState(t, txn, TxnCommitting)

	txn.endSendOrAckOp(errors.New("send failed"))
	requireResult(t, awaitResult(t, commit), TimeoutError)
	require.Empty(t, recorder.snapshot())
	require.Equal(t, TxnError, txn.GetState())

	txn.endSendOrAckOp(nil)

	requireResult(t, txn.Commit(context.Background()), InvalidStatus)
	require.Empty(t, recorder.snapshot())

	require.NoError(t, txn.Abort(context.Background()))
	require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
	require.Equal(t, TxnAborted, txn.GetState())
}

func TestTransactionLocalOpTimeoutKeepsOpenTxnAbortable(t *testing.T) {
	t.Run("commit_wait_timeout", func(t *testing.T) {
		txn, recorder := newRecordedTxnWithTimeouts(t, nil, 50*time.Millisecond, txnTimeout)
		require.NoError(t, txn.registerSendOrAckOp())

		requireResult(t, txn.Commit(context.Background()), TimeoutError)
		require.Empty(t, recorder.snapshot())
		require.Equal(t, TxnOpen, txn.GetState())

		txn.endSendOrAckOp(nil)
		require.NoError(t, txn.Abort(context.Background()))
		require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
		require.Equal(t, TxnAborted, txn.GetState())
	})

	t.Run("abort_wait_timeout", func(t *testing.T) {
		txn, recorder := newRecordedTxnWithTimeouts(t, nil, 50*time.Millisecond, txnTimeout)
		require.NoError(t, txn.registerSendOrAckOp())

		requireResult(t, txn.Abort(context.Background()), TimeoutError)
		require.Empty(t, recorder.snapshot())
		require.Equal(t, TxnOpen, txn.GetState())

		txn.endSendOrAckOp(nil)
		require.NoError(t, txn.Abort(context.Background()))
		require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
		require.Equal(t, TxnAborted, txn.GetState())
	})

	t.Run("abort_wait_timeout_after_failed_op", func(t *testing.T) {
		txn, recorder := newRecordedTxnWithTimeouts(t, nil, 80*time.Millisecond, txnTimeout)
		require.NoError(t, txn.registerSendOrAckOp())
		require.NoError(t, txn.registerSendOrAckOp())

		abort := abortInBackground(context.Background(), txn)
		waitForState(t, txn, TxnAborting)

		txn.endSendOrAckOp(errors.New("send failed"))
		requireResult(t, awaitResult(t, abort), TimeoutError)
		require.Empty(t, recorder.snapshot())
		require.Equal(t, TxnError, txn.GetState())

		txn.endSendOrAckOp(nil)
		requireResult(t, txn.Commit(context.Background()), InvalidStatus)
		require.Empty(t, recorder.snapshot())

		require.NoError(t, txn.Abort(context.Background()))
		require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
		require.Equal(t, TxnAborted, txn.GetState())
	})
}

func TestTransactionExpiryRemainsTxnTimeout(t *testing.T) {
	t.Run("expired_during_commit_wait", func(t *testing.T) {
		txn, recorder := newRecordedTxnWithTimeouts(t, nil, 80*time.Millisecond, txnTimeout)
		require.NoError(t, txn.registerSendOrAckOp())
		require.NoError(t, txn.registerSendOrAckOp())

		commit := commitInBackground(context.Background(), txn)
		waitForState(t, txn, TxnCommitting)

		txn.expire()
		txn.endSendOrAckOp(errors.New("send failed"))
		requireResult(t, awaitResult(t, commit), TimeoutError)
		require.Empty(t, recorder.snapshot())
		require.Equal(t, TxnTimeout, txn.GetState())

		txn.endSendOrAckOp(nil)
		requireResult(t, txn.Abort(context.Background()), InvalidStatus)
		require.Empty(t, recorder.snapshot())
		require.Equal(t, TxnTimeout, txn.GetState())
	})

	t.Run("expired_before_failed_op_releases_commit", func(t *testing.T) {
		txn, recorder := newRecordedTxn(t, nil)
		require.NoError(t, txn.registerSendOrAckOp())

		commit := commitInBackground(context.Background(), txn)
		waitForState(t, txn, TxnCommitting)

		txn.expire()
		txn.endSendOrAckOp(errors.New("send failed"))
		err := awaitResult(t, commit)
		requireResult(t, err, InvalidStatus)
		require.ErrorContains(t, err, TxnTimeout.String())
		require.Empty(t, recorder.snapshot())
		require.Equal(t, TxnTimeout, txn.GetState())

		requireResult(t, txn.Abort(context.Background()), InvalidStatus)
		require.Empty(t, recorder.snapshot())
		require.Equal(t, TxnTimeout, txn.GetState())
	})

	t.Run("expired_after_failed_op", func(t *testing.T) {
		txn, recorder := newRecordedTxnWithTimeouts(t, nil, 30*time.Second, 100*time.Millisecond)
		require.NoError(t, txn.registerSendOrAckOp())
		txn.endSendOrAckOp(errors.New("send failed"))
		require.Equal(t, TxnError, txn.GetState())

		waitForState(t, txn, TxnTimeout)
		requireResult(t, txn.Abort(context.Background()), InvalidStatus)
		require.Empty(t, recorder.snapshot())
	})

	t.Run("expired_does_not_overwrite_end_rejected", func(t *testing.T) {
		txn, recorder := newRecordedTxn(t, newError(TransactionNoFoundError, "not found"))
		require.NoError(t, txn.registerSendOrAckOp())
		txn.endSendOrAckOp(errors.New("send failed"))

		requireResult(t, txn.Abort(context.Background()), TransactionNoFoundError)
		require.Equal(t, TxnError, txn.GetState())

		txn.expire()
		require.Equal(t, TxnError, txn.GetState())
		requireResult(t, txn.Abort(context.Background()), InvalidStatus)
		require.Equal(t, []pb.TxnAction{pb.TxnAction_ABORT}, recorder.snapshot())
	})
}
