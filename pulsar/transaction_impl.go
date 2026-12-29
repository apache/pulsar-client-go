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
	"slices"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

type subscription struct {
	topic        string
	subscription string
}

type transaction struct {
	mu                       sync.Mutex
	txnID                    TxnID
	state                    atomic.Int32
	tcClient                 *transactionCoordinatorClient
	registerPartitions       map[string]bool
	registerAckSubscriptions map[subscription]bool
	// opsFlow It has two effects:
	// 1. Wait all the operations of sending and acking messages with the transaction complete
	// by reading msg from the chan.
	// 2. Prevent sending or acking messages with a committed or aborted transaction.
	// opsCount is record the number of the uncompleted operations.
	// opsFlow
	//   Write:
	//     1. When the transaction is created, a bool will be written to opsFlow chan.
	//     2. When the opsCount decrement from 1 to 0, a new bool will be written to opsFlow chan.
	//     3. When get a retryable error after committing or aborting the transaction,
	//        a bool will be written to opsFlow chan.
	//   Read:
	//     1. When the transaction is committed or aborted, a bool will be read from opsFlow chan.
	//     2. When the opsCount increment from 0 to 1, a bool will be read from opsFlow chan.
	opsFlow   chan bool
	opsCount  atomic.Int32
	opTimeout time.Duration
	// opFailed records that a send or an acknowledgment of the transaction failed: the transaction
	// can then be aborted, but not committed.
	opFailed atomic.Bool
	// endRejected records that the coordinator answered a commit or an abort of the transaction with
	// TransactionNotFound or InvalidStatus: the transaction can then be neither committed nor aborted.
	endRejected atomic.Bool
	// endRetryable is set when Commit or Abort got an error from the transaction
	// coordinator that does not end the transaction. The state then stays
	// TxnCommitting or TxnAborting, because the coordinator may have processed the
	// request, so sends and acks stay refused; only Commit or Abort may try again.
	// It is only true while no Commit or Abort is running.
	endRetryable atomic.Bool
	log          log.Logger
}

func newTransaction(id TxnID, tcClient *transactionCoordinatorClient, timeout time.Duration) *transaction {
	transaction := &transaction{
		txnID:                    id,
		registerPartitions:       make(map[string]bool),
		registerAckSubscriptions: make(map[subscription]bool),
		opsFlow:                  make(chan bool, 1),
		opTimeout:                tcClient.client.operationTimeout,
		tcClient:                 tcClient,
	}
	transaction.state.Store(int32(TxnOpen))
	// This means there are not pending requests with this transaction. The transaction can be committed or aborted.
	transaction.opsFlow <- true
	go func() {
		// Set the state of the transaction to timeout after timeout
		<-time.After(timeout)
		transaction.state.CompareAndSwap(int32(TxnOpen), int32(TxnTimeout))
	}()
	transaction.log = tcClient.log.SubLogger(log.Fields{})
	return transaction
}

func (txn *transaction) GetState() TxnState {
	return TxnState(txn.state.Load())
}

// Commit commits the transaction once its operations have completed. If one of them failed, before
// or while Commit waits, Commit fails with InvalidStatus without asking the coordinator, and leaves
// the transaction in TxnError, which Abort ends.
//
// If the coordinator answers with an error that does not end the transaction, such as a timeout,
// the transaction stays in TxnCommitting and Commit or Abort can be called again.
func (txn *transaction) Commit(ctx context.Context) error {
	from, ok := txn.startEndTxn(TxnCommitting, TxnCommitting)
	if !ok {
		return newError(InvalidStatus, txnStateErrorMessage(TxnOpen, TxnState(txn.state.Load())))
	}

	// Wait for all operations to complete
	select {
	case <-txn.opsFlow:
	case <-ctx.Done():
		txn.restore(TxnCommitting, from)
		return ctx.Err()
	case <-time.After(txn.opTimeout):
		if from == TxnOpen {
			txn.state.CompareAndSwap(int32(TxnCommitting), int32(TxnTimeout))
		} else {
			txn.restore(TxnCommitting, from)
		}
		return newError(TimeoutError, "There are some operations that are not completed after the timeout.")
	}
	if ctx.Err() != nil {
		// The select picks at random when both cases are ready: a canceled call must not send.
		txn.opsFlow <- true
		txn.restore(TxnCommitting, from)
		return ctx.Err()
	}
	if txn.opFailed.Load() {
		// Committing would leave out what the failed operation did.
		txn.state.Store(int32(TxnError))
		txn.opsFlow <- true
		return newError(InvalidStatus, "A send or an acknowledgment of the transaction failed: abort it")
	}
	// Send commit transaction command to transaction coordinator
	err := txn.tcClient.endTxn(&txn.txnID, pb.TxnAction_COMMIT)
	if err == nil {
		txn.state.Store(int32(TxnCommitted))
	} else {
		var e *Error
		if errors.As(err, &e) && (e.Result() == TransactionNoFoundError || e.Result() == InvalidStatus) {
			txn.endRejected.Store(true)
			txn.state.Store(int32(TxnError))
			return err
		}
		txn.opsFlow <- true
		// The error is retryable: keep the state, the coordinator may have
		// processed the request, and let Commit or Abort try again.
		txn.endRetryable.Store(true)
	}
	return err
}

// Abort aborts the transaction. It also aborts a transaction in TxnError whose send or
// acknowledgment failed, which Commit refuses: the coordinator then ends it at once rather than when
// it times out. It refuses a transaction in TxnError that the coordinator refused to end.
//
// If the coordinator answers with an error that does not end the transaction, such as a timeout,
// the transaction stays in TxnAborting and Commit or Abort can be called again.
func (txn *transaction) Abort(ctx context.Context) error {
	from, ok := txn.startEndTxn(TxnAborting, TxnCommitting, TxnAborting)
	if !ok {
		from = TxnError
		if !txn.state.CompareAndSwap(int32(TxnError), int32(TxnAborting)) {
			return abortRefusal(TxnState(txn.state.Load()))
		}
		// The flags are read once Abort holds the transaction, which no other Commit or Abort can
		// end meanwhile.
		if !txn.opFailed.Load() || txn.endRejected.Load() {
			txn.state.CompareAndSwap(int32(TxnAborting), int32(TxnError))
			return abortRefusal(TxnError)
		}
	}

	// Wait for all operations to complete
	select {
	case <-txn.opsFlow:
	case <-ctx.Done():
		txn.restore(TxnAborting, from)
		return ctx.Err()
	case <-time.After(txn.opTimeout):
		if from == TxnOpen {
			txn.state.CompareAndSwap(int32(TxnAborting), int32(TxnTimeout))
		} else {
			txn.restore(TxnAborting, from)
		}
		return newError(TimeoutError, "There are some operations that are not completed after the timeout.")
	}
	if ctx.Err() != nil {
		// The select picks at random when both cases are ready: a canceled call must not send.
		txn.opsFlow <- true
		txn.restore(TxnAborting, from)
		return ctx.Err()
	}
	// Send abort transaction command to transaction coordinator
	err := txn.tcClient.endTxn(&txn.txnID, pb.TxnAction_ABORT)
	if err == nil {
		txn.state.Store(int32(TxnAborted))
	} else {
		var e *Error
		if errors.As(err, &e) && (e.Result() == TransactionNoFoundError || e.Result() == InvalidStatus) {
			txn.endRejected.Store(true)
			txn.state.Store(int32(TxnError))
			return err
		}
		txn.opsFlow <- true
		// The error is retryable: keep the state, the coordinator may have
		// processed the request, and let Commit or Abort try again.
		txn.endRetryable.Store(true)
	}
	return err
}

// startEndTxn moves the transaction to the state `to` before it is committed or
// aborted, and returns the state it moved from. It accepts TxnOpen, or one of
// retryFrom when an earlier Commit or Abort got a retryable error. It reports false
// and changes nothing if the state does not allow it.
func (txn *transaction) startEndTxn(to TxnState, retryFrom ...TxnState) (TxnState, bool) {
	if txn.state.CompareAndSwap(int32(TxnOpen), int32(to)) {
		return TxnOpen, true
	}
	// Taking the flag first lets only one retry run, and no other Commit or Abort
	// can change the state while the flag is taken.
	if txn.endRetryable.CompareAndSwap(true, false) {
		from := TxnState(txn.state.Load())
		if slices.Contains(retryFrom, from) {
			txn.state.Store(int32(to))
			return from, true
		}
		txn.endRetryable.Store(true)
	}
	return 0, false
}

// restore puts the state of a Commit or an Abort that did not end the transaction back from during
// to from, the state it came from. A transaction that came from TxnOpen goes to TxnError instead if
// one of its operations failed meanwhile, which endSendOrAckOp could not record while the state
// was during. A transaction that came from TxnCommitting or TxnAborting can be retried again.
func (txn *transaction) restore(during, from TxnState) {
	if !txn.state.CompareAndSwap(int32(during), int32(from)) {
		return
	}
	switch from {
	case TxnOpen:
		if txn.opFailed.Load() {
			txn.state.CompareAndSwap(int32(TxnOpen), int32(TxnError))
		}
	case TxnCommitting, TxnAborting:
		txn.endRetryable.Store(true)
	}
}

// abortRefusal returns the error of an Abort that a transaction in state refuses.
func abortRefusal(state TxnState) error {
	return newError(InvalidStatus, fmt.Sprintf(
		"Expected transaction state: TxnOpen, or TxnError after a failed send or acknowledgment, actual: %s",
		state))
}

func (txn *transaction) registerSendOrAckOp() error {
	if txn.opsCount.Add(1) == 1 {
		// There are new operations that were not completed
		select {
		case <-txn.opsFlow:
			return nil
		case <-time.After(txn.opTimeout):
			if err := txn.verifyOpen(); err != nil {
				return err
			}
			return newError(TimeoutError, "Failed to get the semaphore to register the send/ack operation")
		}
	}
	return nil
}

// endSendOrAckOp ends an operation that registerSendOrAckOp registered. An operation that failed
// moves an open transaction to TxnError; a Commit or an Abort in progress finds it recorded.
func (txn *transaction) endSendOrAckOp(err error) {
	if err != nil {
		txn.opFailed.Store(true)
		txn.state.CompareAndSwap(int32(TxnOpen), int32(TxnError))
	}
	if txn.opsCount.Add(-1) == 0 {
		// This means there are no pending send/ack requests
		txn.opsFlow <- true
	}
}

func (txn *transaction) registerProducerTopic(topic string) error {
	if err := txn.verifyOpen(); err != nil {
		return err
	}
	_, ok := txn.registerPartitions[topic]
	if !ok {
		txn.mu.Lock()
		defer txn.mu.Unlock()
		if _, ok = txn.registerPartitions[topic]; !ok {
			err := txn.tcClient.addPublishPartitionToTxn(&txn.txnID, []string{topic})
			if err != nil {
				return err
			}
			txn.registerPartitions[topic] = true
		}
	}
	return nil
}

func (txn *transaction) registerAckTopic(topic string, subName string) error {
	if err := txn.verifyOpen(); err != nil {
		return err
	}
	sub := subscription{
		topic:        topic,
		subscription: subName,
	}
	_, ok := txn.registerAckSubscriptions[sub]
	if !ok {
		txn.mu.Lock()
		defer txn.mu.Unlock()
		if _, ok = txn.registerAckSubscriptions[sub]; !ok {
			err := txn.tcClient.addSubscriptionToTxn(&txn.txnID, topic, subName)
			if err != nil {
				return err
			}
			txn.registerAckSubscriptions[sub] = true
		}
	}
	return nil
}

func (txn *transaction) GetTxnID() TxnID {
	return txn.txnID
}

func (txn *transaction) verifyOpen() error {
	txnState := txn.state.Load()
	if txnState != int32(TxnOpen) {
		return newError(InvalidStatus, txnStateErrorMessage(TxnOpen, TxnState(txnState)))
	}
	return nil
}

func (state TxnState) String() string {
	switch state {
	case TxnOpen:
		return "TxnOpen"
	case TxnCommitting:
		return "TxnCommitting"
	case TxnAborting:
		return "TxnAborting"
	case TxnCommitted:
		return "TxnCommitted"
	case TxnAborted:
		return "TxnAborted"
	case TxnTimeout:
		return "TxnTimeout"
	case TxnError:
		return "TxnError"
	default:
		return "Unknown"
	}
}

//nolint:unparam
func txnStateErrorMessage(expected, actual TxnState) string {
	return fmt.Sprintf("Expected transaction state: %s, actual: %s", expected, actual)
}
