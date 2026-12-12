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
	tcClient                 txnCoordinator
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
	log         log.Logger
}

// txnCoordinator is what a transaction needs of its coordinator.
type txnCoordinator interface {
	addPublishPartitionToTxn(id *TxnID, partitions []string) error
	addSubscriptionToTxn(id *TxnID, topic string, subscription string) error
	endTxn(ctx context.Context, id *TxnID, action pb.TxnAction) error
}

func newTransaction(id TxnID, tcClient *transactionCoordinatorClient, timeout time.Duration) *transaction {
	return newTransactionWith(id, tcClient, tcClient.client.operationTimeout, tcClient.log, timeout)
}

// newTransactionWith makes a transaction that runs on tc.
func newTransactionWith(id TxnID, tc txnCoordinator, opTimeout time.Duration, logger log.Logger,
	timeout time.Duration) *transaction {
	transaction := &transaction{
		txnID:                    id,
		registerPartitions:       make(map[string]bool),
		registerAckSubscriptions: make(map[subscription]bool),
		opsFlow:                  make(chan bool, 1),
		opTimeout:                opTimeout,
		tcClient:                 tc,
	}
	transaction.state.Store(int32(TxnOpen))
	// This means there are not pending requests with this transaction. The transaction can be committed or aborted.
	transaction.opsFlow <- true
	go func() {
		// Set the state of the transaction to timeout after timeout
		<-time.After(timeout)
		transaction.state.CompareAndSwap(int32(TxnOpen), int32(TxnTimeout))
	}()
	transaction.log = logger.SubLogger(log.Fields{})
	return transaction
}

func (txn *transaction) GetState() TxnState {
	return TxnState(txn.state.Load())
}

// Commit commits the transaction once its operations have completed. If one of them failed, before
// or while Commit waits, Commit fails with InvalidStatus without asking the coordinator, and leaves
// the transaction in TxnError, which Abort ends.
func (txn *transaction) Commit(ctx context.Context) error {
	if !(txn.state.CompareAndSwap(int32(TxnOpen), int32(TxnCommitting))) {
		txnState := txn.state.Load()
		return newError(InvalidStatus, txnStateErrorMessage(TxnOpen, TxnState(txnState)))
	}

	// Wait for all operations to complete
	select {
	case <-txn.opsFlow:
	case <-ctx.Done():
		txn.restore(TxnCommitting, TxnOpen)
		return ctx.Err()
	case <-time.After(txn.opTimeout):
		txn.state.CompareAndSwap(int32(TxnCommitting), int32(TxnTimeout))
		return newError(TimeoutError, "There are some operations that are not completed after the timeout.")
	}
	if txn.opFailed.Load() {
		// Committing would leave out what the failed operation did.
		txn.state.Store(int32(TxnError))
		txn.opsFlow <- true
		return newError(InvalidStatus, "A send or an acknowledgment of the transaction failed: abort it")
	}
	// Send commit transaction command to transaction coordinator
	err := txn.tcClient.endTxn(ctx, &txn.txnID, pb.TxnAction_COMMIT)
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
	}
	return err
}

// Abort aborts the transaction. It also aborts a transaction in TxnError whose send or
// acknowledgment failed, which Commit refuses: the coordinator then ends it at once rather than when
// it times out. It refuses at once a transaction in TxnError that the coordinator refused to end. If
// ctx ends, or opTimeout passes, before the registered operations complete, Abort fails and the state
// goes back to what it was, except that an open transaction becomes TxnTimeout when opTimeout
// passes, as with Commit.
func (txn *transaction) Abort(ctx context.Context) error {
	from := TxnOpen
	if !txn.state.CompareAndSwap(int32(TxnOpen), int32(TxnAborting)) {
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
	// Send abort transaction command to transaction coordinator
	err := txn.tcClient.endTxn(ctx, &txn.txnID, pb.TxnAction_ABORT)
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
	}
	return err
}

// restore puts the state of a Commit or an Abort that did not end the transaction back from during
// to from, the state it came from. A transaction that came from TxnOpen goes to TxnError instead if
// one of its operations failed meanwhile, which endSendOrAckOp could not record while the state
// was during.
func (txn *transaction) restore(during, from TxnState) {
	if txn.state.CompareAndSwap(int32(during), int32(from)) && from == TxnOpen && txn.opFailed.Load() {
		txn.state.CompareAndSwap(int32(TxnOpen), int32(TxnError))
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
	txn.mu.Lock()
	defer txn.mu.Unlock()
	if !txn.registerPartitions[topic] {
		if err := txn.tcClient.addPublishPartitionToTxn(&txn.txnID, []string{topic}); err != nil {
			return err
		}
		txn.registerPartitions[topic] = true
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
	txn.mu.Lock()
	defer txn.mu.Unlock()
	if !txn.registerAckSubscriptions[sub] {
		if err := txn.tcClient.addSubscriptionToTxn(&txn.txnID, topic, subName); err != nil {
			return err
		}
		txn.registerAckSubscriptions[sub] = true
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
