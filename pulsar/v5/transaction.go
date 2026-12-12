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
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// TransactionState is the state of a Transaction.
type TransactionState int

// The states of a Transaction.
const (
	// TransactionStateOpen means that the transaction can be used to send and acknowledge messages.
	TransactionStateOpen TransactionState = iota
	// TransactionStateCommitting means that Commit has been called and has not finished.
	TransactionStateCommitting
	// TransactionStateAborting means that Abort has been called and has not finished.
	TransactionStateAborting
	// TransactionStateCommitted means that the transaction has been committed.
	TransactionStateCommitted
	// TransactionStateAborted means that the transaction has been aborted.
	TransactionStateAborted
	// TransactionStateError means that an operation of the transaction failed for good. A
	// transaction whose send or acknowledgment failed cannot be committed, but can be aborted.
	TransactionStateError
	// TransactionStateTimedOut means that the timeout of the transaction has passed, or that a Commit
	// or an Abort of the open transaction waited longer than the client's operation timeout for its
	// sends and acknowledgments in flight. The transaction can no longer be used, and the broker
	// aborts it.
	TransactionStateTimedOut
)

// String returns the name of the state.
func (s TransactionState) String() string {
	switch s {
	case TransactionStateOpen:
		return "Open"
	case TransactionStateCommitting:
		return "Committing"
	case TransactionStateAborting:
		return "Aborting"
	case TransactionStateCommitted:
		return "Committed"
	case TransactionStateAborted:
		return "Aborted"
	case TransactionStateError:
		return "Error"
	case TransactionStateTimedOut:
		return "TimedOut"
	default:
		return "Unknown"
	}
}

// Transaction groups sends and acknowledgements that are committed or aborted together. It is
// made by Client.NewTransaction and is safe for concurrent use. A Transaction that NewTransaction
// did not make, such as new(Transaction), cannot be used: Commit, Abort, and the sends and
// acknowledgments in it fail with ErrInvalidConfiguration, and State returns TransactionStateError.
type Transaction struct {
	v4 pulsar.Transaction
}

// checkTransaction fails with ErrInvalidConfiguration unless txn was made by Client.NewTransaction.
func checkTransaction(txn *Transaction) error {
	switch {
	case txn == nil:
		return newError(CategoryInvalidConfiguration, "the transaction must not be nil", nil)
	case txn.v4 == nil:
		return newError(CategoryInvalidConfiguration, "the transaction was not made by Client.NewTransaction", nil)
	default:
		return nil
	}
}

// checkOpen fails with ErrTransactionConflict unless t, which NewTransaction made, is open.
func (t *Transaction) checkOpen() error {
	if t.v4.GetState() != pulsar.TxnOpen {
		return newError(CategoryTransactionConflict, fmt.Sprintf("the transaction is %s, not Open", t.State()), nil)
	}
	return nil
}

// NewTransaction begins a transaction that is aborted by the broker once timeout has passed. The
// timeout must be at least 1 ms. It waits for a transaction coordinator until ctx ends.
func (c *Client) NewTransaction(ctx context.Context, timeout time.Duration) (*Transaction, error) {
	if timeout < time.Millisecond {
		return nil, newError(CategoryInvalidConfiguration, "the transaction timeout must be at least 1 ms", nil)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tc, err := c.coordinator()
	if err != nil {
		return nil, fromV4Error(err)
	}
	most, least, err := tc.newTxn(ctx, timeout)
	if err != nil {
		return nil, fromV4Error(err)
	}
	v4, err := v5bridge.NewTransaction(c.v4, tc, most, least, timeout)
	if err != nil {
		return nil, fromV4Error(err)
	}
	return &Transaction{v4: v4.(pulsar.Transaction)}, nil
}

// Commit commits the transaction. It waits, until ctx ends, for the sends and acknowledgments of
// the transaction that are in flight on a segment to complete, for up to the client's operation
// timeout, then for the coordinator. It does not wait for a send that the producer still holds
// before it hands it to a segment, and it fails on its own only for a send or an acknowledgment that
// failed after the transaction recorded it: one that failed before, as when adding its segment or
// its subscription to the transaction failed, leaves the transaction open. So call Commit once the
// sends and acknowledgments of the transaction have completed, and only if they all succeeded (see
// ProducerMessage.Transaction); otherwise abort the transaction.
//
// Committing a transaction that is not open fails with ErrTransactionConflict. So does Commit when
// a send or an acknowledgment failed after the transaction recorded it, also while Commit waits for
// it: the transaction is then in TransactionStateError, and the application aborts it and retries
// the work in a new transaction. If the operations in flight outlast the operation timeout, Commit
// fails with ErrTimeout, and the transaction is in TransactionStateTimedOut: it can no longer be
// committed or aborted, and the broker aborts it when its timeout passes.
func (t *Transaction) Commit(ctx context.Context) error {
	if err := checkTransaction(t); err != nil {
		return err
	}
	return fromV4Error(t.v4.Commit(ctx))
}

// Abort aborts the transaction. As Commit does, it waits, until ctx ends, for the sends and
// acknowledgments of the transaction that are in flight on a segment to complete, for up to the
// client's operation timeout, then for the coordinator. It also aborts a transaction in
// TransactionStateError whose send or acknowledgment failed, so that the coordinator ends it at once
// rather than when it times out. Aborting a transaction that has ended, as when it committed,
// aborted or timed out, or when the coordinator refused to commit or abort it, or that is committing
// or aborting, fails with ErrTransactionConflict. If the operations in flight outlast the operation
// timeout, Abort fails with ErrTimeout: an open transaction is then in TransactionStateTimedOut,
// which a later Abort refuses, and the broker aborts it when its timeout passes; a transaction in
// TransactionStateError stays in it, and can be aborted again.
func (t *Transaction) Abort(ctx context.Context) error {
	if err := checkTransaction(t); err != nil {
		return err
	}
	return fromV4Error(t.v4.Abort(ctx))
}

// State returns the state of the transaction, which is TransactionStateError for a Transaction that
// Client.NewTransaction did not make.
func (t *Transaction) State() TransactionState {
	if checkTransaction(t) != nil {
		return TransactionStateError
	}
	switch t.v4.GetState() {
	case pulsar.TxnCommitting:
		return TransactionStateCommitting
	case pulsar.TxnAborting:
		return TransactionStateAborting
	case pulsar.TxnCommitted:
		return TransactionStateCommitted
	case pulsar.TxnAborted:
		return TransactionStateAborted
	case pulsar.TxnError:
		return TransactionStateError
	case pulsar.TxnTimeout:
		return TransactionStateTimedOut
	default:
		return TransactionStateOpen
	}
}
