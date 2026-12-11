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
	calls []endTxnCall
}

func (r *recordingTxnCoordinator) addPublishPartitionToTxn(*TxnID, []string) error { return nil }

func (r *recordingTxnCoordinator) addSubscriptionToTxn(*TxnID, string, string) error { return nil }

func (r *recordingTxnCoordinator) endTxn(ctx context.Context, id *TxnID, action pb.TxnAction) error {
	r.calls = append(r.calls, endTxnCall{ctx: ctx, id: *id, action: action})
	return nil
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

// TestTransactionAbortAfterFailedOp checks that a transaction whose send or acknowledgment failed
// cannot be committed, but can be aborted, which ends it on the coordinator.
func TestTransactionAbortAfterFailedOp(t *testing.T) {
	// failedTxn returns a transaction with ops operations registered, the first of which failed.
	failedTxn := func(t *testing.T, ops int, opTimeout time.Duration) (*transaction, *recordingTxnCoordinator) {
		t.Helper()
		fake := &recordingTxnCoordinator{}
		txn := newTransactionWith(TxnID{MostSigBits: 1, LeastSigBits: 2}, fake, opTimeout,
			log.DefaultNopLogger(), time.Minute)
		for range ops {
			require.NoError(t, txn.registerSendOrAckOp())
		}
		txn.endSendOrAckOp(errors.New("send failed"))
		require.Equal(t, TxnError, txn.GetState())
		return txn, fake
	}

	t.Run("abort ends it", func(t *testing.T) {
		txn, fake := failedTxn(t, 1, time.Second)
		var e *Error
		require.ErrorAs(t, txn.Commit(context.Background()), &e)
		assert.Equal(t, InvalidStatus, e.Result())
		assert.Empty(t, fake.calls, "Commit does not reach the coordinator")
		assert.Equal(t, TxnError, txn.GetState())

		require.NoError(t, txn.Abort(context.Background()))
		require.Len(t, fake.calls, 1)
		assert.Equal(t, pb.TxnAction_ABORT, fake.calls[0].action)
		assert.Equal(t, TxnAborted, txn.GetState())
	})

	t.Run("ended ctx keeps the error", func(t *testing.T) {
		txn, fake := failedTxn(t, 2, time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		assert.ErrorIs(t, txn.Abort(ctx), context.Canceled, "an operation is still registered")
		assert.Equal(t, TxnError, txn.GetState())
		assert.Empty(t, fake.calls)

		txn.endSendOrAckOp(nil)
		require.NoError(t, txn.Abort(context.Background()))
		require.Len(t, fake.calls, 1)
		assert.Equal(t, pb.TxnAction_ABORT, fake.calls[0].action)
		assert.Equal(t, TxnAborted, txn.GetState())
	})

	t.Run("op timeout keeps the error", func(t *testing.T) {
		txn, fake := failedTxn(t, 2, 50*time.Millisecond)
		var e *Error
		require.ErrorAs(t, txn.Abort(context.Background()), &e)
		assert.Equal(t, TimeoutError, e.Result())
		assert.Equal(t, TxnError, txn.GetState())
		assert.Empty(t, fake.calls)
	})
}
