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
