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
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

func TestErrorIsSentinel(t *testing.T) {
	err := newError(CategoryNotFound, "x", io.EOF)
	assert.True(t, errors.Is(err, ErrNotFound))
	assert.False(t, errors.Is(err, ErrTimeout))
	assert.True(t, errors.Is(err, io.EOF))
	assert.False(t, errors.Is(err, newError(CategoryNotFound, "y", nil)))
}

func TestFromV4Error(t *testing.T) {
	tests := []struct {
		name string
		in   error
		want error
	}{
		{"topic not found", pulsar.ErrTopicNotfound, ErrNotFound},
		{"wrapped producer fenced", fmt.Errorf("w: %w", pulsar.ErrProducerFenced), ErrProducerBusy},
		{"send timeout", pulsar.ErrSendTimeout, ErrTimeout},
		{"memory full", pulsar.ErrMemoryBufferIsFull, ErrMemoryBufferFull},
		{"server error", errors.New("server error: ProducerFenced: x"), ErrProducerBusy},
		{"server error unknown name", errors.New("server error: Nope: x"), ErrUnknown},
		{"request timed out", internal.ErrRequestTimeOut, ErrTimeout},
		{"wrapped request timed out", fmt.Errorf("w: %w", internal.ErrRequestTimeOut), ErrTimeout},
		{"connection closed", internal.ErrConnectionClosed, ErrNotConnected},
		// v4 fails the requests pending on a connection that closes with an unexported copy.
		{"copy of connection closed", errors.New("connection closed"), ErrNotConnected},
		{"canceled", context.Canceled, context.Canceled},
		{"deadline", context.DeadlineExceeded, context.DeadlineExceeded},
		{"plain", errors.New("boom"), ErrUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := fromV4Error(tt.in)
			assert.True(t, errors.Is(got, tt.want), "got %v", got)
		})
	}
	assert.NoError(t, fromV4Error(nil))
	assert.Equal(t, context.Canceled, fromV4Error(context.Canceled))
	already := newError(CategoryCrypto, "m", nil)
	assert.Same(t, already, fromV4Error(already))
	assert.True(t, errors.Is(fromV4Error(pulsar.ErrTopicNotfound), pulsar.ErrTopicNotfound))
}

func TestFromServerError(t *testing.T) {
	err := fromServerError(pb.ServerError_TopicTerminatedError, "gone")
	assert.True(t, errors.Is(err, ErrTopicTerminated))
	assert.Equal(t, "gone", err.Message)
	assert.True(t, errors.Is(fromServerError(pb.ServerError_PersistenceError, ""), ErrUnknown))
}

// failingCoordinator answers every EndTxn with a coordinator error.
type failingCoordinator struct{ code pb.ServerError }

func (failingCoordinator) AddPublishPartitionToTxn(_, _ uint64, _ []string) error { return nil }
func (failingCoordinator) AddSubscriptionToTxn(_, _ uint64, _, _ string) error    { return nil }
func (f failingCoordinator) EndTxn(context.Context, uint64, uint64, pb.TxnAction) error {
	return &v5bridge.TxnServerError{Code: f.code}
}

// v4CommitError is the error that a v4 Commit returns when the coordinator answers code.
func v4CommitError(t *testing.T, code pb.ServerError) error {
	t.Helper()
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	txn, err := v5bridge.NewTransaction(c.v4, failingCoordinator{code}, 0, 1, time.Minute)
	require.NoError(t, err)
	err = txn.(pulsar.Transaction).Commit(context.Background())
	var v4err *pulsar.Error
	require.ErrorAs(t, err, &v4err)
	return err
}

func TestTransactionErrorsMapToConflict(t *testing.T) {
	for name, err := range map[string]error{
		"v4 transaction error":  errors.Join(pulsar.ErrTransaction, errors.New("x")),
		"transaction timeout":   errors.Join(pulsar.ErrTransaction, context.DeadlineExceeded),
		"invalid status":        v4CommitError(t, pb.ServerError_InvalidTxnStatus),
		"transaction not found": v4CommitError(t, pb.ServerError_TransactionNotFound),
		"server error":          &v5bridge.TxnServerError{Code: pb.ServerError_TransactionConflict},
	} {
		t.Run(name, func(t *testing.T) {
			assert.ErrorIs(t, fromV4Error(err), ErrTransactionConflict)
		})
	}
}
