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
