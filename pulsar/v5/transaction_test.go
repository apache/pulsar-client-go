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
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

func TestTransactionStateString(t *testing.T) {
	for s, want := range map[TransactionState]string{
		TransactionStateOpen:       "Open",
		TransactionStateCommitting: "Committing",
		TransactionStateAborting:   "Aborting",
		TransactionStateCommitted:  "Committed",
		TransactionStateAborted:    "Aborted",
		TransactionStateError:      "Error",
		TransactionStateTimedOut:   "TimedOut",
	} {
		assert.Equal(t, want, s.String())
	}
}

// TestTransactionNotMadeByClient uses a Transaction that Client.NewTransaction did not make: Commit
// and Abort fail with ErrInvalidConfiguration, and State reports TransactionStateError, without
// panicking.
func TestTransactionNotMadeByClient(t *testing.T) {
	for name, txn := range map[string]*Transaction{"zero value": new(Transaction), "nil": nil} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			assert.ErrorIs(t, txn.Commit(ctx), ErrInvalidConfiguration)
			assert.ErrorIs(t, txn.Abort(ctx), ErrInvalidConfiguration)
			assert.Equal(t, TransactionStateError, txn.State())
		})
	}
}

// newTxnTestClient is a client whose coordinator runs on the fakes of f. It never connects.
func newTxnTestClient(t *testing.T, f *tcFakes) *Client {
	t.Helper()
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	c.txnDepsFn = f.deps
	return c
}

func TestNewTransactionValidatesTimeout(t *testing.T) {
	var made atomic.Int32
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	c.txnDepsFn = func() txnDeps { made.Add(1); return txnDeps{} }
	for _, d := range []time.Duration{0, 500 * time.Microsecond, -time.Second} {
		_, err := c.NewTransaction(context.Background(), d)
		assert.ErrorIs(t, err, ErrInvalidConfiguration)
	}
	assert.Zero(t, made.Load())
	c.mu.Lock()
	assert.Nil(t, c.txn)
	c.mu.Unlock()
}

func TestNewTransactionCloseWhileParked(t *testing.T) {
	f := newTCFakes(nil)
	c := newTxnTestClient(t, f)
	parked := async(func() error {
		_, err := c.NewTransaction(context.Background(), time.Minute)
		return err
	})
	f.awaitWatch(t) // the watch never answers
	requirePending(t, parked, 50*time.Millisecond)
	c.mu.Lock()
	tc := c.txn
	c.mu.Unlock()
	require.NotNil(t, tc)
	// Give the coordinator a handler, so that Close waits for it too.
	tc.onTargets(targets(1, map[uint64]*url.URL{0: tcLeaderA}))
	h := tc.handlerOf(0)
	require.NotNil(t, h)

	require.NoError(t, c.Close())
	assert.ErrorIs(t, awaitErr(t, parked), ErrAlreadyClosed)
	assert.True(t, isClosed(tc.watch.done))
	assert.True(t, isClosed(h.done))
	assert.NoError(t, c.Close())
	_, err := c.NewTransaction(context.Background(), time.Minute)
	assert.ErrorIs(t, err, ErrAlreadyClosed)
}

func TestNewTransactionRetriesAfterTerminalFailure(t *testing.T) {
	var supported atomic.Bool
	f := newTCFakes(nil)
	f.pool.features = func(_, _ *url.URL) (bool, bool) {
		if supported.Load() {
			return true, true
		}
		return true, false
	}
	c := newTxnTestClient(t, f)
	_, err := c.NewTransaction(context.Background(), time.Minute)
	assert.ErrorIs(t, err, ErrNotSupported)
	c.mu.Lock()
	first := c.txn
	c.mu.Unlock()
	require.NotNil(t, first)

	supported.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := async(func() error {
		_, err := c.NewTransaction(ctx, time.Minute)
		return err
	})
	require.Eventually(t, func() bool {
		wc := f.pool.connAt(1)
		return wc != nil && len(tcCommands(wc, pb.BaseCommand_WATCH_TC_ASSIGNMENTS)) > 0
	}, dagWatchWait, time.Millisecond)
	wc := f.pool.connAt(1)
	id := tcCommands(wc, pb.BaseCommand_WATCH_TC_ASSIGNMENTS)[0].(*pb.CommandWatchTcAssignments).GetWatchId()
	tcDeliver(wc, id, tcSnapshotUpdate(id, 1, tcAssignment(0, "pulsar://a:6650", "")))
	require.NoError(t, awaitErr(t, done))
	c.mu.Lock()
	assert.NotSame(t, first, c.txn)
	c.mu.Unlock()
	assert.True(t, isClosed(first.watch.done))
}

// guardPool fails the test's check when a connection is taken after the client has closed.
type guardPool struct {
	*fakePool
	closed atomic.Bool
	late   atomic.Int32
}

func (p *guardPool) GetConnection(logical, physical *url.URL, n int32) (internal.Connection, error) {
	if p.closed.Load() {
		p.late.Add(1)
	}
	return p.fakePool.GetConnection(logical, physical, n)
}

func TestNewTransactionRacingCloseLeavesNothingRunning(t *testing.T) {
	for i := 0; i < 200; i++ {
		f := newTCFakes(nil)
		pool := &guardPool{fakePool: f.pool}
		c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
		require.NoError(t, err)
		c.txnDepsFn = func() txnDeps {
			d := f.deps()
			d.pool = pool
			return d
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = c.NewTransaction(ctx, time.Minute)
		}()
		require.NoError(t, c.Close())
		pool.closed.Store(true)
		wg.Wait()
		cancel()

		c.mu.Lock()
		tc := c.txn
		c.mu.Unlock()
		if tc != nil {
			assert.True(t, isClosed(tc.watch.done), "the watch outlived Close")
			for _, h := range tc.handlers {
				assert.True(t, isClosed(h.done), "a handler outlived Close")
			}
		}
		assert.Zero(t, pool.late.Load(), "a connection was taken after Close returned")
	}
}
