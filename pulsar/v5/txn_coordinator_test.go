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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

// coordinator starts a coordinator on f, closed when the test ends.
func (f *tcFakes) coordinator(t *testing.T) *txnCoordinator {
	t.Helper()
	c := newTxnCoordinator(f.deps())
	t.Cleanup(c.close)
	return c
}

// awaitWatch waits for the coordinator's watch to register on the first connection, and returns
// that connection and the watch id.
func (f *tcFakes) awaitWatch(t *testing.T) (*fakeConn, uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		c := f.pool.connAt(0)
		return c != nil && len(tcCommands(c, pb.BaseCommand_WATCH_TC_ASSIGNMENTS)) > 0
	}, dagWatchWait, time.Millisecond)
	c := f.pool.connAt(0)
	return c, tcCommands(c, pb.BaseCommand_WATCH_TC_ASSIGNMENTS)[0].(*pb.CommandWatchTcAssignments).GetWatchId()
}

// targets is a snapshot of parallelism coordinators, led as leaders says.
func targets(parallelism uint32, leaders map[uint64]*url.URL) tcTargets {
	t := tcTargets{parallelism: parallelism, leaders: make(map[uint64]*internal.LookupResult, len(leaders))}
	for id, u := range leaders {
		t.leaders[id] = tcTarget(u)
	}
	return t
}

func (c *txnCoordinator) handlerOf(tcID uint64) *tcHandler {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.handlers[tcID]
}

func TestTxnCoordinatorRoundRobinSkipsMissing(t *testing.T) {
	f := newTCFakes(nil)
	c := f.coordinator(t)
	c.onTargets(targets(3, map[uint64]*url.URL{0: tcLeaderA, 2: tcLeaderC}))

	const ttl = 45 * time.Second
	var mosts []uint64
	for i := 0; i < 5; i++ {
		most, least, err := c.newTxn(context.Background(), ttl)
		require.NoError(t, err)
		assert.NotZero(t, least)
		mosts = append(mosts, most)
	}
	cmds := f.rpc.sent(nil, pb.BaseCommand_NEW_TXN)
	addrs := f.rpc.sentAt(pb.BaseCommand_NEW_TXN)
	require.Len(t, cmds, 5)
	leaders := map[uint64]string{0: tcLeaderA.String(), 2: tcLeaderC.String()}
	for i, m := range cmds {
		cmd := m.(*pb.CommandNewTxn)
		require.Contains(t, leaders, cmd.GetTcId())
		assert.Equal(t, leaders[cmd.GetTcId()], addrs[i])
		if i > 0 {
			assert.NotEqual(t, cmds[i-1].(*pb.CommandNewTxn).GetTcId(), cmd.GetTcId())
		}
		require.NotNil(t, cmd.Scalable)
		assert.True(t, cmd.GetScalable())
		assert.Equal(t, uint64(45000), cmd.GetTxnTtlMillis())
		assert.Equal(t, cmd.GetTcId(), mosts[i])
	}
}

func TestTxnCoordinatorParksUntilSnapshot(t *testing.T) {
	f := newTCFakes(nil)
	c := f.coordinator(t)
	wc, id := f.awaitWatch(t)
	var most uint64
	res := async(func() error {
		var err error
		most, _, err = c.newTxn(context.Background(), time.Minute)
		return err
	})
	requirePending(t, res, 100*time.Millisecond)
	assert.Empty(t, f.rpc.sent(nil, pb.BaseCommand_NEW_TXN))

	tcDeliver(wc, id, tcSnapshotUpdate(id, 2, tcAssignment(1, "pulsar://b:6650", "")))
	require.NoError(t, awaitErr(t, res))
	assert.Equal(t, uint64(1), most)
	assert.Len(t, f.rpc.sent(tcLeaderB, pb.BaseCommand_NEW_TXN), 1)

	t.Run("deadline", func(t *testing.T) {
		c := newTCFakes(nil).coordinator(t)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, _, err := c.newTxn(ctx, time.Minute)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond)
	})
}

func TestTxnCoordinatorKeepsHandlerOfMidElectionPartition(t *testing.T) {
	f := newTCFakes(nil)
	c := f.coordinator(t)
	c.onTargets(targets(2, map[uint64]*url.URL{0: tcLeaderA, 1: tcLeaderB}))
	h1 := c.handlerOf(1)
	require.NotNil(t, h1)

	c.onTargets(targets(2, map[uint64]*url.URL{0: tcLeaderA}))
	require.NoError(t, c.EndTxn(context.Background(), 1, 9, pb.TxnAction_COMMIT))
	assert.Len(t, f.rpc.sent(tcLeaderB, pb.BaseCommand_END_TXN), 1)
	assert.Same(t, h1, c.handlerOf(1))

	c.onTargets(targets(2, map[uint64]*url.URL{0: tcLeaderA, 1: tcLeaderC}))
	require.NoError(t, c.EndTxn(context.Background(), 1, 10, pb.TxnAction_COMMIT))
	assert.Len(t, f.rpc.sent(tcLeaderC, pb.BaseCommand_END_TXN), 1)
	assert.Len(t, f.rpc.sent(tcLeaderB, pb.BaseCommand_END_TXN), 1)
	assert.Empty(t, f.rpc.sent(tcLeaderA, pb.BaseCommand_END_TXN))
	assert.Same(t, h1, c.handlerOf(1))
}

func TestTxnCoordinatorCommandsCarryScalable(t *testing.T) {
	f := newTCFakes(nil)
	c := f.coordinator(t)
	c.onTargets(targets(2, map[uint64]*url.URL{0: tcLeaderA, 1: tcLeaderB}))

	partitions := []string{"segment://public/default/orders/0000-7fff-1", "segment://public/default/orders/8000-ffff-2"}
	require.NoError(t, c.AddPublishPartitionToTxn(1, 7, partitions))
	require.NoError(t, c.AddSubscriptionToTxn(1, 7, "topic://public/default/orders", "sub"))
	require.NoError(t, c.EndTxn(context.Background(), 1, 7, pb.TxnAction_ABORT))

	adds := f.rpc.sent(tcLeaderB, pb.BaseCommand_ADD_PARTITION_TO_TXN)
	require.Len(t, adds, 1)
	add := adds[0].(*pb.CommandAddPartitionToTxn)
	assert.Equal(t, uint64(1), add.GetTxnidMostBits())
	assert.Equal(t, uint64(7), add.GetTxnidLeastBits())
	assert.Equal(t, partitions, add.GetPartitions())
	require.NotNil(t, add.Scalable)
	assert.True(t, add.GetScalable())

	subs := f.rpc.sent(tcLeaderB, pb.BaseCommand_ADD_SUBSCRIPTION_TO_TXN)
	require.Len(t, subs, 1)
	sub := subs[0].(*pb.CommandAddSubscriptionToTxn)
	assert.Equal(t, uint64(1), sub.GetTxnidMostBits())
	assert.Equal(t, uint64(7), sub.GetTxnidLeastBits())
	require.Len(t, sub.GetSubscription(), 1)
	assert.Equal(t, "topic://public/default/orders", sub.GetSubscription()[0].GetTopic())
	assert.Equal(t, "sub", sub.GetSubscription()[0].GetSubscription())
	require.NotNil(t, sub.Scalable)
	assert.True(t, sub.GetScalable())

	ends := f.rpc.sent(tcLeaderB, pb.BaseCommand_END_TXN)
	require.Len(t, ends, 1)
	end := ends[0].(*pb.CommandEndTxn)
	assert.Equal(t, uint64(1), end.GetTxnidMostBits())
	assert.Equal(t, uint64(7), end.GetTxnidLeastBits())
	assert.Equal(t, pb.TxnAction_ABORT, end.GetTxnAction())
	require.NotNil(t, end.Scalable)
	assert.True(t, end.GetScalable())

	assert.Empty(t, f.rpc.sent(tcLeaderA, pb.BaseCommand_ADD_PARTITION_TO_TXN))
	assert.Empty(t, f.rpc.sent(tcLeaderA, pb.BaseCommand_ADD_SUBSCRIPTION_TO_TXN))
	assert.Empty(t, f.rpc.sent(tcLeaderA, pb.BaseCommand_END_TXN))
}

func TestTxnCoordinatorAddsBoundedByOperationTimeout(t *testing.T) {
	f := newTCFakes(nil)
	f.operationTimeout = 100 * time.Millisecond
	c := f.coordinator(t)
	for name, add := range map[string]func() error{
		"partition":    func() error { return c.AddPublishPartitionToTxn(0, 1, []string{"p"}) },
		"subscription": func() error { return c.AddSubscriptionToTxn(0, 1, "topic", "sub") },
	} {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			assert.ErrorIs(t, add(), context.DeadlineExceeded)
			assert.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond)
		})
	}
}

func TestTxnCoordinatorFailureAndClose(t *testing.T) {
	t.Run("failure", func(t *testing.T) {
		f := newTCFakes(nil)
		c := f.coordinator(t)
		wc, id := f.awaitWatch(t)
		parked := async(func() error {
			_, _, err := c.newTxn(context.Background(), time.Minute)
			return err
		})
		requirePending(t, parked, 50*time.Millisecond)
		assert.NoError(t, c.failure())

		tcDeliver(wc, id, tcErrorUpdate(id, pb.ServerError_AuthorizationError))
		assert.ErrorIs(t, awaitErr(t, parked), ErrAuthorization)
		assert.ErrorIs(t, c.failure(), ErrAuthorization)
		_, _, err := c.newTxn(context.Background(), time.Minute)
		assert.ErrorIs(t, err, ErrAuthorization)
		assert.ErrorIs(t, c.EndTxn(context.Background(), 0, 1, pb.TxnAction_COMMIT), ErrAuthorization)
		assert.ErrorIs(t, c.AddPublishPartitionToTxn(0, 1, []string{"p"}), ErrAuthorization)

		c.close()
		_, _, err = c.newTxn(context.Background(), time.Minute)
		assert.ErrorIs(t, err, ErrAlreadyClosed)
	})
	t.Run("close", func(t *testing.T) {
		f := newTCFakes(func(c tcCall) tcReply {
			if c.typ == pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST {
				return tcReply{wait: make(chan struct{})} // never answers
			}
			return tcReply{}
		})
		c := f.coordinator(t)
		f.awaitWatch(t)
		newTxn := async(func() error {
			_, _, err := c.newTxn(context.Background(), time.Minute)
			return err
		})
		endTxn1 := async(func() error { return c.EndTxn(context.Background(), 1, 1, pb.TxnAction_COMMIT) })
		endTxn2 := async(func() error { return c.EndTxn(context.Background(), 2, 1, pb.TxnAction_COMMIT) })
		requirePending(t, newTxn, 50*time.Millisecond)
		// The handlers of 0 and 1 never connect, and 2 has none.
		c.onTargets(targets(3, map[uint64]*url.URL{0: tcLeaderA, 1: tcLeaderB}))
		require.Eventually(t, func() bool {
			return len(f.rpc.sent(nil, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST)) == 2
		}, dagWatchWait, time.Millisecond)
		requirePending(t, endTxn1, 20*time.Millisecond)

		c.close()
		c.close()
		for _, ch := range []<-chan error{newTxn, endTxn1, endTxn2} {
			assert.ErrorIs(t, awaitErr(t, ch), ErrAlreadyClosed)
		}
		_, _, err := c.newTxn(context.Background(), time.Minute)
		assert.ErrorIs(t, err, ErrAlreadyClosed)
		assert.ErrorIs(t, c.AddSubscriptionToTxn(0, 1, "topic", "sub"), ErrAlreadyClosed)
		assert.NoError(t, c.failure())

		assert.True(t, isClosed(c.watch.done))
		require.Len(t, c.handlers, 2)
		for _, h := range c.handlers {
			assert.True(t, isClosed(h.done))
		}
		c.onTargets(targets(3, map[uint64]*url.URL{2: tcLeaderC})) // ignored once closed
		assert.Len(t, c.handlers, 2)
	})
}
