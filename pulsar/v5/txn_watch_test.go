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
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

var tcServiceURL = &url.URL{Scheme: "pulsar", Host: "service:6650"}

// tcWatchHarness runs a tcWatch on fakes and collects its callbacks.
type tcWatchHarness struct {
	pool   *fakePool
	lookup *fakeLookup
	w      *tcWatch

	mu       sync.Mutex
	targets  []tcTargets
	failures []error
}

func (h *tcWatchHarness) onTargets(t tcTargets) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.targets = append(h.targets, t)
}

func (h *tcWatchHarness) onFailure(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.failures = append(h.failures, err)
}

func (h *tcWatchHarness) targetCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.targets)
}

func (h *tcWatchHarness) failureList() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]error(nil), h.failures...)
}

// newTCWatchHarness starts a watch whose pool answers features for every connection.
func newTCWatchHarness(t *testing.T, tlsClient bool, listener string,
	features func(logical, physical *url.URL) (bool, bool), proxied bool) *tcWatchHarness {
	t.Helper()
	return newTCWatchHarnessOn(t, &fakePool{features: features, proxied: proxied}, tlsClient, listener)
}

// newTCWatchHarnessOn starts a watch that dials with pool.
func newTCWatchHarnessOn(t *testing.T, pool *fakePool, tlsClient bool, listener string) *tcWatchHarness {
	t.Helper()
	h := &tcWatchHarness{lookup: &fakeLookup{}, pool: pool}
	h.w = newTCWatch(txnDeps{
		pool:             h.pool,
		rpc:              &fakeRPC{},
		lookup:           h.lookup,
		serviceHost:      func() (*url.URL, error) { return tcServiceURL, nil },
		logger:           log.DefaultNopLogger(),
		tls:              tlsClient,
		listenerName:     listener,
		operationTimeout: time.Second,
	}, h.onTargets, h.onFailure)
	t.Cleanup(h.w.close)
	return h
}

func tcCapable(_, _ *url.URL) (bool, bool) { return true, true }

// tcCommands returns the commands of type typ sent on c.
func tcCommands(c *fakeConn, typ pb.BaseCommand_Type) []proto.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []proto.Message
	for _, s := range c.sent {
		if s.cmdType == typ {
			out = append(out, s.msg)
		}
	}
	return out
}

// awaitWatch waits for the WATCH_TC_ASSIGNMENTS sent on the connection of the i-th
// GetConnection call, and returns the connection and the watch id.
func (h *tcWatchHarness) awaitWatch(t *testing.T, i int) (*fakeConn, uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		c := h.pool.connAt(i)
		return c != nil && len(tcCommands(c, pb.BaseCommand_WATCH_TC_ASSIGNMENTS)) > 0
	}, dagWatchWait, time.Millisecond)
	c := h.pool.connAt(i)
	cmds := tcCommands(c, pb.BaseCommand_WATCH_TC_ASSIGNMENTS)
	return c, cmds[len(cmds)-1].(*pb.CommandWatchTcAssignments).GetWatchId()
}

func (h *tcWatchHarness) awaitTargets(t *testing.T, n int) tcTargets {
	t.Helper()
	require.Eventually(t, func() bool { return h.targetCount() >= n }, dagWatchWait, time.Millisecond)
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.targets[n-1]
}

func (h *tcWatchHarness) awaitFailure(t *testing.T) error {
	t.Helper()
	require.Eventually(t, func() bool { return len(h.failureList()) > 0 }, dagWatchWait, time.Millisecond)
	return h.failureList()[0]
}

func tcAssignment(id uint64, plain, tlsURL string) *pb.TcAssignment {
	a := &pb.TcAssignment{TcId: proto.Uint64(id)}
	if plain != "" {
		a.BrokerServiceUrl = proto.String(plain)
	}
	if tlsURL != "" {
		a.BrokerServiceUrlTls = proto.String(tlsURL)
	}
	return a
}

func tcSnapshotUpdate(watchID uint64, parallelism uint32, as ...*pb.TcAssignment) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_WATCH_TC_ASSIGNMENTS_UPDATE.Enum(),
		WatchTcAssignmentsUpdate: &pb.CommandWatchTcAssignmentsUpdate{
			WatchId:  proto.Uint64(watchID),
			Snapshot: &pb.TcAssignmentsSnapshot{Parallelism: proto.Uint32(parallelism), Assignments: as},
		},
	}
}

func tcErrorUpdate(watchID uint64, code pb.ServerError) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_WATCH_TC_ASSIGNMENTS_UPDATE.Enum(),
		WatchTcAssignmentsUpdate: &pb.CommandWatchTcAssignmentsUpdate{
			WatchId: proto.Uint64(watchID),
			Error:   code.Enum(),
			Message: proto.String("boom"),
		},
	}
}

func tcDeliver(c *fakeConn, id uint64, cmd *pb.BaseCommand) {
	c.handler(id).HandleScalableCommand(cmd)
}

func TestTCWatchAppliesSnapshot(t *testing.T) {
	h := newTCWatchHarness(t, false, "", tcCapable, false)
	c, id := h.awaitWatch(t, 0)
	assert.Equal(t, [][2]string{{tcServiceURL.String(), tcServiceURL.String()}}, h.pool.getConnectionAddrs())
	assert.True(t, c.registered(id))
	assert.Len(t, tcCommands(c, pb.BaseCommand_WATCH_TC_ASSIGNMENTS), 1)

	tcDeliver(c, id, tcSnapshotUpdate(id, 2,
		tcAssignment(0, "pulsar://a:6650", ""), tcAssignment(1, "pulsar://b:6650", "")))
	got := h.awaitTargets(t, 1)
	assert.Equal(t, uint32(2), got.parallelism)
	require.Len(t, got.leaders, 2)
	assert.Equal(t, "pulsar://a:6650", got.leaders[0].PhysicalAddr.String())
	assert.Equal(t, "pulsar://b:6650", got.leaders[1].PhysicalAddr.String())
	for _, call := range h.lookup.brokerAddrCalls() {
		assert.False(t, call.proxy)
	}
}

func TestTCWatchUsesServiceURLWhenProxiedOrListener(t *testing.T) {
	for name, tc := range map[string]struct {
		proxied  bool
		listener string
	}{"proxied": {proxied: true}, "listener": {listener: "internal"}} {
		t.Run(name, func(t *testing.T) {
			h := newTCWatchHarness(t, false, tc.listener, tcCapable, tc.proxied)
			c, id := h.awaitWatch(t, 0)
			tcDeliver(c, id, tcSnapshotUpdate(id, 2,
				tcAssignment(0, "pulsar://a:6650", ""), tcAssignment(1, "pulsar://b:6650", "")))
			got := h.awaitTargets(t, 1)
			require.Len(t, got.leaders, 2)
			for _, r := range got.leaders {
				assert.Equal(t, "service:6650", r.PhysicalAddr.Host)
			}
			for _, call := range h.lookup.brokerAddrCalls() {
				assert.True(t, call.proxy)
			}
		})
	}
}

func TestTCWatchPicksTLSURL(t *testing.T) {
	as := []*pb.TcAssignment{
		tcAssignment(0, "pulsar://a:6650", "pulsar+ssl://a:6651"),
		tcAssignment(1, "pulsar://b:6650", ""),
		tcAssignment(2, "", "pulsar+ssl://c:6651"),
	}
	t.Run("tls", func(t *testing.T) {
		h := newTCWatchHarness(t, true, "", tcCapable, false)
		c, id := h.awaitWatch(t, 0)
		tcDeliver(c, id, tcSnapshotUpdate(id, 3, as...))
		got := h.awaitTargets(t, 1)
		require.Len(t, got.leaders, 3)
		assert.Equal(t, "pulsar+ssl://a:6651", got.leaders[0].LogicalAddr.String())
		assert.Equal(t, "pulsar://b:6650", got.leaders[1].LogicalAddr.String())
		assert.Equal(t, "pulsar+ssl://c:6651", got.leaders[2].LogicalAddr.String())
	})
	t.Run("plain", func(t *testing.T) {
		h := newTCWatchHarness(t, false, "", tcCapable, false)
		c, id := h.awaitWatch(t, 0)
		tcDeliver(c, id, tcSnapshotUpdate(id, 3, as...))
		got := h.awaitTargets(t, 1)
		require.Len(t, got.leaders, 2)
		assert.Equal(t, "pulsar://a:6650", got.leaders[0].LogicalAddr.String())
		assert.Equal(t, "pulsar://b:6650", got.leaders[1].LogicalAddr.String())
		assert.NotContains(t, got.leaders, uint64(2))
	})
}

func TestTCWatchNotSupported(t *testing.T) {
	h := newTCWatchHarness(t, false, "", func(_, _ *url.URL) (bool, bool) { return true, false }, false)
	err := h.awaitFailure(t)
	assert.ErrorIs(t, err, ErrNotSupported)
	assert.Equal(t, 1, h.pool.getConnectionCalls())
	assert.Empty(t, tcCommands(h.pool.connAt(0), pb.BaseCommand_WATCH_TC_ASSIGNMENTS))
}

func TestTCWatchPairsThroughProxy(t *testing.T) {
	feature := func(paired bool) func(l, _ *url.URL) (bool, bool) {
		return func(logical, _ *url.URL) (bool, bool) {
			if logical.Host == internal.ProxyToAnyBrokerURL.Host {
				return paired, paired
			}
			return false, false
		}
	}
	t.Run("supported", func(t *testing.T) {
		h := newTCWatchHarness(t, false, "", feature(true), true)
		c, id := h.awaitWatch(t, 1)
		addrs := h.pool.getConnectionAddrs()
		require.Len(t, addrs, 2)
		assert.Equal(t, [2]string{internal.ProxyToAnyBrokerURL.String(), tcServiceURL.String()}, addrs[1])
		tcDeliver(c, id, tcSnapshotUpdate(id, 1, tcAssignment(0, "pulsar://a:6650", "")))
		got := h.awaitTargets(t, 1)
		assert.Equal(t, "service:6650", got.leaders[0].PhysicalAddr.Host)
	})
	t.Run("unsupported", func(t *testing.T) {
		h := newTCWatchHarness(t, false, "", feature(false), true)
		assert.ErrorIs(t, h.awaitFailure(t), ErrNotSupported)
		assert.Equal(t, 2, h.pool.getConnectionCalls())
	})
	t.Run("broker with topic watchers", func(t *testing.T) {
		// A broker without TC discovery, as behind a load balancer during a rolling upgrade, is
		// not taken for a proxy, though the pairing dial could reach a broker that supports it.
		h := newTCWatchHarnessOn(t, &fakePool{features: feature(true), proxied: true,
			topicWatchers: func(logical, _ *url.URL) bool { return logical.Host != internal.ProxyToAnyBrokerURL.Host },
		}, false, "")
		assert.ErrorIs(t, h.awaitFailure(t), ErrNotSupported)
		assert.Equal(t, 1, h.pool.getConnectionCalls(), "the watch does not pair")
		assert.Empty(t, tcCommands(h.pool.connAt(0), pb.BaseCommand_WATCH_TC_ASSIGNMENTS))
	})
}

func TestTCWatchRedialsAfterClose(t *testing.T) {
	h := newTCWatchHarness(t, false, "", tcCapable, false)
	c, id := h.awaitWatch(t, 0)
	tcDeliver(c, id, tcSnapshotUpdate(id, 1, tcAssignment(0, "pulsar://a:6650", "")))
	h.awaitTargets(t, 1)

	c.Close() // notifies ScalableSessionClosed
	c2, id2 := h.awaitWatch(t, 1)
	assert.Equal(t, id, id2)
	assert.NotSame(t, c, c2)
	tcDeliver(c2, id2, tcSnapshotUpdate(id2, 1, tcAssignment(0, "pulsar://b:6650", "")))
	got := h.awaitTargets(t, 2)
	assert.Equal(t, "pulsar://b:6650", got.leaders[0].PhysicalAddr.String())
	assert.Empty(t, h.failureList())
}

func TestTCWatchErrorBeforeFirstSnapshot(t *testing.T) {
	t.Run("retried", func(t *testing.T) {
		h := newTCWatchHarness(t, false, "", tcCapable, false)
		c, id := h.awaitWatch(t, 0)
		tcDeliver(c, id, tcErrorUpdate(id, pb.ServerError_ServiceNotReady))
		c2, id2 := h.awaitWatch(t, 1)
		assert.Contains(t, c.unregisteredIDs(), id)
		tcDeliver(c2, id2, tcSnapshotUpdate(id2, 1, tcAssignment(0, "pulsar://a:6650", "")))
		h.awaitTargets(t, 1)
		assert.Empty(t, h.failureList())
	})
	t.Run("terminal", func(t *testing.T) {
		h := newTCWatchHarness(t, false, "", tcCapable, false)
		c, id := h.awaitWatch(t, 0)
		tcDeliver(c, id, tcErrorUpdate(id, pb.ServerError_AuthorizationError))
		err := h.awaitFailure(t)
		assert.ErrorIs(t, err, ErrAuthorization)
		<-h.w.done
		assert.Len(t, h.failureList(), 1)
		assert.Equal(t, 1, h.pool.getConnectionCalls())
	})
}

func TestTCWatchCloseSendsClose(t *testing.T) {
	h := newTCWatchHarness(t, false, "", tcCapable, false)
	c, id := h.awaitWatch(t, 0)
	h.w.close()
	h.w.close()
	assert.False(t, c.registered(id))
	closes := tcCommands(c, pb.BaseCommand_WATCH_TC_ASSIGNMENTS_CLOSE)
	require.Len(t, closes, 1)
	assert.Equal(t, id, closes[0].(*pb.CommandWatchTcAssignmentsClose).GetWatchId())
	select {
	case <-h.w.done:
	default:
		t.Fatal("done not closed after close returned")
	}
}

// holdPool is a fakePool whose GetConnection waits until it is released. It closes held when
// the first call waits and took when a call has taken its connection, and counts in late the
// calls that take one after closed was set.
type holdPool struct {
	*fakePool
	held, release, took             chan struct{}
	heldOnce, releaseOnce, tookOnce sync.Once
	closed                          atomic.Bool
	late                            atomic.Int32
}

func newHoldPool(p *fakePool) *holdPool {
	return &holdPool{fakePool: p, held: make(chan struct{}), release: make(chan struct{}), took: make(chan struct{})}
}

func (p *holdPool) GetConnection(logical, physical *url.URL, n int32) (internal.Connection, error) {
	p.heldOnce.Do(func() { close(p.held) })
	<-p.release
	if p.closed.Load() {
		p.late.Add(1)
	}
	defer p.tookOnce.Do(func() { close(p.took) })
	return p.fakePool.GetConnection(logical, physical, n)
}

func (p *holdPool) unblock() { p.releaseOnce.Do(func() { close(p.release) }) }

// assertNoConnectionAfterClose waits until a dial is held in pool, runs closeFn while it is held,
// then releases it and checks that the dial did not take its connection after closeFn returned.
func assertNoConnectionAfterClose(t *testing.T, pool *holdPool, closeFn func()) {
	t.Helper()
	defer pool.unblock()
	select {
	case <-pool.held:
	case <-time.After(dagWatchWait):
		require.FailNow(t, "the dial did not reach the pool")
	}
	closed := make(chan struct{})
	go func() {
		closeFn()
		close(closed)
	}()
	select {
	case <-closed:
		// close returned while the dial is held: the dial takes its connection after close.
		pool.closed.Store(true)
	case <-time.After(100 * time.Millisecond):
		// close waits for the held dial.
	}
	pool.unblock()
	select {
	case <-pool.took:
	case <-time.After(dagWatchWait):
		require.FailNow(t, "the released dial did not take a connection")
	}
	select {
	case <-closed:
	case <-time.After(dagWatchWait):
		require.FailNow(t, "close did not return")
	}
	assert.Zero(t, pool.late.Load(), "a connection was taken after close returned")
}

func TestTCWatchCloseWaitsForDial(t *testing.T) {
	pool := newHoldPool(&fakePool{features: tcCapable})
	w := newTCWatch(txnDeps{
		pool:        pool,
		rpc:         &fakeRPC{},
		lookup:      &fakeLookup{},
		serviceHost: func() (*url.URL, error) { return tcServiceURL, nil },
		logger:      log.DefaultNopLogger(),
	}, func(tcTargets) {}, func(error) {})
	assertNoConnectionAfterClose(t, pool, w.close)
}

func TestTCWatchRejectsHTTPServiceURL(t *testing.T) {
	h := &tcWatchHarness{lookup: &fakeLookup{}, pool: &fakePool{features: tcCapable}}
	h.w = newTCWatch(txnDeps{
		pool:        h.pool,
		rpc:         &fakeRPC{},
		lookup:      h.lookup,
		serviceHost: func() (*url.URL, error) { return &url.URL{Scheme: "http", Host: "service:8080"}, nil },
		logger:      log.DefaultNopLogger(),
	}, h.onTargets, h.onFailure)
	t.Cleanup(h.w.close)
	err := h.awaitFailure(t)
	assert.ErrorIs(t, err, ErrInvalidConfiguration)
	assert.Contains(t, err.Error(), "TC assignment watches require a pulsar:// service URL")
	<-h.w.done
	assert.Equal(t, 0, h.pool.getConnectionCalls())
}

func TestTxnDepsFrom(t *testing.T) {
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650", ListenerName: "internal"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	d := txnDepsFrom(c)
	assert.Equal(t, "internal", d.listenerName)
	assert.False(t, d.tls)
	host, err := d.serviceHost()
	require.NoError(t, err)
	assert.Equal(t, "localhost:6650", host.Host)
}
