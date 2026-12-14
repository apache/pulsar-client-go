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
	"net/url"
	"slices"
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

const (
	dagWatchTestTopic = "topic://public/default/orders"
	dagWatchWait      = 5 * time.Second
)

// fakeLookup resolves every topic to the same broker.
type fakeLookup struct {
	internal.LookupService // only Lookup is implemented

	mu        sync.Mutex
	topics    []string
	addrCalls []brokerAddrCall
}

func (f *fakeLookup) Lookup(topic string) (*internal.LookupResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.topics = append(f.topics, topic)
	addr := &url.URL{Scheme: "pulsar", Host: "broker:6650"}
	return &internal.LookupResult{LogicalAddr: addr, PhysicalAddr: addr}, nil
}

// GetBrokerAddress records the call and, as a proxied lookup does, maps to the service host.
func (f *fakeLookup) GetBrokerAddress(brokerServiceURL string, proxy bool) (*internal.LookupResult, error) {
	f.mu.Lock()
	f.addrCalls = append(f.addrCalls, brokerAddrCall{url: brokerServiceURL, proxy: proxy})
	f.mu.Unlock()
	logical, err := url.Parse(brokerServiceURL)
	if err != nil {
		return nil, err
	}
	physical := logical
	if proxy {
		physical = &url.URL{Scheme: "pulsar", Host: "service:6650"}
	}
	return &internal.LookupResult{LogicalAddr: logical, PhysicalAddr: physical}, nil
}

type brokerAddrCall struct {
	url   string
	proxy bool
}

func (f *fakeLookup) brokerAddrCalls() []brokerAddrCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.addrCalls)
}

func (f *fakeLookup) lookedUp() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.topics)
}

// fakePool hands out a new fakeConn on every GetConnection call, unless reuse is set.
type fakePool struct {
	internal.ConnectionPool // only GetConnection and GenerateRoundRobinIndex are implemented

	scalable bool // whether new connections support scalable topics
	proxied  bool // whether new connections run through a proxy
	// features, when set, overrides scalable for each GetConnection call, and says whether the
	// new connection supports TC metadata discovery.
	features func(logical, physical *url.URL) (scalable, tcDiscovery bool)
	// topicWatchers, when set, says whether the new connection of each GetConnection call
	// supports topic-list watchers.
	topicWatchers func(logical, physical *url.URL) bool
	// dialErr, when set, fails every GetConnection call.
	dialErr error
	// reuse makes GetConnection hand out the open connection of an earlier call for the same
	// addresses, as the v4 pool does, instead of a new one.
	reuse bool

	mu    sync.Mutex
	conns []*fakeConn
	addrs [][2]string // the (logical, physical) URLs of each GetConnection call
}

func (p *fakePool) GetConnection(logical, physical *url.URL, _ int32) (internal.Connection, error) {
	if p.dialErr != nil {
		return nil, p.dialErr
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	addrs := [2]string{logical.String(), physical.String()}
	if p.reuse {
		for i, c := range p.conns {
			if p.addrs[i] == addrs && !c.isClosed() {
				p.conns = append(p.conns, c)
				p.addrs = append(p.addrs, addrs)
				return c, nil
			}
		}
	}
	c := &fakeConn{
		scalable: p.scalable,
		proxied:  p.proxied,
		sessions: make(map[uint64]internal.ScalableSessionHandler),
		handlers: make(map[uint64]internal.ScalableSessionHandler),
	}
	if p.features != nil {
		c.scalable, c.tcDiscovery = p.features(logical, physical)
	}
	if p.topicWatchers != nil {
		c.topicWatchers = p.topicWatchers(logical, physical)
	}
	p.conns = append(p.conns, c)
	p.addrs = append(p.addrs, addrs)
	return c, nil
}

// getConnectionAddrs returns the (logical, physical) URLs of each GetConnection call.
func (p *fakePool) getConnectionAddrs() [][2]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.addrs)
}

func (p *fakePool) GenerateRoundRobinIndex() int32 { return 0 }

func (p *fakePool) getConnectionCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

// connAt returns the connection the i-th GetConnection call handed out, or nil.
func (p *fakePool) connAt(i int) *fakeConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	if i < len(p.conns) {
		return p.conns[i]
	}
	return nil
}

type sentCommand struct {
	cmdType pb.BaseCommand_Type
	msg     proto.Message
}

// fakeConn is an internal.Connection that records its scalable-session registrations and the
// commands fakeRPC sends on it.
type fakeConn struct {
	scalable      bool
	tcDiscovery   bool
	topicWatchers bool
	proxied       bool

	mu           sync.Mutex
	closed       bool
	closeCh      chan struct{}                              // closed by Close, made by WaitForClose
	sessions     map[uint64]internal.ScalableSessionHandler // registered now
	handlers     map[uint64]internal.ScalableSessionHandler // ever registered
	kinds        map[uint64]internal.ScalableSessionKind    // the kind of each id ever registered
	unregistered []uint64
	sent         []sentCommand
}

var _ internal.Connection = (*fakeConn)(nil)

func (c *fakeConn) SupportsScalableTopics() bool { return c.scalable }

func (c *fakeConn) RegisterScalableSession(kind internal.ScalableSessionKind, id uint64,
	h internal.ScalableSessionHandler) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case kind != internal.ScalableSessionDagWatch && kind != internal.ScalableSessionTcWatch &&
		kind != internal.ScalableSessionTopicsWatch:
		return errors.New("unexpected session kind")
	case c.closed:
		return errors.New("connection closed")
	case c.sessions[id] != nil:
		return errors.New("session already registered")
	}
	c.sessions[id] = h
	c.handlers[id] = h
	if c.kinds == nil {
		c.kinds = make(map[uint64]internal.ScalableSessionKind)
	}
	c.kinds[id] = kind
	return nil
}

// kind returns the kind the session id was registered with, even if it was unregistered since.
func (c *fakeConn) kind(id uint64) internal.ScalableSessionKind {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.kinds[id]
}

func (c *fakeConn) UnregisterScalableSession(_ internal.ScalableSessionKind, id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.sessions, id)
	c.unregistered = append(c.unregistered, id)
}

// Close drops the registered sessions and notifies them, and ends WaitForClose, as
// internal.connection does.
func (c *fakeConn) Close() {
	c.mu.Lock()
	if !c.closed && c.closeCh != nil {
		close(c.closeCh)
	}
	c.closed = true
	sessions := c.sessions
	c.sessions = make(map[uint64]internal.ScalableSessionHandler)
	c.mu.Unlock()
	for _, h := range sessions {
		h.ScalableSessionClosed()
	}
}

func (c *fakeConn) record(cmdType pb.BaseCommand_Type, msg proto.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("connection closed")
	}
	c.sent = append(c.sent, sentCommand{cmdType: cmdType, msg: msg})
	return nil
}

func (c *fakeConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakeConn) commandCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.sent)
}

func (c *fakeConn) registrationCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.handlers)
}

// handler returns the handler registered under id, even if it was unregistered since.
func (c *fakeConn) handler(id uint64) internal.ScalableSessionHandler {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.handlers[id]
}

func (c *fakeConn) registered(id uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessions[id] != nil
}

func (c *fakeConn) unregisteredIDs() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.unregistered)
}

func (c *fakeConn) lookups() []*pb.CommandScalableTopicLookup {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*pb.CommandScalableTopicLookup
	for _, s := range c.sent {
		if s.cmdType == pb.BaseCommand_SCALABLE_TOPIC_LOOKUP {
			out = append(out, s.msg.(*pb.CommandScalableTopicLookup))
		}
	}
	return out
}

func (c *fakeConn) closes() []*pb.CommandScalableTopicClose {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*pb.CommandScalableTopicClose
	for _, s := range c.sent {
		if s.cmdType == pb.BaseCommand_SCALABLE_TOPIC_CLOSE {
			out = append(out, s.msg.(*pb.CommandScalableTopicClose))
		}
	}
	return out
}

// The rest of internal.Connection is not used by the DAG watch.
func (c *fakeConn) SendRequest(context.Context, uint64, *pb.BaseCommand, func(*pb.BaseCommand, error)) {
}
func (c *fakeConn) SendRequestNoWait(context.Context, *pb.BaseCommand) error   { return nil }
func (c *fakeConn) CloseRequest(uint64, error)                                 {}
func (c *fakeConn) WriteData(context.Context, internal.Buffer)                 {}
func (c *fakeConn) RegisterListener(uint64, internal.ConnectionListener) error { return nil }
func (c *fakeConn) UnregisterListener(uint64)                                  {}
func (c *fakeConn) AddConsumeHandler(uint64, internal.ConsumerHandler) error   { return nil }
func (c *fakeConn) DeleteConsumeHandler(uint64)                                {}
func (c *fakeConn) ID() string                                                 { return "fake" }
func (c *fakeConn) GetMaxMessageSize() int32                                   { return 0 }
func (c *fakeConn) IsProxied() bool                                            { return c.proxied }
func (c *fakeConn) SupportsTCMetadataDiscovery() bool                          { return c.tcDiscovery }
func (c *fakeConn) SupportsTopicWatchers() bool                                { return c.topicWatchers }

// WaitForClose returns a channel that Close closes.
func (c *fakeConn) WaitForClose() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closeCh == nil {
		c.closeCh = make(chan struct{})
		if c.closed {
			close(c.closeCh)
		}
	}
	return c.closeCh
}

// fakeRPC records the commands sent with RequestOnCnxNoWait on the fakeConn they target, and
// hands out consumer and request ids from counters, starting at 1.
type fakeRPC struct {
	internal.RPCClient // only RequestOnCnxNoWait, NewConsumerID and NewRequestID are implemented

	consumerIDs, requestIDs atomic.Uint64
}

func (*fakeRPC) RequestOnCnxNoWait(_ context.Context, cnx internal.Connection, cmdType pb.BaseCommand_Type,
	msg proto.Message) error {
	return cnx.(*fakeConn).record(cmdType, msg)
}

func (r *fakeRPC) NewConsumerID() uint64 { return r.consumerIDs.Add(1) }

func (r *fakeRPC) NewRequestID() uint64 { return r.requestIDs.Add(1) }

type dagWatchFakes struct {
	lookup *fakeLookup
	pool   *fakePool
}

func newDagWatchFakes(scalable bool) *dagWatchFakes {
	return &dagWatchFakes{lookup: &fakeLookup{}, pool: &fakePool{scalable: scalable}}
}

func (f *dagWatchFakes) deps() dagWatchDeps {
	return dagWatchDeps{lookup: f.lookup, pool: f.pool, rpc: &fakeRPC{}, logger: log.DefaultNopLogger()}
}

// awaitLookup waits for the lookup sent on the connection of the i-th GetConnection call.
func (f *dagWatchFakes) awaitLookup(t *testing.T, i int) (*fakeConn, *pb.CommandScalableTopicLookup) {
	t.Helper()
	require.Eventually(t, func() bool {
		c := f.pool.connAt(i)
		return c != nil && len(c.lookups()) > 0
	}, dagWatchWait, time.Millisecond)
	c := f.pool.connAt(i)
	return c, c.lookups()[0]
}

// startedWatch returns a watch whose initial layout, at epoch 5, arrived on the first
// connection, with that connection and the session id.
func (f *dagWatchFakes) startedWatch(t *testing.T, onLayout func(*segmentLayout)) (*dagWatch, *fakeConn, uint64) {
	t.Helper()
	w := newDagWatch(f.deps(), dagWatchTestTopic, true, onLayout)
	t.Cleanup(w.close)
	res := startAsync(w)
	c, lookup := f.awaitLookup(t, 0)
	id := lookup.GetSessionId()
	c.handler(id).HandleScalableCommand(layoutUpdate(id, 5))
	require.NoError(t, awaitStart(t, res).err)
	return w, c, id
}

type startResult struct {
	layout *segmentLayout
	err    error
}

// startAsync calls w.start on another goroutine, since start blocks until the first update.
func startAsync(w *dagWatch) <-chan startResult {
	ch := make(chan startResult, 1)
	go func() {
		l, err := w.start(context.Background())
		ch <- startResult{layout: l, err: err}
	}()
	return ch
}

func awaitStart(t *testing.T, ch <-chan startResult) startResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(dagWatchWait):
		require.FailNow(t, "start did not return")
		return startResult{}
	}
}

func layoutUpdate(sessionID, epoch uint64) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_SCALABLE_TOPIC_UPDATE.Enum(),
		ScalableTopicUpdate: &pb.CommandScalableTopicUpdate{
			SessionId:         proto.Uint64(sessionID),
			ResolvedTopicName: proto.String(dagWatchTestTopic),
			Dag: &pb.ScalableTopicDAG{
				Epoch:    proto.Uint64(epoch),
				Segments: []*pb.SegmentInfoProto{seg(0, 0x0000, 0xffff, pb.SegmentState_ACTIVE)},
			},
		},
	}
}

func errorUpdate(sessionID uint64, se pb.ServerError, msg string) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_SCALABLE_TOPIC_UPDATE.Enum(),
		ScalableTopicUpdate: &pb.CommandScalableTopicUpdate{
			SessionId: proto.Uint64(sessionID),
			Error:     se.Enum(),
			Message:   proto.String(msg),
		},
	}
}

// layoutRecorder records the epochs of the layouts passed to onLayout.
type layoutRecorder struct {
	mu     sync.Mutex
	epochs []uint64
}

func (r *layoutRecorder) onLayout(l *segmentLayout) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.epochs = append(r.epochs, l.epoch)
}

func (r *layoutRecorder) get() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.epochs)
}

// await waits until onLayout has received the layout at epoch.
func (r *layoutRecorder) await(t *testing.T, epoch uint64) {
	t.Helper()
	require.Eventually(t, func() bool { return slices.Contains(r.get(), epoch) }, dagWatchWait, time.Millisecond)
}

func TestDagWatchInitialLayout(t *testing.T) {
	f := newDagWatchFakes(true)
	w := newDagWatch(f.deps(), "orders", true, nil)
	defer w.close()
	res := startAsync(w)

	c, lookup := f.awaitLookup(t, 0)
	id := lookup.GetSessionId()
	assert.True(t, c.registered(id), "the lookup carries the registered session id")
	assert.Equal(t, 1, c.registrationCount())
	assert.Equal(t, "orders", lookup.GetTopic())
	assert.True(t, lookup.GetCreateIfMissing())
	assert.Equal(t, []string{"orders"}, f.lookup.lookedUp())
	assert.Equal(t, "orders", w.resolvedTopic(), "the topic as given until the broker resolves it")

	c.handler(id).HandleScalableCommand(layoutUpdate(id, 3))
	r := awaitStart(t, res)
	require.NoError(t, r.err)
	assert.Equal(t, uint64(3), r.layout.epoch)
	assert.Equal(t, dagWatchTestTopic, r.layout.topic)
	require.Len(t, r.layout.active, 1)
	assert.Equal(t, "segment://public/default/orders/0000-ffff-0", r.layout.active[0].attachTopic)
	assert.Equal(t, dagWatchTestTopic, w.resolvedTopic())
	assert.Same(t, r.layout, w.current())
}

func TestDagWatchInitialNotFound(t *testing.T) {
	f := newDagWatchFakes(true)
	w := newDagWatch(f.deps(), dagWatchTestTopic, false, nil)
	defer w.close()
	res := startAsync(w)

	c, lookup := f.awaitLookup(t, 0)
	assert.False(t, lookup.GetCreateIfMissing())
	id := lookup.GetSessionId()
	c.handler(id).HandleScalableCommand(errorUpdate(id, pb.ServerError_TopicNotFound, "topic not found"))

	r := awaitStart(t, res)
	assert.True(t, errors.Is(r.err, ErrNotFound), "got %v", r.err)
	assert.Nil(t, r.layout)
	assert.Nil(t, w.current())
	assert.False(t, c.registered(id), "a failed start leaves no session registered")
}

func TestDagWatchBrokerWithoutScalableSupport(t *testing.T) {
	f := newDagWatchFakes(false)
	w := newDagWatch(f.deps(), dagWatchTestTopic, true, nil)
	defer w.close()
	ctx, cancel := context.WithTimeout(context.Background(), dagWatchWait)
	defer cancel()

	_, err := w.start(ctx)
	assert.True(t, errors.Is(err, ErrNotSupported), "got %v", err)
	c := f.pool.connAt(0)
	require.NotNil(t, c)
	assert.Equal(t, 0, c.commandCount())
	assert.Equal(t, 0, c.registrationCount())
}

func TestDagWatchIgnoresStaleEpoch(t *testing.T) {
	f := newDagWatchFakes(true)
	rec := &layoutRecorder{}
	w, c, id := f.startedWatch(t, rec.onLayout)

	h := c.handler(id)
	h.HandleScalableCommand(layoutUpdate(id, 4))
	h.HandleScalableCommand(layoutUpdate(id, 5))
	h.HandleScalableCommand(layoutUpdate(id, 6))
	rec.await(t, 6)
	// Updates are handled in arrival order, so epochs 4 and 5 were dropped before 6 arrived.
	assert.Equal(t, []uint64{6}, rec.get())
	assert.Equal(t, uint64(6), w.current().epoch)
}

func TestDagWatchReconnectsOnConnectionClose(t *testing.T) {
	f := newDagWatchFakes(true)
	rec := &layoutRecorder{}
	w, c1, _ := f.startedWatch(t, rec.onLayout)

	c1.Close()
	c2, lookup := f.awaitLookup(t, 1)
	assert.Equal(t, 2, f.pool.getConnectionCalls())
	assert.Equal(t, []string{dagWatchTestTopic, dagWatchTestTopic}, f.lookup.lookedUp())
	assert.Equal(t, uint64(5), w.current().epoch, "the cached layout stays usable while reconnecting")

	id2 := lookup.GetSessionId()
	c2.handler(id2).HandleScalableCommand(layoutUpdate(id2, 7))
	rec.await(t, 7)
	assert.Equal(t, []uint64{7}, rec.get())
	assert.Equal(t, uint64(7), w.current().epoch)
}

func TestDagWatchReconnectsAfterErrorUpdate(t *testing.T) {
	f := newDagWatchFakes(true)
	w, c1, id1 := f.startedWatch(t, nil)

	c1.handler(id1).HandleScalableCommand(errorUpdate(id1, pb.ServerError_ServiceNotReady, "metadata unavailable"))
	_, lookup := f.awaitLookup(t, 1)
	assert.Equal(t, dagWatchTestTopic, lookup.GetTopic())
	assert.Len(t, f.lookup.lookedUp(), 2)
	assert.False(t, c1.registered(id1), "the failed session is unregistered")
	assert.Equal(t, uint64(5), w.current().epoch)
}

func TestDagWatchIgnoresSupersededSession(t *testing.T) {
	f := newDagWatchFakes(true)
	rec := &layoutRecorder{}
	_, c1, id1 := f.startedWatch(t, rec.onLayout)
	old := c1.handler(id1)

	c1.Close()
	c2, lookup := f.awaitLookup(t, 1)
	id2 := lookup.GetSessionId()
	assert.NotEqual(t, id1, id2)

	// A connection can still deliver to a session it no longer holds; those events are dropped.
	old.HandleScalableCommand(layoutUpdate(id1, 9))
	old.ScalableSessionClosed()
	c2.handler(id2).HandleScalableCommand(layoutUpdate(id2, 7))
	rec.await(t, 7)
	assert.Equal(t, []uint64{7}, rec.get())
	assert.True(t, c2.registered(id2), "the current session is kept")
	assert.Equal(t, 2, f.pool.getConnectionCalls())
}

func TestDagWatchConnectionClosedBeforeInitialLayout(t *testing.T) {
	f := newDagWatchFakes(true)
	w := newDagWatch(f.deps(), dagWatchTestTopic, true, nil)
	defer w.close()
	res := startAsync(w)

	c, _ := f.awaitLookup(t, 0)
	c.Close()
	r := awaitStart(t, res)
	assert.True(t, errors.Is(r.err, ErrNotConnected), "got %v", r.err)
	assert.Nil(t, w.current())
}

func TestDagWatchStartHonorsContext(t *testing.T) {
	f := newDagWatchFakes(true)
	w := newDagWatch(f.deps(), dagWatchTestTopic, true, nil)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := w.start(ctx)
		errCh <- err
	}()

	c, lookup := f.awaitLookup(t, 0)
	cancel()
	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(dagWatchWait):
		require.FailNow(t, "start did not return")
	}
	id := lookup.GetSessionId()
	assert.False(t, c.registered(id), "start closed the watch")
	require.Len(t, c.closes(), 1)
	assert.Equal(t, id, c.closes()[0].GetSessionId())
}

func TestDagWatchCloseSendsClose(t *testing.T) {
	f := newDagWatchFakes(true)
	w, c, id := f.startedWatch(t, nil)

	w.close()
	closes := c.closes()
	require.Len(t, closes, 1)
	assert.Equal(t, id, closes[0].GetSessionId())
	assert.False(t, c.registered(id))
	assert.Equal(t, []uint64{id}, c.unregisteredIDs())

	w.close()
	assert.Len(t, c.closes(), 1, "close is idempotent")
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

func TestDagWatchCloseWaitsForDial(t *testing.T) {
	f := newDagWatchFakes(true)
	pool := newHoldPool(f.pool)
	w := newDagWatch(dagWatchDeps{
		lookup: f.lookup,
		pool:   pool,
		rpc:    &fakeRPC{},
		logger: log.DefaultNopLogger(),
	}, dagWatchTestTopic, true, nil)
	t.Cleanup(w.close)
	res := startAsync(w)

	assertNoConnectionAfterClose(t, pool, w.close)

	// The watch is closed once close has returned: start reports the closed watch.
	r := awaitStart(t, res)
	assert.ErrorIs(t, r.err, ErrAlreadyClosed, "got %v", r.err)
}
