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
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

var (
	tcLeaderA = &url.URL{Scheme: "pulsar", Host: "a:6650"}
	tcLeaderB = &url.URL{Scheme: "pulsar", Host: "b:6650"}
	tcLeaderC = &url.URL{Scheme: "pulsar", Host: "c:6650"}
)

func tcTarget(u *url.URL) *internal.LookupResult {
	return &internal.LookupResult{LogicalAddr: u, PhysicalAddr: u}
}

// errPendingConnectionClosed is how v4 fails the requests pending on a connection that closes:
// an unexported error with the text of internal.ErrConnectionClosed.
var errPendingConnectionClosed = errors.New("connection closed")

// tcCall is one RequestOnCnx call of tcRPC.
type tcCall struct {
	cnx  *fakeConn
	addr string // the physical URL the connection was taken for
	typ  pb.BaseCommand_Type
	msg  proto.Message
	n    int // the number of earlier calls of typ to addr
}

// tcReply scripts the answer to a call. The zero value answers with success.
type tcReply struct {
	serverErr *pb.ServerError // the coordinator's error, carried in its response
	closeCnx  bool            // close the connection instead of answering
	// wait, when set, delays the answer until it is closed; the end of ctx or the close of the
	// connection ends the wait first.
	wait <-chan struct{}
}

// tcRPC is a scripted RPC client: RequestOnCnx records each command on its fakeConn and answers
// by command type, as script says.
type tcRPC struct {
	fakeRPC
	pool   *fakePool
	script func(tcCall) tcReply // nil answers every call with success

	mu    sync.Mutex
	calls []tcCall
}

func (r *tcRPC) RequestOnCnx(ctx context.Context, cnx internal.Connection, requestID uint64,
	typ pb.BaseCommand_Type, msg proto.Message) (*internal.RPCResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c := cnx.(*fakeConn)
	if err := c.record(typ, msg); err != nil {
		return nil, internal.ErrConnectionClosed
	}
	call := tcCall{cnx: c, addr: r.pool.addrOf(c), typ: typ, msg: msg}
	r.mu.Lock()
	for _, prev := range r.calls {
		if prev.typ == typ && prev.addr == call.addr {
			call.n++
		}
	}
	r.calls = append(r.calls, call)
	r.mu.Unlock()

	var reply tcReply
	if r.script != nil {
		reply = r.script(call)
	}
	if reply.wait != nil {
		select {
		case <-reply.wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.WaitForClose():
			return nil, errPendingConnectionClosed
		}
	}
	if reply.closeCnx {
		c.Close()
		return nil, errPendingConnectionClosed
	}
	return &internal.RPCResult{Cnx: cnx, Response: tcResponse(typ, requestID, msg, reply.serverErr)}, nil
}

// sent returns the commands of type typ sent to the broker at addr, oldest first.
func (r *tcRPC) sent(addr *url.URL, typ pb.BaseCommand_Type) []proto.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []proto.Message
	for _, c := range r.calls {
		if c.typ == typ && (addr == nil || c.addr == addr.String()) {
			out = append(out, c.msg)
		}
	}
	return out
}

// sentAt returns the broker address of each command of type typ, oldest first.
func (r *tcRPC) sentAt(typ pb.BaseCommand_Type) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, c := range r.calls {
		if c.typ == typ {
			out = append(out, c.addr)
		}
	}
	return out
}

// labels names each call, oldest first: "connect" for a TC_CLIENT_CONNECT_REQUEST and "end <least
// bits>" for an END_TXN.
func (r *tcRPC) labels() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, c := range r.calls {
		switch c.typ {
		case pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST:
			out = append(out, "connect")
		case pb.BaseCommand_END_TXN:
			out = append(out, fmt.Sprintf("end %d", c.msg.(*pb.CommandEndTxn).GetTxnidLeastBits()))
		default:
			out = append(out, c.typ.String())
		}
	}
	return out
}

func (r *tcRPC) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

// tcResponse is the coordinator's answer to a command of type typ, with se as its error.
func tcResponse(typ pb.BaseCommand_Type, requestID uint64, msg proto.Message, se *pb.ServerError) *pb.BaseCommand {
	id := proto.Uint64(requestID)
	var text *string
	if se != nil {
		text = proto.String("scripted " + se.String())
	}
	switch typ {
	case pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST:
		return &pb.BaseCommand{Type: pb.BaseCommand_TC_CLIENT_CONNECT_RESPONSE.Enum(),
			TcClientConnectResponse: &pb.CommandTcClientConnectResponse{RequestId: id, Error: se, Message: text}}
	case pb.BaseCommand_NEW_TXN:
		return &pb.BaseCommand{Type: pb.BaseCommand_NEW_TXN_RESPONSE.Enum(),
			NewTxnResponse: &pb.CommandNewTxnResponse{RequestId: id, Error: se, Message: text,
				TxnidMostBits: proto.Uint64(msg.(*pb.CommandNewTxn).GetTcId()), TxnidLeastBits: id}}
	case pb.BaseCommand_ADD_PARTITION_TO_TXN:
		return &pb.BaseCommand{Type: pb.BaseCommand_ADD_PARTITION_TO_TXN_RESPONSE.Enum(),
			AddPartitionToTxnResponse: &pb.CommandAddPartitionToTxnResponse{RequestId: id, Error: se, Message: text}}
	case pb.BaseCommand_ADD_SUBSCRIPTION_TO_TXN:
		return &pb.BaseCommand{Type: pb.BaseCommand_ADD_SUBSCRIPTION_TO_TXN_RESPONSE.Enum(),
			AddSubscriptionToTxnResponse: &pb.CommandAddSubscriptionToTxnResponse{
				RequestId: id, Error: se, Message: text}}
	case pb.BaseCommand_END_TXN:
		return &pb.BaseCommand{Type: pb.BaseCommand_END_TXN_RESPONSE.Enum(),
			EndTxnResponse: &pb.CommandEndTxnResponse{RequestId: id, Error: se, Message: text}}
	}
	panic("unexpected command " + typ.String())
}

// addrOf returns the physical URL that c was taken for.
func (p *fakePool) addrOf(c *fakeConn) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, pc := range p.conns {
		if pc == c {
			return p.addrs[i][1]
		}
	}
	return ""
}

// tcFakes are the v4 internals of a handler or coordinator under test.
type tcFakes struct {
	pool             *fakePool
	rpc              *tcRPC
	lookup           *fakeLookup
	operationTimeout time.Duration
}

func newTCFakes(script func(tcCall) tcReply) *tcFakes {
	f := &tcFakes{pool: &fakePool{features: tcCapable}, lookup: &fakeLookup{}, operationTimeout: time.Second}
	f.rpc = &tcRPC{pool: f.pool, script: script}
	return f
}

func (f *tcFakes) deps() txnDeps {
	return txnDeps{
		pool:             f.pool,
		rpc:              f.rpc,
		lookup:           f.lookup,
		serviceHost:      func() (*url.URL, error) { return tcServiceURL, nil },
		logger:           log.DefaultNopLogger(),
		operationTimeout: f.operationTimeout,
	}
}

// handler starts a handler of tc id tcID at leader, closed when the test ends.
func (f *tcFakes) handler(t *testing.T, tcID uint64, leader *url.URL) *tcHandler {
	t.Helper()
	h := newTCHandler(f.deps(), tcID, tcTarget(leader))
	t.Cleanup(h.close)
	return h
}

// endTxnOn commits transaction (h.tcID, 1) on h.
func endTxnOn(ctx context.Context, h *tcHandler) error {
	return endTxnOf(ctx, h, 1)
}

// endTxnOf commits transaction (h.tcID, least) on h.
func endTxnOf(ctx context.Context, h *tcHandler, least uint64) error {
	_, err := h.request(ctx, pb.BaseCommand_END_TXN, func(requestID uint64) proto.Message {
		return &pb.CommandEndTxn{
			RequestId:      proto.Uint64(requestID),
			TxnidMostBits:  proto.Uint64(h.tcID),
			TxnidLeastBits: proto.Uint64(least),
			TxnAction:      pb.TxnAction_COMMIT.Enum(),
			Scalable:       proto.Bool(true),
		}
	}, endTxnAnswer)
	return err
}

// async runs f on another goroutine and returns its error.
func async(f func() error) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- f() }()
	return ch
}

func awaitErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(dagWatchWait):
		require.FailNow(t, "the call did not return")
		return nil
	}
}

// requirePending fails the test when ch yields within d.
func requirePending(t *testing.T, ch <-chan error, d time.Duration) {
	t.Helper()
	select {
	case err := <-ch:
		require.FailNow(t, "the call returned while it should wait", "error: %v", err)
	case <-time.After(d):
	}
}

func TestTCHandlerConnectsWithScalableFlag(t *testing.T) {
	gate := make(chan struct{})
	f := newTCFakes(func(c tcCall) tcReply {
		if c.typ == pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST {
			return tcReply{wait: gate}
		}
		return tcReply{}
	})
	h := f.handler(t, 3, tcLeaderA)
	res := async(func() error { return endTxnOn(context.Background(), h) })

	require.Eventually(t, func() bool {
		return len(f.rpc.sent(tcLeaderA, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST)) == 1
	}, dagWatchWait, time.Millisecond)
	requirePending(t, res, 50*time.Millisecond)
	assert.Empty(t, f.rpc.sent(nil, pb.BaseCommand_END_TXN))

	close(gate)
	require.NoError(t, awaitErr(t, res))
	connects := f.rpc.sent(nil, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST)
	require.Len(t, connects, 1)
	connect := connects[0].(*pb.CommandTcClientConnectRequest)
	assert.Equal(t, uint64(3), connect.GetTcId())
	require.NotNil(t, connect.Scalable)
	assert.True(t, connect.GetScalable())
	assert.Equal(t, [][2]string{{tcLeaderA.String(), tcLeaderA.String()}}, f.pool.getConnectionAddrs())
	assert.Len(t, tcCommands(f.pool.connAt(0), pb.BaseCommand_END_TXN), 1)
}

func TestTCHandlerCloseWaitsForConnect(t *testing.T) {
	f := newTCFakes(nil)
	pool := newHoldPool(f.pool)
	d := f.deps()
	d.pool = pool
	h := newTCHandler(d, 0, tcTarget(tcLeaderA))
	assertNoConnectionAfterClose(t, pool, h.close)
}

func TestTCHandlerRetriesOnNewLeader(t *testing.T) {
	for name, onA := range map[string]tcReply{
		"coordinatorNotFound": {serverErr: pb.ServerError_TransactionCoordinatorNotFound.Enum()},
		"connectionClosed":    {closeCnx: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newTCFakes(func(c tcCall) tcReply {
				if c.addr != tcLeaderA.String() {
					return tcReply{}
				}
				switch {
				case c.typ == pb.BaseCommand_END_TXN:
					return onA
				case c.typ == pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST && c.n > 0:
					// A has lost the coordinator since the handler first connected.
					return tcReply{serverErr: pb.ServerError_TransactionCoordinatorNotFound.Enum()}
				}
				return tcReply{}
			})
			h := f.handler(t, 0, tcLeaderA)
			res := async(func() error { return endTxnOn(context.Background(), h) })

			// The handler drops A's connection and reconnects to its current target, A, which
			// refuses, while the request waits.
			require.Eventually(t, func() bool {
				return len(f.rpc.sent(tcLeaderA, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST)) >= 2
			}, dagWatchWait, time.Millisecond)
			requirePending(t, res, 20*time.Millisecond)

			h.retarget(tcTarget(tcLeaderB))
			require.NoError(t, awaitErr(t, res))
			assert.Len(t, f.rpc.sent(tcLeaderA, pb.BaseCommand_END_TXN), 1)
			assert.Len(t, f.rpc.sent(tcLeaderB, pb.BaseCommand_END_TXN), 1)
			assert.Len(t, f.rpc.sent(tcLeaderB, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST), 1)
		})
	}
}

func TestTCHandlerReturnsOtherServerErrors(t *testing.T) {
	f := newTCFakes(func(c tcCall) tcReply {
		if c.typ == pb.BaseCommand_NEW_TXN {
			return tcReply{serverErr: pb.ServerError_TransactionConflict.Enum()}
		}
		return tcReply{}
	})
	h := f.handler(t, 0, tcLeaderA)
	_, err := h.request(context.Background(), pb.BaseCommand_NEW_TXN, func(requestID uint64) proto.Message {
		return &pb.CommandNewTxn{RequestId: proto.Uint64(requestID), TcId: proto.Uint64(0), Scalable: proto.Bool(true)}
	}, newTxnAnswer)
	var se *v5bridge.TxnServerError
	require.ErrorAs(t, err, &se)
	assert.Equal(t, pb.ServerError_TransactionConflict, se.Code)
	assert.Equal(t, "scripted TransactionConflict", se.Message)
	assert.Len(t, f.rpc.sent(nil, pb.BaseCommand_NEW_TXN), 1)
	assert.Len(t, f.rpc.sent(nil, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST), 1)
	assert.Equal(t, 1, f.pool.getConnectionCalls())
}

func TestTCHandlerRequestHonorsContext(t *testing.T) {
	f := newTCFakes(nil)
	f.pool.dialErr = errors.New("connection refused")
	h := f.handler(t, 0, tcLeaderA)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := endTxnOn(ctx, h)
	elapsed := time.Since(start)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.GreaterOrEqual(t, elapsed, 100*time.Millisecond)
	assert.Less(t, elapsed, time.Second)
	assert.Zero(t, f.rpc.callCount())
}

func TestTCHandlerRetargetToSameAddressesIsNoop(t *testing.T) {
	f := newTCFakes(nil)
	h := f.handler(t, 0, tcLeaderA)
	require.NoError(t, endTxnOn(context.Background(), h))
	h.retarget(tcTarget(&url.URL{Scheme: "pulsar", Host: "a:6650"}))
	require.NoError(t, endTxnOn(context.Background(), h))
	assert.Equal(t, 1, f.pool.getConnectionCalls())
	assert.Len(t, f.rpc.sent(nil, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST), 1)
	assert.Len(t, tcCommands(f.pool.connAt(0), pb.BaseCommand_END_TXN), 2)
}

func TestTCHandlerReconnectsWhenConnectionCloses(t *testing.T) {
	f := newTCFakes(nil)
	h := f.handler(t, 0, tcLeaderA)
	require.NoError(t, endTxnOn(context.Background(), h))
	first := f.pool.connAt(0)
	first.Close()
	require.Eventually(t, func() bool {
		return len(f.rpc.sent(tcLeaderA, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST)) == 2
	}, dagWatchWait, time.Millisecond)
	require.NoError(t, endTxnOn(context.Background(), h))
	assert.Len(t, tcCommands(first, pb.BaseCommand_END_TXN), 1)
	assert.Len(t, tcCommands(f.pool.connAt(1), pb.BaseCommand_END_TXN), 1)
}

func TestTCHandlerCloseEndsRequests(t *testing.T) {
	f := newTCFakes(func(c tcCall) tcReply {
		if c.typ == pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST {
			return tcReply{wait: make(chan struct{})} // never answers
		}
		return tcReply{}
	})
	h := f.handler(t, 0, tcLeaderA)
	res := async(func() error { return endTxnOn(context.Background(), h) })
	requirePending(t, res, 50*time.Millisecond)
	h.close()
	h.close()
	assert.True(t, isClosed(h.done))
	assert.ErrorIs(t, awaitErr(t, res), ErrAlreadyClosed)
	assert.ErrorIs(t, endTxnOn(context.Background(), h), ErrAlreadyClosed)
	h.retarget(tcTarget(tcLeaderB)) // a no-op once closed
	assert.Equal(t, 1, f.pool.getConnectionCalls())
}

// indexesOf returns the indexes of label in labels.
func indexesOf(labels []string, label string) []int {
	var out []int
	for i, l := range labels {
		if l == label {
			out = append(out, i)
		}
	}
	return out
}

func TestTCHandlerNotFoundKeepsSiblingRequests(t *testing.T) {
	gateX, gateY := make(chan struct{}), make(chan struct{})
	var xSends atomic.Int32
	f := newTCFakes(func(c tcCall) tcReply {
		if c.typ != pb.BaseCommand_END_TXN {
			return tcReply{}
		}
		if c.msg.(*pb.CommandEndTxn).GetTxnidLeastBits() == 2 { // Y: succeeds once gateY opens
			return tcReply{wait: gateY}
		}
		if xSends.Add(1) == 1 { // X: the coordinator is not found, once gateX opens
			return tcReply{wait: gateX, serverErr: pb.ServerError_TransactionCoordinatorNotFound.Enum()}
		}
		return tcReply{}
	})
	f.pool.reuse = true
	h := f.handler(t, 0, tcLeaderA)
	x := async(func() error { return endTxnOf(context.Background(), h, 1) })
	y := async(func() error { return endTxnOf(context.Background(), h, 2) })
	require.Eventually(t, func() bool {
		return len(f.rpc.sent(tcLeaderA, pb.BaseCommand_END_TXN)) == 2
	}, dagWatchWait, time.Millisecond)

	// X gets TransactionCoordinatorNotFound and is retried after the handler reconnects, which
	// takes the same pooled connection, while Y is still waiting for its answer on it.
	close(gateX)
	require.NoError(t, awaitErr(t, x))
	requirePending(t, y, 20*time.Millisecond)
	close(gateY)
	require.NoError(t, awaitErr(t, y))

	require.Equal(t, 2, f.pool.getConnectionCalls())
	assert.Same(t, f.pool.connAt(0), f.pool.connAt(1))
	labels := f.rpc.labels()
	assert.Len(t, indexesOf(labels, "end 2"), 1, labels)
	connects, xs := indexesOf(labels, "connect"), indexesOf(labels, "end 1")
	require.Len(t, connects, 2, labels)
	require.Len(t, xs, 2, labels)
	assert.Less(t, xs[0], connects[1], labels)
	assert.Greater(t, xs[1], connects[1], labels)
}

func TestTCHandlerRetargetAbortsRequestsInFlight(t *testing.T) {
	f := newTCFakes(func(c tcCall) tcReply {
		if c.typ == pb.BaseCommand_END_TXN && c.addr == tcLeaderA.String() {
			return tcReply{wait: make(chan struct{})} // the old leader never answers
		}
		return tcReply{}
	})
	h := f.handler(t, 0, tcLeaderA)
	res := async(func() error { return endTxnOn(context.Background(), h) })
	require.Eventually(t, func() bool {
		return len(f.rpc.sent(tcLeaderA, pb.BaseCommand_END_TXN)) == 1
	}, dagWatchWait, time.Millisecond)
	h.retarget(tcTarget(tcLeaderB))
	require.NoError(t, awaitErr(t, res))
	assert.Len(t, f.rpc.sent(tcLeaderA, pb.BaseCommand_END_TXN), 1)
	assert.Len(t, f.rpc.sent(tcLeaderB, pb.BaseCommand_END_TXN), 1)
}

func TestTCHandlerCloseEndsRequestsInFlight(t *testing.T) {
	f := newTCFakes(func(c tcCall) tcReply {
		if c.typ == pb.BaseCommand_END_TXN {
			return tcReply{wait: make(chan struct{})} // never answers
		}
		return tcReply{}
	})
	h := f.handler(t, 0, tcLeaderA)
	res := async(func() error { return endTxnOn(context.Background(), h) })
	require.Eventually(t, func() bool {
		return len(f.rpc.sent(tcLeaderA, pb.BaseCommand_END_TXN)) == 1
	}, dagWatchWait, time.Millisecond)
	h.close()
	assert.ErrorIs(t, awaitErr(t, res), ErrAlreadyClosed)
	assert.Len(t, f.rpc.sent(nil, pb.BaseCommand_END_TXN), 1)
}
