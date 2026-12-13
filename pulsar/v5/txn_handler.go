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
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// errTxnCoordinatorClosed ends the waits and the requests of a closed coordinator or handler.
var errTxnCoordinatorClosed = newError(CategoryAlreadyClosed, "the transaction coordinator client is closed", nil)

// tcHandler talks to one transaction coordinator at its leader broker, its target. Its goroutine
// keeps a connection published: it takes a connection to the target from the pool, registers
// with the coordinator through CommandTcClientConnectRequest and publishes the connection. It
// starts over after the backoff when the connection closes or a request finds it unusable, and
// at once when the target moves. Requests run on their callers' goroutines, on the published
// connection.
//
// Unpublishing a connection does not end the requests in flight on it: the pool hands out the
// same connection again for the same target, so a request that the coordinator may still answer
// keeps its answer. The handler aborts them only when the coordinator moves, the connection
// closes, or the handler closes.
type tcHandler struct {
	deps      txnDeps
	tcID      uint64
	keySuffix int32
	log       log.Logger

	ctx    context.Context // ends when the handler closes
	cancel context.CancelFunc
	wake   chan struct{} // capacity 1: the target moved, or a request dropped the connection
	done   chan struct{} // closed when the goroutine has exited

	dialing sync.WaitGroup // the connect goroutine in flight, if any

	mu      sync.Mutex
	target  *internal.LookupResult // guarded by mu: where the coordinator is
	pub     *tcPublication         // guarded by mu: the published connection, nil while connecting
	gen     uint64                 // guarded by mu: the number of publications so far
	changed chan struct{}          // guarded by mu: closed and replaced when pub changes

	// Owned by the goroutine.
	backoff *backoff
	using   *internal.LookupResult // the target of active, attempt or retry
	active  *tcPublication         // the goroutine's publication, which a request may have unpublished
	attempt *tcAttempt             // the connect in flight, if any
	retry   *time.Timer            // the pending reconnect, if any
}

// tcPublication is a publication of a connection. Its ctx ends when the handler aborts the
// requests in flight on it. It is not derived from the handler's ctx, so a publication that is
// unpublished but never aborted holds no resources.
type tcPublication struct {
	cnx    internal.Connection
	lost   <-chan struct{} // cnx.WaitForClose()
	gen    uint64
	ctx    context.Context
	cancel context.CancelFunc
}

// tcAttempt is a connect in flight.
type tcAttempt struct {
	target *internal.LookupResult
	cancel context.CancelFunc
	result chan tcDialResult // capacity 1
}

// newTCHandler starts the handler of coordinator tcID, which connects to target at once.
func newTCHandler(d txnDeps, tcID uint64, target *internal.LookupResult) *tcHandler {
	ctx, cancel := context.WithCancel(context.Background())
	h := &tcHandler{
		deps:      d,
		tcID:      tcID,
		keySuffix: d.pool.GenerateRoundRobinIndex(),
		log:       d.logger.SubLogger(log.Fields{"tcID": tcID}),
		ctx:       ctx,
		cancel:    cancel,
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
		target:    target,
		changed:   make(chan struct{}),
		backoff:   newBackoff(100*time.Millisecond, 30*time.Second),
	}
	go h.run()
	return h
}

// retarget moves the handler to target: it unpublishes the connection, aborts the requests in
// flight on it, which retry at target, and reconnects to target. It is a no-op when the logical
// and physical addresses are unchanged.
func (h *tcHandler) retarget(target *internal.LookupResult) {
	h.mu.Lock()
	if sameAddrs(h.target, target) {
		h.mu.Unlock()
		return
	}
	h.target = target
	pub := h.pub
	h.unpublishLocked(pub)
	h.mu.Unlock()
	if pub != nil {
		pub.cancel()
	}
	h.signal()
}

// request sends the command built for a fresh request id on the handler's connection, waiting
// for one while the handler connects, and returns the response. answer extracts the
// coordinator's error from the response. The request is retried on the handler's next connection
// when the connection closes while it is in flight, when the handler aborts it because the
// coordinator moved, and when the coordinator answers TransactionCoordinatorNotFound, which makes
// the handler reconnect. Any other coordinator error is a *v5bridge.TxnServerError, and any
// other failure is returned as is. It waits until ctx ends, and fails with ErrAlreadyClosed once
// the handler is closed.
func (h *tcHandler) request(ctx context.Context, cmdType pb.BaseCommand_Type,
	build func(requestID uint64) proto.Message,
	answer func(*pb.BaseCommand) (*pb.ServerError, string)) (*pb.BaseCommand, error) {
	var after uint64
	for {
		pub, err := h.connection(ctx, after)
		if err != nil {
			return nil, err
		}
		after = pub.gen
		res, err := h.send(ctx, pub, cmdType, build)
		if err != nil {
			switch {
			case ctx.Err() != nil:
				return nil, ctx.Err()
			case h.ctx.Err() != nil:
				return nil, errTxnCoordinatorClosed
			case pub.ctx.Err() != nil: // the handler aborted it
				continue
			case isConnectionClosed(err):
				h.drop(pub, err)
				continue
			}
			return nil, err
		}
		se, msg := answer(res.Response)
		if se == nil {
			return res.Response, nil
		}
		serr := &v5bridge.TxnServerError{Code: *se, Message: msg}
		if *se != pb.ServerError_TransactionCoordinatorNotFound {
			return nil, serr
		}
		h.drop(pub, serr)
	}
}

// close stops the handler. It is idempotent and returns once the goroutine and the connect in
// flight, if any, have exited, so no connection is taken from the pool after it returns.
func (h *tcHandler) close() {
	h.cancel()
	<-h.done
	h.dialing.Wait()
}

// connection waits for a connection published after the publication of generation after.
func (h *tcHandler) connection(ctx context.Context, after uint64) (*tcPublication, error) {
	for {
		h.mu.Lock()
		pub, changed := h.pub, h.changed
		h.mu.Unlock()
		switch {
		case h.ctx.Err() != nil:
			return nil, errTxnCoordinatorClosed
		case pub != nil && pub.gen > after:
			return pub, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-h.ctx.Done():
			return nil, errTxnCoordinatorClosed
		case <-changed:
		}
	}
}

// send sends the command built for a fresh request id on pub's connection and waits for the
// answer, until ctx ends, the handler aborts the requests on pub, or the handler closes.
func (h *tcHandler) send(ctx context.Context, pub *tcPublication, cmdType pb.BaseCommand_Type,
	build func(requestID uint64) proto.Message) (*internal.RPCResult, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(pub.ctx, cancel)()
	defer context.AfterFunc(h.ctx, cancel)()
	// AfterFunc cancels asynchronously: do not send on a publication that is already aborted.
	if pub.ctx.Err() != nil || h.ctx.Err() != nil {
		return nil, context.Canceled
	}
	requestID := h.deps.rpc.NewRequestID()
	return h.deps.rpc.RequestOnCnx(ctx, pub.cnx, requestID, cmdType, build(requestID))
}

// drop unpublishes pub, if it is still published, and has the goroutine reconnect. The other
// requests in flight on pub keep waiting for their answers.
func (h *tcHandler) drop(pub *tcPublication, err error) {
	if h.unpublish(pub, false) {
		h.log.WithError(err).Warn("Dropping the transaction coordinator connection")
		h.signal()
	}
}

func (h *tcHandler) signal() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

func (h *tcHandler) run() {
	defer close(h.done)
	defer h.leave(true)
	h.connect()
	for h.ctx.Err() == nil {
		var dialed <-chan tcDialResult
		if h.attempt != nil {
			dialed = h.attempt.result
		}
		var lost <-chan struct{}
		if h.active != nil {
			lost = h.active.lost
		}
		var retry <-chan time.Time
		if h.retry != nil {
			retry = h.retry.C
		}
		select {
		case <-h.ctx.Done():
		case r := <-dialed:
			h.connected(r)
		case <-lost:
			h.leave(true)
			h.reconnectLater(newError(CategoryNotConnected, "the connection closed", nil))
		case <-retry:
			h.retry = nil
			h.connect()
		case <-h.wake:
			h.refresh()
		}
	}
}

// connect starts a connect to the current target. The pool takes no context, so the connect
// runs on its own goroutine: the handler stays free to follow the target and to close.
func (h *tcHandler) connect() {
	h.mu.Lock()
	target := h.target
	h.mu.Unlock()
	ctx, cancel := context.WithCancel(h.ctx)
	a := &tcAttempt{target: target, cancel: cancel, result: make(chan tcDialResult, 1)}
	h.attempt, h.using = a, target
	h.dialing.Add(1)
	go func() {
		defer h.dialing.Done()
		cnx, err := h.dial(ctx, target)
		a.result <- tcDialResult{cnx: cnx, err: err}
	}()
}

// dial takes a connection to target from the pool and registers with the coordinator on it.
func (h *tcHandler) dial(ctx context.Context, target *internal.LookupResult) (internal.Connection, error) {
	cnx, err := h.deps.pool.GetConnection(target.LogicalAddr, target.PhysicalAddr, h.keySuffix)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, h.deps.operationTimeout)
	defer cancel()
	requestID := h.deps.rpc.NewRequestID()
	res, err := h.deps.rpc.RequestOnCnx(ctx, cnx, requestID, pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST,
		&pb.CommandTcClientConnectRequest{
			RequestId: proto.Uint64(requestID),
			TcId:      proto.Uint64(h.tcID),
			Scalable:  proto.Bool(true),
		})
	if err != nil {
		return nil, err
	}
	if se, msg := tcClientConnectAnswer(res.Response); se != nil {
		return nil, &v5bridge.TxnServerError{Code: *se, Message: msg}
	}
	return cnx, nil
}

// connected handles the outcome of the connect in flight.
func (h *tcHandler) connected(r tcDialResult) {
	a := h.attempt
	h.attempt = nil
	a.cancel()
	if r.err != nil {
		h.reconnectLater(r.err)
		return
	}
	pub := h.publish(r.cnx, a.target)
	if pub == nil { // the target moved meanwhile, or the handler closed
		if h.ctx.Err() == nil {
			h.connect()
		}
		return
	}
	h.active = pub
	h.backoff.reset()
	h.log.WithField("broker", a.target.PhysicalAddr).Info("Connected to the transaction coordinator")
}

// publish publishes cnx, a connection to target, unless the target moved or the handler closed.
func (h *tcHandler) publish(cnx internal.Connection, target *internal.LookupResult) *tcPublication {
	lost := cnx.WaitForClose()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() != nil || !sameAddrs(h.target, target) {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.gen++
	h.pub = &tcPublication{cnx: cnx, lost: lost, gen: h.gen, ctx: ctx, cancel: cancel}
	h.broadcastLocked()
	return h.pub
}

// unpublish unpublishes pub, if it is still published, and reports whether it was. With abort,
// it also ends the requests in flight on pub.
func (h *tcHandler) unpublish(pub *tcPublication, abort bool) bool {
	h.mu.Lock()
	published := h.unpublishLocked(pub)
	h.mu.Unlock()
	if abort {
		pub.cancel()
	}
	return published
}

// unpublishLocked unpublishes pub, if it is still published, and reports whether it was.
func (h *tcHandler) unpublishLocked(pub *tcPublication) bool {
	if pub == nil || h.pub != pub {
		return false
	}
	h.pub = nil
	h.broadcastLocked()
	return true
}

func (h *tcHandler) broadcastLocked() {
	close(h.changed)
	h.changed = make(chan struct{})
}

// refresh follows the target at once when it moved, and reconnects after the backoff when a
// request dropped the connection.
func (h *tcHandler) refresh() {
	h.mu.Lock()
	target, pub := h.target, h.pub
	h.mu.Unlock()
	switch {
	case !sameAddrs(h.using, target):
		h.leave(true)
		h.log.WithField("broker", target.PhysicalAddr).Info("The transaction coordinator moved, reconnecting")
		h.connect()
	case h.active != nil && pub != h.active:
		h.leave(false)
		h.reconnectLater(newError(CategoryNotConnected, "a request dropped the connection", nil))
	}
}

// reconnectLater reconnects to the target after the backoff.
func (h *tcHandler) reconnectLater(err error) {
	delay := h.backoff.next()
	h.log.WithError(err).WithField("delay", delay).Warn("Reconnecting to the transaction coordinator")
	h.retry = time.NewTimer(delay)
}

// leave unpublishes the goroutine's connection, abandons its connect and cancels its reconnect.
// With abort, it also ends the requests in flight on the connection.
func (h *tcHandler) leave(abort bool) {
	if h.active != nil {
		h.unpublish(h.active, abort)
		h.active = nil
	}
	if h.attempt != nil {
		h.attempt.cancel()
		h.attempt = nil
	}
	if h.retry != nil {
		h.retry.Stop()
		h.retry = nil
	}
}

// sameAddrs reports whether a and b have the same logical and physical addresses.
func sameAddrs(a, b *internal.LookupResult) bool {
	return a.LogicalAddr.String() == b.LogicalAddr.String() && a.PhysicalAddr.String() == b.PhysicalAddr.String()
}

// missingAnswer is the coordinator error of a response that lacks the expected answer.
func missingAnswer(cmd *pb.BaseCommand) (*pb.ServerError, string) {
	return pb.ServerError_UnknownError.Enum(), "unexpected response " + cmd.GetType().String()
}

func tcClientConnectAnswer(cmd *pb.BaseCommand) (*pb.ServerError, string) {
	if r := cmd.GetTcClientConnectResponse(); r != nil {
		return r.Error, r.GetMessage()
	}
	return missingAnswer(cmd)
}
