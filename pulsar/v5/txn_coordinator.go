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
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// txnDeps are the v4 client internals the transaction machinery uses.
type txnDeps struct {
	pool internal.ConnectionPool
	rpc  internal.RPCClient
	// lookup is used for GetBrokerAddress only.
	lookup internal.LookupService
	// serviceHost returns the service URL's next host.
	serviceHost      func() (*url.URL, error)
	logger           log.Logger
	tls              bool
	listenerName     string
	operationTimeout time.Duration
}

func txnDepsFrom(c *Client) txnDeps {
	lookup := c.internals.LookupService
	return txnDeps{
		pool:             c.internals.CnxPool,
		rpc:              c.internals.RPCClient,
		lookup:           lookup,
		serviceHost:      func() (*url.URL, error) { return (*lookup.ServiceNameResolver()).ResolveHost() },
		logger:           c.internals.Logger,
		tls:              c.internals.TLSEnabled,
		listenerName:     c.listenerName,
		operationTimeout: c.internals.OperationTimeout,
	}
}

// txnCoordinator is the client of the transaction coordinators (PIP-473). A TC-assignments watch
// discovers them, one tcHandler per coordinator talks to its leader, and requests are routed to
// the handlers: a new transaction round robin, and the requests of a transaction to the
// coordinator that made it, whose id is the transaction id's most significant bits.
type txnCoordinator struct {
	deps  txnDeps
	watch *tcWatch
	epoch atomic.Uint64 // the round robin of newTxn

	mu sync.Mutex
	// parallelism is the number of coordinators, 0 before the first snapshot. Guarded by mu.
	parallelism uint32
	// handlers are by tc id. A handler is kept while a snapshot lacks its id: that coordinator
	// is mid-election. Guarded by mu.
	handlers map[uint64]*tcHandler
	err      error         // guarded by mu: the watch's terminal failure
	closed   bool          // guarded by mu
	changed  chan struct{} // guarded by mu: closed and replaced on each change
}

var _ v5bridge.TxnCoordinator = (*txnCoordinator)(nil)

// newTxnCoordinator starts the coordinator client, whose watch dials at once.
func newTxnCoordinator(d txnDeps) *txnCoordinator {
	t := &txnCoordinator{deps: d, handlers: make(map[uint64]*tcHandler), changed: make(chan struct{})}
	t.watch = newTCWatch(d, t.onTargets, t.onFailure)
	return t
}

// newTxn asks a coordinator for a new transaction whose timeout is ttl. It waits for a
// coordinator until ctx ends.
func (t *txnCoordinator) newTxn(ctx context.Context, ttl time.Duration) (mostSigBits, leastSigBits uint64, err error) {
	h, err := t.await(ctx, t.nextLocked)
	if err != nil {
		return 0, 0, err
	}
	res, err := h.request(ctx, pb.BaseCommand_NEW_TXN, func(requestID uint64) proto.Message {
		return &pb.CommandNewTxn{
			RequestId:    proto.Uint64(requestID),
			TxnTtlMillis: proto.Uint64(uint64(ttl.Milliseconds())),
			TcId:         proto.Uint64(h.tcID),
			Scalable:     proto.Bool(true),
		}
	}, newTxnAnswer)
	if err != nil {
		return 0, 0, err
	}
	r := res.GetNewTxnResponse()
	return r.GetTxnidMostBits(), r.GetTxnidLeastBits(), nil
}

// AddPublishPartitionToTxn registers partitions with the transaction. It waits at most the
// operation timeout.
func (t *txnCoordinator) AddPublishPartitionToTxn(mostSigBits, leastSigBits uint64, partitions []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), t.deps.operationTimeout)
	defer cancel()
	return t.requestTxn(ctx, mostSigBits, pb.BaseCommand_ADD_PARTITION_TO_TXN, func(requestID uint64) proto.Message {
		return &pb.CommandAddPartitionToTxn{
			RequestId:      proto.Uint64(requestID),
			TxnidMostBits:  proto.Uint64(mostSigBits),
			TxnidLeastBits: proto.Uint64(leastSigBits),
			Partitions:     partitions,
			Scalable:       proto.Bool(true),
		}
	}, addPartitionAnswer)
}

// AddSubscriptionToTxn registers the subscription of topic with the transaction. It waits at
// most the operation timeout.
func (t *txnCoordinator) AddSubscriptionToTxn(mostSigBits, leastSigBits uint64, topic, subscription string) error {
	ctx, cancel := context.WithTimeout(context.Background(), t.deps.operationTimeout)
	defer cancel()
	return t.requestTxn(ctx, mostSigBits, pb.BaseCommand_ADD_SUBSCRIPTION_TO_TXN, func(requestID uint64) proto.Message {
		return &pb.CommandAddSubscriptionToTxn{
			RequestId:      proto.Uint64(requestID),
			TxnidMostBits:  proto.Uint64(mostSigBits),
			TxnidLeastBits: proto.Uint64(leastSigBits),
			Subscription:   []*pb.Subscription{{Topic: proto.String(topic), Subscription: proto.String(subscription)}},
			Scalable:       proto.Bool(true),
		}
	}, addSubscriptionAnswer)
}

// EndTxn commits or aborts the transaction. It waits until ctx ends.
func (t *txnCoordinator) EndTxn(ctx context.Context, mostSigBits, leastSigBits uint64, action pb.TxnAction) error {
	return t.requestTxn(ctx, mostSigBits, pb.BaseCommand_END_TXN, func(requestID uint64) proto.Message {
		return &pb.CommandEndTxn{
			RequestId:      proto.Uint64(requestID),
			TxnidMostBits:  proto.Uint64(mostSigBits),
			TxnidLeastBits: proto.Uint64(leastSigBits),
			TxnAction:      action.Enum(),
			Scalable:       proto.Bool(true),
		}
	}, endTxnAnswer)
}

// failure returns the watch's terminal failure, or nil.
func (t *txnCoordinator) failure() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// close stops the watch and every handler, and fails the waits and requests with
// ErrAlreadyClosed. It is idempotent and returns once their goroutines have exited.
func (t *txnCoordinator) close() {
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		t.broadcastLocked()
	}
	handlers := make([]*tcHandler, 0, len(t.handlers))
	for _, h := range t.handlers {
		handlers = append(handlers, h)
	}
	t.mu.Unlock()
	// The watch closes the handlers that a snapshot in flight makes, before its goroutine exits.
	t.watch.close()
	for _, h := range handlers {
		h.close()
	}
}

// requestTxn sends a request of the transaction whose most significant bits are mostSigBits to
// the handler of that coordinator, waiting for it until ctx ends.
func (t *txnCoordinator) requestTxn(ctx context.Context, mostSigBits uint64, cmdType pb.BaseCommand_Type,
	build func(requestID uint64) proto.Message, answer func(*pb.BaseCommand) (*pb.ServerError, string)) error {
	h, err := t.await(ctx, func() *tcHandler { return t.handlers[mostSigBits] })
	if err != nil {
		return err
	}
	_, err = h.request(ctx, cmdType, build, answer)
	return err
}

// await waits until pick, which runs under mu, returns a handler. It fails with ctx's error,
// the watch's terminal failure, or ErrAlreadyClosed once the coordinator is closed.
func (t *txnCoordinator) await(ctx context.Context, pick func() *tcHandler) (*tcHandler, error) {
	for {
		var h *tcHandler
		t.mu.Lock()
		err := t.err
		if t.closed {
			err = errTxnCoordinatorClosed
		}
		if err == nil {
			h = pick()
		}
		changed := t.changed
		t.mu.Unlock()
		switch {
		case err != nil:
			return nil, err
		case h != nil:
			return h, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

// nextLocked picks the next coordinator round robin, skipping those without a handler.
func (t *txnCoordinator) nextLocked() *tcHandler {
	n := uint64(t.parallelism)
	for i := uint64(0); i < n; i++ {
		if h := t.handlers[t.epoch.Add(1)%n]; h != nil {
			return h
		}
	}
	return nil
}

// onTargets applies a snapshot of the watch, on the watch goroutine, which alone adds handlers.
// It makes the handler of each coordinator that has none and retargets the others. The pool is
// not called under mu, so the new handlers are made before it is taken.
func (t *txnCoordinator) onTargets(targets tcTargets) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	existing := make(map[uint64]*tcHandler, len(targets.leaders))
	for id := range targets.leaders {
		if h := t.handlers[id]; h != nil {
			existing[id] = h
		}
	}
	t.mu.Unlock()

	created := make(map[uint64]*tcHandler, len(targets.leaders)-len(existing))
	for id, target := range targets.leaders {
		if h := existing[id]; h != nil {
			h.retarget(target)
		} else {
			created[id] = newTCHandler(t.deps, id, target)
		}
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		for _, h := range created {
			h.close()
		}
		return
	}
	for id, h := range created {
		t.handlers[id] = h
	}
	t.parallelism = targets.parallelism
	t.broadcastLocked()
	t.mu.Unlock()
}

// onFailure records the watch's terminal failure, on the watch goroutine.
func (t *txnCoordinator) onFailure(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.err = err
	t.broadcastLocked()
}

func (t *txnCoordinator) broadcastLocked() {
	close(t.changed)
	t.changed = make(chan struct{})
}

func newTxnAnswer(cmd *pb.BaseCommand) (*pb.ServerError, string) {
	if r := cmd.GetNewTxnResponse(); r != nil {
		return r.Error, r.GetMessage()
	}
	return missingAnswer(cmd)
}

func addPartitionAnswer(cmd *pb.BaseCommand) (*pb.ServerError, string) {
	if r := cmd.GetAddPartitionToTxnResponse(); r != nil {
		return r.Error, r.GetMessage()
	}
	return missingAnswer(cmd)
}

func addSubscriptionAnswer(cmd *pb.BaseCommand) (*pb.ServerError, string) {
	if r := cmd.GetAddSubscriptionToTxnResponse(); r != nil {
		return r.Error, r.GetMessage()
	}
	return missingAnswer(cmd)
}

func endTxnAnswer(cmd *pb.BaseCommand) (*pb.ServerError, string) {
	if r := cmd.GetEndTxnResponse(); r != nil {
		return r.Error, r.GetMessage()
	}
	return missingAnswer(cmd)
}
