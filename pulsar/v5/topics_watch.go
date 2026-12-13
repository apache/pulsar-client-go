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
	"encoding/binary"
	"encoding/hex"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// nextTopicsWatchID allocates the client-assigned ids of topics-watch sessions, a new one for each
// attach: a broker leaks the old session when a live id is reused on a connection. The first id
// is 1.
var nextTopicsWatchID atomic.Uint64

// topicsHash is Java's TopicList.calculateHash: the CRC32C (Castagnoli) of the topic names,
// sorted and joined with ",", as the lowercase hex of its four bytes in little-endian order. It
// leaves topics in its order.
func topicsHash(topics []string) string {
	sum := internal.Crc32cCheckSum([]byte(strings.Join(slices.Sorted(slices.Values(topics)), ",")))
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], sum)
	return hex.EncodeToString(b[:])
}

// topicsWatchDeps are the v4 client internals a topics watch uses.
type topicsWatchDeps struct {
	pool        internal.ConnectionPool
	rpc         internal.RPCClient
	serviceHost func() (*url.URL, error) // the service URL's next host
	logger      log.Logger
}

func topicsWatchDepsFrom(c *Client) topicsWatchDeps {
	lookup := c.internals.LookupService
	return topicsWatchDeps{
		pool:        c.internals.CnxPool,
		rpc:         c.internals.RPCClient,
		serviceHost: func() (*url.URL, error) { return (*lookup.ServiceNameResolver()).ResolveHost() },
		logger:      c.internals.Logger,
	}
}

// topicsWatch keeps the set of the scalable topics of a namespace whose properties hold every
// pair of filters, through a CommandWatchScalableTopics session (PIP-468) on a connection to any
// broker. One event goroutine owns the session: it handles the broker's updates in arrival order.
// Before the first snapshot every failure fails start; after it, every failure re-attaches with
// backoff, sending the hash of the set, so that the broker sends a snapshot only if the set
// changed meanwhile.
type topicsWatch struct {
	deps      topicsWatchDeps
	namespace string
	filters   []*pb.KeyValue // sorted by key
	onTopics  func([]string)
	log       log.Logger

	events *sessionEvents[topicsWatchEvent]
	dialed chan dialResult // capacity 1: the result of the dial in flight
	// dialing tracks the dial goroutine, which close waits for. The event goroutine calls Add
	// before it exits, so close calls Wait only after the last Add.
	dialing sync.WaitGroup

	initOnce sync.Once
	initDone chan struct{} // closed once start's outcome is known
	initSet  []string      // written before initDone is closed
	initErr  error         // written before initDone is closed

	running   atomic.Bool
	closeOnce sync.Once
	closing   chan struct{} // closed to stop the event goroutine
	done      chan struct{} // closed when the event goroutine has exited

	// Owned by the event goroutine.
	cnx         internal.Connection // the connection of the registered session, nil if none
	watchID     uint64              // the id of the registered session, 0 if none
	topics      map[string]struct{} // the set of the last applied snapshot and later diffs
	hasSnapshot bool                // whether a snapshot was applied
	backoff     *backoff
	// unconfirmed is the backoff as it was before a re-attach with a hash reset it, until the
	// session's first update: an error update restores it.
	unconfirmed *backoff
	retry       *time.Timer // the pending re-attach, if any
}

// topicsWatchEvent is a command for, or the connection close (cmd == nil) of, the session
// registered under watchID.
type topicsWatchEvent struct {
	watchID uint64
	cmd     *pb.BaseCommand
}

// topicsWatchSession is the handler registered for one attach. Every attach registers a new
// session under a new id, so the event goroutine drops the events of a superseded session, which
// a connection may deliver after the session was unregistered.
type topicsWatchSession struct {
	w  *topicsWatch
	id uint64
}

var _ internal.ScalableSessionHandler = (*topicsWatchSession)(nil)

func (s *topicsWatchSession) HandleScalableCommand(cmd *pb.BaseCommand) {
	s.w.events.post(topicsWatchEvent{watchID: s.id, cmd: cmd})
}

func (s *topicsWatchSession) ScalableSessionClosed() {
	s.w.events.post(topicsWatchEvent{watchID: s.id})
}

// newTopicsWatch returns a watch of the scalable topics of namespace ("tenant/ns") whose
// properties hold every pair of filters. It does not dial before start. After the initial set,
// which start returns, onTopics receives the whole set, sorted, after each change, on the event
// goroutine, possibly before start returns. onTopics must therefore not call close, nor take a
// lock that a caller of close holds.
func newTopicsWatch(d topicsWatchDeps, namespace string, filters map[string]string,
	onTopics func([]string)) *topicsWatch {
	kvs := make([]*pb.KeyValue, 0, len(filters))
	for _, k := range slices.Sorted(maps.Keys(filters)) {
		kvs = append(kvs, &pb.KeyValue{Key: proto.String(k), Value: proto.String(filters[k])})
	}
	return &topicsWatch{
		deps:      d,
		namespace: namespace,
		filters:   kvs,
		onTopics:  onTopics,
		log:       d.logger.SubLogger(log.Fields{"namespace": namespace}),
		events:    newSessionEvents[topicsWatchEvent](),
		dialed:    make(chan dialResult, 1),
		initDone:  make(chan struct{}),
		closing:   make(chan struct{}),
		done:      make(chan struct{}),
		backoff:   newBackoff(100*time.Millisecond, 30*time.Second),
	}
}

// start dials and waits for the first snapshot, bounded by ctx and, when ctx has no deadline, by
// timeout, whose expiry is reported as ErrTimeout. It returns the initial set, sorted, or the
// failure, after which the watch is closed. start must be called once.
func (w *topicsWatch) start(ctx context.Context, timeout time.Duration) ([]string, error) {
	waitCtx := ctx
	if _, ok := ctx.Deadline(); !ok && timeout > 0 {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	w.running.Store(true)
	go w.run()
	select {
	case <-w.initDone:
	case <-waitCtx.Done():
		w.close()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, newError(CategoryTimeout, "timed out waiting for the topics of namespace "+w.namespace,
			waitCtx.Err())
	}
	if w.initErr != nil {
		w.close()
		return nil, w.initErr
	}
	return w.initSet, nil
}

// close unregisters the session, sends CommandWatchScalableTopicsClose without waiting for the
// broker and stops the event goroutine. It is idempotent and returns once the event goroutine
// and the dial goroutine have exited, so no callback runs and no connection is taken from the
// pool after it returns.
func (w *topicsWatch) close() {
	w.closeOnce.Do(func() { close(w.closing) })
	if w.running.Load() {
		<-w.done
		w.dialing.Wait()
	}
}

func (w *topicsWatch) isClosing() bool { return isClosed(w.closing) }

func (w *topicsWatch) run() {
	defer close(w.done)
	defer w.shutdown()
	w.dial()
	for !w.isClosing() {
		var retry <-chan time.Time
		if w.retry != nil {
			retry = w.retry.C
		}
		select {
		case <-w.closing:
		case r := <-w.dialed:
			w.attach(r)
		case <-retry:
			w.retry = nil
			w.dial()
		case <-w.events.wake:
			for _, ev := range w.events.take() {
				if w.isClosing() {
					break
				}
				w.handle(ev)
			}
		}
	}
}

// dial takes a connection on its own goroutine, because the pool takes no context: the event
// goroutine stays free to handle close.
func (w *topicsWatch) dial() {
	w.dialing.Add(1)
	go func() {
		defer w.dialing.Done()
		cnx, err := w.connect()
		w.dialed <- dialResult{cnx: cnx, err: err}
	}()
}

// connect returns a connection to any broker through the service URL's next host, as Java's
// getAnyBrokerProxyConnection does: any broker serves the watch, so there is no lookup, and a
// proxy pairs the connection with a broker of its choice.
func (w *topicsWatch) connect() (internal.Connection, error) {
	host, err := w.deps.serviceHost()
	if err != nil {
		return nil, fromV4Error(err)
	}
	if host.Scheme != "pulsar" && host.Scheme != "pulsar+ssl" {
		return nil, newError(CategoryInvalidServiceURL,
			"namespace subscription requires a pulsar:// or pulsar+ssl:// service URL", nil)
	}
	pool := w.deps.pool
	cnx, err := pool.GetConnection(internal.ProxyToAnyBrokerURL, host, pool.GenerateRoundRobinIndex())
	if err != nil {
		return nil, fromV4Error(err)
	}
	if !cnx.SupportsScalableTopics() {
		return nil, newError(CategoryNotSupported, "broker does not support scalable topics", nil)
	}
	return cnx, nil
}

// attach registers a new session on the dialed connection and sends the watch request, with the
// hash of the set once a snapshot was applied.
func (w *topicsWatch) attach(r dialResult) {
	if r.err != nil {
		w.retryOrFail(r.err)
		return
	}
	id := nextTopicsWatchID.Add(1)
	if err := r.cnx.RegisterScalableSession(internal.ScalableSessionTopicsWatch, id,
		&topicsWatchSession{w: w, id: id}); err != nil {
		w.retryOrFail(newError(CategoryNotConnected, "cannot register the scalable-topics watch session", err))
		return
	}
	w.cnx, w.watchID = r.cnx, id
	cmd := &pb.CommandWatchScalableTopics{
		WatchId:         proto.Uint64(id),
		Namespace:       proto.String(w.namespace),
		PropertyFilters: w.filters,
	}
	if w.hasSnapshot {
		cmd.CurrentHash = proto.String(topicsHash(w.set()))
	}
	if err := w.deps.rpc.RequestOnCnxNoWait(context.Background(), r.cnx, pb.BaseCommand_WATCH_SCALABLE_TOPICS,
		cmd); err != nil {
		w.detach()
		w.retryOrFail(newError(CategoryNotConnected, "cannot send the scalable-topics watch", err))
		return
	}
	if w.hasSnapshot {
		// A matching hash gets no snapshot, so the session counts as live once the watch is sent.
		// A rejection restores the backoff: a broker that rejects every re-attach is retried with
		// a growing delay, not every 100 ms.
		prev := *w.backoff
		w.unconfirmed = &prev
		w.backoff.reset()
	}
}

// handle handles an event of the registered session and drops the events of any other.
func (w *topicsWatch) handle(ev topicsWatchEvent) {
	if ev.watchID != w.watchID {
		w.log.WithField("watchID", ev.watchID).Debug("Dropping an event of a superseded scalable-topics watch session")
		return
	}
	if ev.cmd == nil {
		w.detach()
		w.retryOrFail(newError(CategoryNotConnected, "the connection closed", nil))
		return
	}
	// A connection dispatches a command to a session only when its WatchScalableTopicsUpdate
	// carries the watch id, so upd is never nil.
	upd := ev.cmd.GetWatchScalableTopicsUpdate()
	unconfirmed := w.unconfirmed
	w.unconfirmed = nil
	switch {
	case upd.Error != nil:
		if unconfirmed != nil {
			w.backoff = unconfirmed
		}
		w.detach()
		w.retryOrFail(fromServerError(upd.GetError(), upd.GetMessage()))
	case upd.GetSnapshot() != nil:
		w.applySnapshot(upd.GetSnapshot().GetTopics())
	case upd.GetDiff() != nil:
		w.applyDiff(upd.GetDiff())
	default:
		w.log.WithField("watchID", ev.watchID).Warn("Ignoring a scalable-topics watch update without an event")
	}
}

// applySnapshot replaces the set. The first snapshot completes start; a later one calls onTopics
// if the set changed.
func (w *topicsWatch) applySnapshot(topics []string) {
	w.backoff.reset()
	set := make(map[string]struct{}, len(topics))
	for _, t := range topics {
		set[t] = struct{}{}
	}
	changed := !maps.Equal(set, w.topics)
	w.topics = set
	w.log.WithFields(log.Fields{"watchID": w.watchID, "topics": len(set)}).Info("Applied the scalable-topics snapshot")
	if !w.hasSnapshot {
		w.hasSnapshot = true
		w.completeStart(w.set(), nil)
	} else if changed {
		w.onTopics(w.set())
	}
}

// applyDiff removes the topics of d.Removed, then adds those of d.Added, and calls onTopics if the
// set changed. A diff before the first snapshot, which a broker does not send, is ignored.
func (w *topicsWatch) applyDiff(d *pb.ScalableTopicsDiff) {
	if !w.hasSnapshot {
		w.log.WithField("watchID", w.watchID).Warn("Ignoring a scalable-topics diff before the first snapshot")
		return
	}
	before := maps.Clone(w.topics)
	for _, t := range d.GetRemoved() {
		delete(w.topics, t)
	}
	for _, t := range d.GetAdded() {
		w.topics[t] = struct{}{}
	}
	if !maps.Equal(before, w.topics) {
		w.onTopics(w.set())
	}
}

// set returns the set, sorted.
func (w *topicsWatch) set() []string { return slices.Sorted(maps.Keys(w.topics)) }

// retryOrFail handles a failed attach or a lost session: before the first snapshot it fails start
// with err; afterwards it logs err and schedules a re-attach with backoff.
func (w *topicsWatch) retryOrFail(err error) {
	if !w.hasSnapshot {
		w.failStart(err)
		return
	}
	delay := w.backoff.next()
	w.log.WithError(err).WithField("delay", delay).Warn("Scalable-topics watch lost, reconnecting")
	w.retry = time.NewTimer(delay)
}

// failStart fails start with err and stops the event goroutine.
func (w *topicsWatch) failStart(err error) {
	w.completeStart(nil, err)
	w.closeOnce.Do(func() { close(w.closing) })
}

func (w *topicsWatch) completeStart(topics []string, err error) {
	w.initOnce.Do(func() {
		w.initSet, w.initErr = topics, err
		close(w.initDone)
	})
}

// detach unregisters the session, if any.
func (w *topicsWatch) detach() {
	if w.cnx != nil {
		w.cnx.UnregisterScalableSession(internal.ScalableSessionTopicsWatch, w.watchID)
	}
	w.cnx, w.watchID, w.unconfirmed = nil, 0, nil
}

// shutdown runs as the event goroutine exits: it closes the registered session, if any, and fails
// start if it is still waiting.
func (w *topicsWatch) shutdown() {
	if w.retry != nil {
		w.retry.Stop()
	}
	if cnx, id := w.cnx, w.watchID; cnx != nil {
		w.detach()
		if err := w.deps.rpc.RequestOnCnxNoWait(context.Background(), cnx,
			pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE,
			&pb.CommandWatchScalableTopicsClose{WatchId: proto.Uint64(id)}); err != nil {
			w.log.WithError(err).Debug("Failed to send the scalable-topics watch close")
		}
	}
	w.completeStart(nil, newError(CategoryAlreadyClosed, "the scalable-topics watch was closed", nil))
}
