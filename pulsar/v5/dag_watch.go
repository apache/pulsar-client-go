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
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// nextDagWatchSessionID allocates the client-assigned ids of DAG-watch sessions. The first
// id is 1.
var nextDagWatchSessionID atomic.Uint64

// dagWatchDeps are the v4 client internals a DAG watch uses.
type dagWatchDeps struct {
	lookup internal.LookupService
	pool   internal.ConnectionPool
	rpc    internal.RPCClient
	logger log.Logger
}

func depsFrom(c *Client) dagWatchDeps {
	return dagWatchDeps{
		lookup: c.internals.LookupService,
		pool:   c.internals.CnxPool,
		rpc:    c.internals.RPCClient,
		logger: c.internals.Logger,
	}
}

// dagWatch resolves a scalable topic and keeps its segment layout current through a DAG-watch
// session (wire protocol §4). One event goroutine owns the session: it handles the broker's
// updates in arrival order, applies a layout only if its epoch is greater than the last
// applied one, and re-establishes the session with backoff when the connection closes or an
// update reports an error.
type dagWatch struct {
	deps            dagWatchDeps
	topic           string
	createIfMissing bool
	onLayout        func(*segmentLayout)
	log             log.Logger

	layout atomic.Pointer[segmentLayout] // the last applied layout

	mu     sync.Mutex
	events []dagWatchEvent // guarded by mu
	wake   chan struct{}   // capacity 1: events are queued
	// cnx is the connection of the registered session, nil if none. The event goroutine writes
	// it under mu and may read it without.
	cnx internal.Connection

	dialed chan dialResult // capacity 1: the result of the dial in flight

	initOnce sync.Once
	initDone chan struct{} // closed once start's outcome is known
	initErr  error         // written before initDone is closed

	running   atomic.Bool
	closeOnce sync.Once
	closing   chan struct{} // closed to stop the event goroutine
	done      chan struct{} // closed when the event goroutine has exited

	// Owned by the event goroutine.
	sessionID uint64 // the registered session, 0 if none
	backoff   *backoff
	retry     *time.Timer // the pending reconnect, if any
}

// dagWatchEvent is a command for, or the connection close (cmd == nil) of, the session
// registered under sessionID.
type dagWatchEvent struct {
	sessionID uint64
	cmd       *pb.BaseCommand
}

type dialResult struct {
	cnx internal.Connection
	err error
}

// dagWatchSession is the handler registered for one session. Every connect registers a new
// session under a new id, so the event goroutine can drop the events of a superseded session,
// which a connection may deliver after the session was unregistered.
type dagWatchSession struct {
	w  *dagWatch
	id uint64
}

var _ internal.ScalableSessionHandler = (*dagWatchSession)(nil)

func (s *dagWatchSession) HandleScalableCommand(cmd *pb.BaseCommand) {
	s.w.post(dagWatchEvent{sessionID: s.id, cmd: cmd})
}

func (s *dagWatchSession) ScalableSessionClosed() {
	s.w.post(dagWatchEvent{sessionID: s.id})
}

func newDagWatch(d dagWatchDeps, topic string, createIfMissing bool, onLayout func(*segmentLayout)) *dagWatch {
	return &dagWatch{
		deps:            d,
		topic:           topic,
		createIfMissing: createIfMissing,
		onLayout:        onLayout,
		log:             d.logger.SubLogger(log.Fields{"topic": topic}),
		wake:            make(chan struct{}, 1),
		dialed:          make(chan dialResult, 1),
		initDone:        make(chan struct{}),
		closing:         make(chan struct{}),
		done:            make(chan struct{}),
		backoff:         newBackoff(100*time.Millisecond, 30*time.Second),
	}
}

// start opens the session and waits for the broker's first update. It then returns the
// current layout, or the error that failed the session, in which case the watch is closed.
// Each layout applied after the initial one is passed to onLayout on the event goroutine,
// possibly before start returns. start must be called once.
func (w *dagWatch) start(ctx context.Context) (*segmentLayout, error) {
	w.running.Store(true)
	go w.run()
	select {
	case <-w.initDone:
	case <-ctx.Done():
		w.close()
		return nil, ctx.Err()
	}
	if w.initErr != nil {
		w.close()
		return nil, w.initErr
	}
	return w.layout.Load(), nil
}

// connection returns the connection of the registered session, or nil if there is none.
func (w *dagWatch) connection() internal.Connection {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.cnx
}

// current returns the last applied layout, or nil before the initial one.
func (w *dagWatch) current() *segmentLayout {
	return w.layout.Load()
}

// resolvedTopic returns the canonical topic:// name the broker resolved, or the topic as
// given until the initial layout arrives.
func (w *dagWatch) resolvedTopic() string {
	if l := w.layout.Load(); l != nil {
		return l.topic
	}
	return w.topic
}

// close stops the event goroutine, unregisters the session and sends
// CommandScalableTopicClose without waiting for the broker. It is idempotent. It returns once
// the event goroutine has exited, so onLayout is not called after close returns; close must
// therefore not be called from onLayout, nor while holding a lock that onLayout takes.
func (w *dagWatch) close() {
	w.closeOnce.Do(func() { close(w.closing) })
	if w.running.Load() {
		<-w.done
	}
}

// post queues an event for the event goroutine. It runs on a connection's goroutines, so it
// never blocks.
func (w *dagWatch) post(ev dagWatchEvent) {
	w.mu.Lock()
	w.events = append(w.events, ev)
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *dagWatch) takeEvents() []dagWatchEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	evs := w.events
	w.events = nil
	return evs
}

func (w *dagWatch) isClosing() bool {
	select {
	case <-w.closing:
		return true
	default:
		return false
	}
}

func (w *dagWatch) run() {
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
		case <-w.wake:
			for _, ev := range w.takeEvents() {
				if w.isClosing() {
					break
				}
				w.handle(ev)
			}
		}
	}
}

// dial looks up the topic and takes a pooled connection on its own goroutine, because
// neither call takes a context: the event goroutine stays free to handle close.
func (w *dagWatch) dial() {
	go func() {
		r, err := w.deps.lookup.Lookup(w.topic)
		if err != nil {
			w.dialed <- dialResult{err: err}
			return
		}
		cnx, err := w.deps.pool.GetConnection(r.LogicalAddr, r.PhysicalAddr, w.deps.pool.GenerateRoundRobinIndex())
		w.dialed <- dialResult{cnx: cnx, err: err}
	}()
}

// attach registers a new session on the dialed connection and sends the lookup. A broker
// without scalable-topic support gets neither.
func (w *dagWatch) attach(r dialResult) {
	if r.err != nil {
		w.retryOrFail(fromV4Error(r.err))
		return
	}
	if !r.cnx.SupportsScalableTopics() {
		w.retryOrFail(newError(CategoryNotSupported, "the broker does not support scalable topics", nil))
		return
	}
	id := nextDagWatchSessionID.Add(1)
	if err := r.cnx.RegisterScalableSession(internal.ScalableSessionDagWatch, id,
		&dagWatchSession{w: w, id: id}); err != nil {
		w.retryOrFail(newError(CategoryNotConnected, "cannot register the DAG-watch session", err))
		return
	}
	w.mu.Lock()
	w.cnx, w.sessionID = r.cnx, id
	w.mu.Unlock()
	err := w.deps.rpc.RequestOnCnxNoWait(context.Background(), r.cnx, pb.BaseCommand_SCALABLE_TOPIC_LOOKUP,
		&pb.CommandScalableTopicLookup{
			SessionId:       proto.Uint64(id),
			Topic:           proto.String(w.topic),
			CreateIfMissing: proto.Bool(w.createIfMissing),
		})
	if err != nil {
		w.detach()
		w.retryOrFail(newError(CategoryNotConnected, "cannot send the scalable topic lookup", err))
	}
}

// handle handles an event of the registered session and drops the events of any other.
func (w *dagWatch) handle(ev dagWatchEvent) {
	if ev.sessionID != w.sessionID {
		w.log.WithField("sessionID", ev.sessionID).Debug("Dropping an event of a superseded DAG-watch session")
		return
	}
	if ev.cmd == nil {
		w.detach()
		w.retryOrFail(newError(CategoryNotConnected, "the connection closed", nil))
		return
	}
	// A connection dispatches a command to a session only when its ScalableTopicUpdate carries
	// the session id, so upd is never nil.
	upd := ev.cmd.GetScalableTopicUpdate()
	if upd.Error != nil {
		w.detach()
		w.retryOrFail(fromServerError(upd.GetError(), upd.GetMessage()))
		return
	}
	w.apply(upd)
}

// apply applies a successful update. The first completes start; a later one replaces the
// layout only if its epoch is greater than the last applied one.
func (w *dagWatch) apply(upd *pb.CommandScalableTopicUpdate) {
	topic := upd.GetResolvedTopicName()
	if topic == "" {
		topic = w.resolvedTopic()
	}
	l, err := newSegmentLayout(topic, upd.GetDag())
	if err != nil {
		if w.layout.Load() == nil {
			w.failStart(err)
		} else {
			w.log.WithError(err).Warn("Ignoring an invalid scalable topic layout")
		}
		return
	}
	// The session is live, whether or not the layout is newer.
	w.backoff.reset()
	cur := w.layout.Load()
	if cur != nil && l.epoch <= cur.epoch {
		w.log.WithField("epoch", l.epoch).Debug("Ignoring a stale scalable topic layout")
		return
	}
	w.layout.Store(l)
	w.log.WithFields(log.Fields{"sessionID": w.sessionID, "epoch": l.epoch, "activeSegments": len(l.active)}).
		Info("Applied the scalable topic layout")
	if cur == nil {
		w.completeStart(nil)
	} else if w.onLayout != nil {
		w.onLayout(l)
	}
}

// retryOrFail handles a failed connect or a lost session: before the initial layout it fails
// start with err; afterwards it schedules a reconnect with backoff.
func (w *dagWatch) retryOrFail(err error) {
	if w.layout.Load() == nil {
		w.failStart(err)
		return
	}
	delay := w.backoff.next()
	w.log.WithError(err).WithField("delay", delay).Warn("DAG-watch session lost, reconnecting")
	w.retry = time.NewTimer(delay)
}

// failStart fails start with err and stops the event goroutine.
func (w *dagWatch) failStart(err error) {
	w.completeStart(err)
	w.closeOnce.Do(func() { close(w.closing) })
}

func (w *dagWatch) completeStart(err error) {
	w.initOnce.Do(func() {
		w.initErr = err
		close(w.initDone)
	})
}

// detach unregisters the session, if any.
func (w *dagWatch) detach() {
	if w.cnx != nil {
		w.cnx.UnregisterScalableSession(internal.ScalableSessionDagWatch, w.sessionID)
	}
	w.mu.Lock()
	w.cnx, w.sessionID = nil, 0
	w.mu.Unlock()
}

// shutdown runs as the event goroutine exits: it closes the registered session, if any, and
// fails start if it is still waiting.
func (w *dagWatch) shutdown() {
	if w.retry != nil {
		w.retry.Stop()
	}
	if cnx, id := w.cnx, w.sessionID; cnx != nil {
		w.detach()
		if err := w.deps.rpc.RequestOnCnxNoWait(context.Background(), cnx, pb.BaseCommand_SCALABLE_TOPIC_CLOSE,
			&pb.CommandScalableTopicClose{SessionId: proto.Uint64(id)}); err != nil {
			w.log.WithError(err).Debug("Failed to send the scalable topic close")
		}
	}
	w.completeStart(newError(CategoryAlreadyClosed, "the DAG watch was closed", nil))
}
