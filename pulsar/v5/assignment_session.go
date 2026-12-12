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
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// controllerTarget is where a session sends its subscribe.
type controllerTarget struct {
	topic string              // the resolved topic:// name
	cnx   internal.Connection // where the subscribe is sent
}

// assignmentSession is the controller session of a stream consumer (client behavior §8). It
// finds the topic's controller, registers the consumer with CommandScalableTopicSubscribe, and
// passes each assignment the controller sends to onAssignment.
//
// One event goroutine owns the session. It handles the subscribe responses, the pushed
// assignments, the connection closes and its timers in the order they are posted, so responses
// and pushes are handled in the order the connection received them. Each attempt to register
// has its own number, and the events of a superseded attempt are dropped. Before the initial
// assignment any failure fails start; afterwards a lost registration is re-established with
// backoff.
type assignmentSession struct {
	locate func(ctx context.Context) (controllerTarget, error) // locateController; tests replace it

	client       *Client
	topic        string
	subscription string
	consumerName string
	consumerType pb.ScalableConsumerType // how the session registers: STREAM or CHECKPOINT
	consumerID   uint64                  // fixed for the session
	onAssignment func(*assignment)
	timeout      time.Duration // bounds each locate and each wait for a subscribe response
	log          log.Logger
	// createIfMissing is whether the lookups of locate create the topic if it does not exist. It is
	// false only for the child of a namespace consumer, whose topic, once deleted, stays deleted,
	// also when the session registers again. It is set before start.
	createIfMissing bool

	mu     sync.Mutex
	events []sessionEvent // guarded by mu
	wake   chan struct{}  // capacity 1: events are queued
	// cnx is the connection of the registered session, nil if none. The event goroutine writes
	// it under mu.
	cnx internal.Connection

	ctx      context.Context // ends when the session closes, which ends a locate in flight
	cancel   context.CancelFunc
	locating sync.WaitGroup // the locate goroutine, if one runs

	initOnce  sync.Once
	initDone  chan struct{} // closed once start's outcome is known
	initTopic string        // written before initDone is closed
	initial   *assignment   // written before initDone is closed
	initErr   error         // written before initDone is closed

	running   atomic.Bool
	closeOnce sync.Once
	closing   chan struct{} // closed to stop the event goroutine
	done      chan struct{} // closed when the event goroutine has exited

	// Owned by the event goroutine.
	attempt   uint64 // the current attempt; the events of any other are dropped
	phase     sessionPhase
	started   bool             // the initial assignment arrived
	target    controllerTarget // where the current attempt subscribes, once located
	requestID uint64           // of the current attempt's subscribe
	// unsubscribeCnx is the connection the last subscribe was sent on, nil if none or if it
	// closed. Close sends the unsubscribe there, even after a failed subscribe, which the
	// broker may still have registered.
	unsubscribeCnx internal.Connection
	current        *assignment // the last applied assignment
	backoff        *backoff
	timer          *time.Timer // the current attempt's reconnect delay or response timeout
}

// sessionPhase is the step the current attempt has reached.
type sessionPhase int

const (
	phaseIdle        sessionPhase = iota // no attempt is under way
	phaseWaiting                         // waiting out the reconnect delay
	phaseLocating                        // locate is running
	phaseSubscribing                     // registered, the subscribe awaits its response
	phaseRegistered                      // the subscribe succeeded
)

type sessionEventKind int

const (
	eventRetry      sessionEventKind = iota // the reconnect delay elapsed
	eventLocated                            // locate returned target or err
	eventTimeout                            // the subscribe got no response in time
	eventResponse                           // the subscribe's callback ran with cmd or err
	eventPush                               // the controller pushed cmd
	eventConnClosed                         // the connection of the registration closed
)

// sessionEvent is an event of the attempt numbered attempt.
type sessionEvent struct {
	attempt uint64
	kind    sessionEventKind
	target  controllerTarget
	cmd     *pb.BaseCommand
	err     error
}

// assignmentHandler is the handler an attempt registers on its connection, tagged with the
// attempt, since a connection may deliver to it after it was unregistered.
type assignmentHandler struct {
	s       *assignmentSession
	attempt uint64
}

var _ internal.ScalableSessionHandler = (*assignmentHandler)(nil)

func (h *assignmentHandler) HandleScalableCommand(cmd *pb.BaseCommand) {
	h.s.post(sessionEvent{attempt: h.attempt, kind: eventPush, cmd: cmd})
}

func (h *assignmentHandler) ScalableSessionClosed() {
	h.s.post(sessionEvent{attempt: h.attempt, kind: eventConnClosed})
}

func newAssignmentSession(c *Client, topic, subscription, consumerName string,
	consumerType pb.ScalableConsumerType, onAssignment func(*assignment)) *assignmentSession {
	consumerID := c.internals.RPCClient.NewConsumerID()
	ctx, cancel := context.WithCancel(context.Background())
	s := &assignmentSession{
		client:       c,
		topic:        topic,
		subscription: subscription,
		consumerName: consumerName,
		consumerType: consumerType,
		consumerID:   consumerID,
		onAssignment: onAssignment,
		timeout:      c.internals.OperationTimeout,
		log: c.internals.Logger.SubLogger(log.Fields{
			"topic":        topic,
			"subscription": subscription,
			"consumerName": consumerName,
			"consumerID":   consumerID,
		}),
		wake:     make(chan struct{}, 1),
		ctx:      ctx,
		cancel:   cancel,
		initDone: make(chan struct{}),
		closing:  make(chan struct{}),
		done:     make(chan struct{}),
		backoff:  newBackoff(100*time.Millisecond, 30*time.Second),

		createIfMissing: true,
	}
	s.locate = s.locateController
	return s
}

// locateController resolves the topic with a short-lived DAG watch and returns where to send
// the subscribe: the controller's connection, or the watch's connection when the layout has no
// controller URL or the watch runs through a proxy, since any broker forwards the subscribe to
// the controller. ctx and the operation timeout bound it; the expiry of the timeout is reported
// as ErrTimeout.
func (s *assignmentSession) locateController(ctx context.Context) (controllerTarget, error) {
	boundedCtx := ctx
	if s.timeout > 0 {
		var cancel context.CancelFunc
		boundedCtx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}
	target, err := s.locateWithin(boundedCtx)
	if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return controllerTarget{}, newError(CategoryTimeout, "timed out locating the controller of topic "+s.topic, err)
	}
	return target, err
}

// locateWithin is locateController, bounded by ctx alone.
func (s *assignmentSession) locateWithin(ctx context.Context) (controllerTarget, error) {
	w := newDagWatch(depsFrom(s.client), s.topic, s.createIfMissing, nil)
	defer w.close()
	l, err := w.start(ctx)
	if err != nil {
		return controllerTarget{}, err
	}
	watchCnx := w.connection()
	if watchCnx == nil {
		return controllerTarget{}, newError(CategoryNotConnected, "the DAG-watch session was lost", nil)
	}
	u := l.controllerURL
	if s.client.internals.TLSEnabled {
		u = l.controllerURLTLS
	}
	if u == "" || watchCnx.IsProxied() {
		return controllerTarget{topic: l.topic, cnx: watchCnx}, nil
	}
	addr, err := url.Parse(u)
	if err != nil {
		return controllerTarget{}, newError(CategoryNotConnected, "invalid controller URL "+u, err)
	}
	cnx, err := s.connect(ctx, addr)
	if err != nil {
		return controllerTarget{}, err
	}
	return controllerTarget{topic: l.topic, cnx: cnx}, nil
}

// connect takes a pooled connection to addr. GetConnection takes no context, so it runs on its
// own goroutine, and connect gives up on it when ctx ends; a connection it hands out after that
// stays in the pool.
func (s *assignmentSession) connect(ctx context.Context, addr *url.URL) (internal.Connection, error) {
	type result struct {
		cnx internal.Connection
		err error
	}
	pool := s.client.internals.CnxPool
	ch := make(chan result, 1)
	go func() {
		cnx, err := pool.GetConnection(addr, addr, pool.GenerateRoundRobinIndex())
		ch <- result{cnx: cnx, err: err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, fromV4Error(r.err)
		}
		return r.cnx, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// start registers the consumer and waits for the initial assignment. It returns the resolved
// topic name and the initial assignment, which onAssignment also gets. If the session fails
// first, start returns the error; if ctx ends first, it returns ctx's error. In both cases the
// session closes itself, after a subscribe in flight has settled, and close still has to be
// called to wait for that. start must be called once.
func (s *assignmentSession) start(ctx context.Context) (topic string, initial *assignment, err error) {
	s.running.Store(true)
	go s.run()
	select {
	case <-s.initDone:
	case <-ctx.Done():
		s.signalClose()
		return "", nil, ctx.Err()
	}
	if s.initErr != nil {
		return "", nil, s.initErr
	}
	return s.initTopic, s.initial, nil
}

// connection returns the controller connection of the registered session, or nil if there is
// none.
func (s *assignmentSession) connection() internal.Connection {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cnx
}

// close stops the session: it ends a locate in flight, waits for a subscribe in flight to
// settle, which takes at most the operation timeout, unregisters the session, and sends
// CommandScalableTopicUnsubscribe, whose reply it waits for, also up to the operation timeout. It
// never fails and is idempotent. It returns once the event goroutine and the locate goroutine have
// exited, so onAssignment is not called after close returns; close must therefore not be called
// from onAssignment.
func (s *assignmentSession) close() {
	s.signalClose()
	if s.running.Load() {
		<-s.done
	}
}

func (s *assignmentSession) signalClose() {
	s.closeOnce.Do(func() {
		close(s.closing)
		s.cancel()
	})
}

func (s *assignmentSession) isClosing() bool {
	select {
	case <-s.closing:
		return true
	default:
		return false
	}
}

// post queues an event for the event goroutine. It runs on connection and timer goroutines, so
// it never blocks.
func (s *assignmentSession) post(ev sessionEvent) {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *assignmentSession) takeEvents() []sessionEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	evs := s.events
	s.events = nil
	return evs
}

func (s *assignmentSession) setConnection(cnx internal.Connection) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cnx = cnx
}

func (s *assignmentSession) run() {
	defer close(s.done)
	defer s.shutdown()
	s.attempt = 1
	s.beginLocate()
	for {
		closing := s.closing
		if s.isClosing() {
			if s.phase != phaseSubscribing {
				return
			}
			// Wait for the subscribe in flight to settle, so the unsubscribe follows it.
			closing = nil
		}
		select {
		case <-closing:
		case <-s.wake:
			for _, ev := range s.takeEvents() {
				s.handle(ev)
			}
		}
	}
}

// handle handles an event of the current attempt and drops the events of any other.
func (s *assignmentSession) handle(ev sessionEvent) {
	if ev.attempt != s.attempt {
		s.log.WithField("attempt", ev.attempt).Debug("Dropping an event of a superseded controller session attempt")
		return
	}
	if s.isClosing() && s.phase != phaseSubscribing {
		return
	}
	switch {
	case ev.kind == eventRetry && s.phase == phaseWaiting:
		s.beginLocate()
	case ev.kind == eventLocated && s.phase == phaseLocating:
		s.subscribe(ev.target, ev.err)
	case ev.kind == eventTimeout && s.phase == phaseSubscribing:
		s.fail(newError(CategoryTimeout, "no response to the scalable topic subscribe within "+s.timeout.String(), nil))
		// The request is no longer awaited; drop it from the connection.
		s.target.cnx.CloseRequest(s.requestID, internal.ErrRequestTimeOut)
	case ev.kind == eventResponse && s.phase == phaseSubscribing:
		s.handleResponse(ev.cmd, ev.err)
	case ev.kind == eventPush && (s.phase == phaseSubscribing || s.phase == phaseRegistered):
		s.apply(newAssignment(ev.cmd.GetScalableTopicAssignmentUpdate().GetAssignment()))
	case ev.kind == eventConnClosed && (s.phase == phaseSubscribing || s.phase == phaseRegistered):
		s.unsubscribeCnx = nil
		s.fail(newError(CategoryNotConnected, "the controller connection closed", nil))
	}
}

// beginLocate runs locate for the current attempt on its own goroutine, since it blocks.
func (s *assignmentSession) beginLocate() {
	s.phase = phaseLocating
	attempt := s.attempt
	s.locating.Add(1)
	go func() {
		defer s.locating.Done()
		target, err := s.locate(s.ctx)
		s.post(sessionEvent{attempt: attempt, kind: eventLocated, target: target, err: err})
	}()
}

// subscribe registers the current attempt on the located connection and sends the subscribe.
func (s *assignmentSession) subscribe(target controllerTarget, err error) {
	if err != nil {
		s.fail(fromV4Error(err))
		return
	}
	if !target.cnx.SupportsScalableTopics() {
		s.fail(newError(CategoryNotSupported, "the broker does not support scalable topics", nil))
		return
	}
	attempt := s.attempt
	if err := target.cnx.RegisterScalableSession(internal.ScalableSessionAssignment, s.consumerID,
		&assignmentHandler{s: s, attempt: attempt}); err != nil {
		s.fail(newError(CategoryNotConnected, "cannot register the assignment session", err))
		return
	}
	s.phase = phaseSubscribing
	s.target = target
	s.setConnection(target.cnx)
	s.unsubscribeCnx = target.cnx
	s.requestID = s.client.internals.RPCClient.NewRequestID()
	if s.timeout > 0 { // 0 or less leaves the wait unbounded, as for locate
		s.timer = s.postAfter(s.timeout, eventTimeout)
	}
	target.cnx.SendRequest(context.Background(), s.requestID, &pb.BaseCommand{
		Type: pb.BaseCommand_SCALABLE_TOPIC_SUBSCRIBE.Enum(),
		ScalableTopicSubscribe: &pb.CommandScalableTopicSubscribe{
			RequestId:    proto.Uint64(s.requestID),
			Topic:        proto.String(target.topic),
			Subscription: proto.String(s.subscription),
			ConsumerName: proto.String(s.consumerName),
			ConsumerId:   proto.Uint64(s.consumerID),
			ConsumerType: s.consumerType.Enum(),
		},
	}, func(cmd *pb.BaseCommand, err error) {
		s.post(sessionEvent{attempt: attempt, kind: eventResponse, cmd: cmd, err: err})
	})
}

// handleResponse settles the current attempt's subscribe.
func (s *assignmentSession) handleResponse(cmd *pb.BaseCommand, err error) {
	s.stopTimer()
	if err != nil {
		s.fail(fromV4Error(err))
		return
	}
	resp := cmd.GetScalableTopicSubscribeResponse()
	switch {
	case resp == nil:
		s.fail(newError(CategoryUnknown, "unexpected response to the scalable topic subscribe: "+
			cmd.GetType().String(), nil))
		return
	case resp.Error != nil:
		s.fail(fromServerError(resp.GetError(), resp.GetMessage()))
		return
	}
	s.phase = phaseRegistered
	if s.isClosing() {
		return
	}
	s.backoff.reset()
	s.apply(newAssignment(resp.GetAssignment()))
	if s.started {
		s.log.Info("Re-registered with the controller")
		return
	}
	s.started = true
	s.completeStart(nil)
}

// apply passes a on unless it is older than the last applied assignment. An equal epoch
// replaces the assignment, since a rebalance keeps the layout epoch.
func (s *assignmentSession) apply(a *assignment) {
	if s.isClosing() {
		return
	}
	if s.current != nil && a.epoch < s.current.epoch {
		s.log.WithFields(log.Fields{"epoch": a.epoch, "currentEpoch": s.current.epoch}).
			Debug("Ignoring a stale stream consumer assignment")
		return
	}
	s.current = a
	s.log.WithFields(log.Fields{"epoch": a.epoch, "segments": len(a.segments)}).
		Info("Applied the stream consumer assignment")
	if s.onAssignment != nil {
		s.onAssignment(a)
	}
}

// fail ends the current attempt with err. Before the initial assignment it fails start;
// afterwards, unless the session is closing, it schedules the next attempt with backoff.
func (s *assignmentSession) fail(err error) {
	s.stopTimer()
	s.detach()
	s.phase = phaseIdle
	s.attempt++
	switch {
	case s.isClosing():
	case !s.started:
		s.completeStart(err)
		s.signalClose()
	default:
		delay := s.backoff.next()
		s.log.WithError(err).WithField("delay", delay).Warn("Controller session lost, re-registering")
		s.phase = phaseWaiting
		s.timer = s.postAfter(delay, eventRetry)
	}
}

// detach unregisters the current attempt's session, if it registered one.
func (s *assignmentSession) detach() {
	if s.phase == phaseSubscribing || s.phase == phaseRegistered {
		s.target.cnx.UnregisterScalableSession(internal.ScalableSessionAssignment, s.consumerID)
		s.setConnection(nil)
	}
}

// postAfter posts an event of kind for the current attempt after d.
func (s *assignmentSession) postAfter(d time.Duration, kind sessionEventKind) *time.Timer {
	attempt := s.attempt
	return time.AfterFunc(d, func() { s.post(sessionEvent{attempt: attempt, kind: kind}) })
}

func (s *assignmentSession) stopTimer() {
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

func (s *assignmentSession) completeStart(err error) {
	s.initOnce.Do(func() {
		if err == nil {
			s.initTopic, s.initial = s.target.topic, s.current
		}
		s.initErr = err
		close(s.initDone)
	})
}

// shutdown runs as the event goroutine exits, once the session is closing: it unregisters the
// session, unsubscribes, fails start if it is still waiting, and waits for a locate in flight to
// return.
func (s *assignmentSession) shutdown() {
	s.stopTimer()
	s.detach()
	s.phase = phaseIdle
	if cnx := s.unsubscribeCnx; cnx != nil {
		s.unsubscribe(cnx)
	}
	s.completeStart(newError(CategoryAlreadyClosed, "the controller session was closed", nil))
	// The session's ctx has ended, so a locate in flight returns promptly, giving up on a
	// GetConnection call that has not returned.
	s.locating.Wait()
}

// unsubscribe sends CommandScalableTopicUnsubscribe on cnx, so that the controller unregisters the
// consumer and reassigns its segments at once, and waits until the reply arrives, the send fails
// or cnx closes, or until the operation timeout elapses. It never fails: the controller releases
// a consumer that it did not unregister after its grace period.
func (s *assignmentSession) unsubscribe(cnx internal.Connection) {
	requestID := s.client.internals.RPCClient.NewRequestID()
	settled := make(chan error, 1)
	cnx.SendRequest(context.Background(), requestID, &pb.BaseCommand{
		Type: pb.BaseCommand_SCALABLE_TOPIC_UNSUBSCRIBE.Enum(),
		ScalableTopicUnsubscribe: &pb.CommandScalableTopicUnsubscribe{
			RequestId:  proto.Uint64(requestID),
			ConsumerId: proto.Uint64(s.consumerID),
		},
	}, func(_ *pb.BaseCommand, err error) {
		select {
		case settled <- err:
		default:
		}
	})
	var expired <-chan time.Time
	if s.timeout > 0 { // 0 or less leaves the wait unbounded, as for the subscribe
		timer := time.NewTimer(s.timeout)
		defer timer.Stop()
		expired = timer.C
	}
	var err error
	select {
	case err = <-settled:
	case <-expired:
		// The reply is no longer awaited; drop the request from the connection.
		cnx.CloseRequest(requestID, internal.ErrRequestTimeOut)
		err = newError(CategoryTimeout, "no response to the scalable topic unsubscribe within "+s.timeout.String(), nil)
	}
	if err != nil {
		s.log.WithError(err).Warn("The controller did not confirm the unsubscribe; " +
			"it reassigns the segments of the consumer after its grace period")
	}
}
