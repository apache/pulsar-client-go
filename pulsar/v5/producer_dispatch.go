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
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// The retry and timeout settings of a producer, as in Java's ScalableTopicProducer.
const (
	sendRetryMaxAttempts = 10
	sendRetryBackoffStep = 100 * time.Millisecond
	sendRetryMaxBackoff  = 500 * time.Millisecond
	defaultSendTimeout   = 30 * time.Second
)

// The backoff between the creations of a segment producer that fail in a way that can be retried.
const (
	createRetryInitial = 100 * time.Millisecond
	createRetryMax     = 30 * time.Second
)

// errSegmentNotActive fails a send whose segment is no longer active when the send is handed to
// the segment, so that no producer is created for it. It is a segment-gone error: the send is
// routed again on the new layout.
var errSegmentNotActive = errors.New("segment not found in active segments")

// errSegmentReleased is why the producer of a segment is closed when the producer releases the
// segment, to acquire it again in ascending segment id (see releaseFromLocked). The sends that the
// closed producer did not complete wait for the next producer of the segment.
var errSegmentReleased = errors.New("the producer of the segment was released, to acquire the segments again " +
	"in ascending segment id")

// retryDelay returns the delay before the retirement check number check of a segment that is gone.
func retryDelay(check int) time.Duration {
	return min(time.Duration(check)*sendRetryBackoffStep, sendRetryMaxBackoff)
}

// effectiveSendTimeout returns the send timeout of the option value t: 0 means the default, and a
// negative value disables the timeout, which is then 0.
func effectiveSendTimeout(t time.Duration) time.Duration {
	switch {
	case t == 0:
		return defaultSendTimeout
	case t < 0:
		return 0
	default:
		return t
	}
}

// segmentSender is the producer of one segment. pulsar.Producer satisfies it.
type segmentSender interface {
	SendAsync(ctx context.Context, m *pulsar.ProducerMessage, cb func(pulsar.MessageID, *pulsar.ProducerMessage, error))
	FlushWithCtx(ctx context.Context) error
	LastSequenceID() int64
	Close()
}

// createOptions is how the producer of a segment is created.
type createOptions struct {
	mode ProducerAccessMode // the access mode
	// lost, when set, is called when the producer created reconnects and must wait for exclusive
	// access again (see v5bridge.SegmentProducerOptions.ExclusiveAccessLost); it must not block.
	lost func()
	// recreated is set when the producer already had a producer of the segment, which may have
	// published messages: the new one does not take InitialSequenceID, so that v4 continues from
	// the last sequence id that the broker reports, and the broker, with deduplication, drops none
	// of its messages as duplicates of the earlier ones.
	recreated bool
}

// createFunc creates the producer of seg as o says. It gives up once ctx ends while the broker has
// not accepted the producer, as while it waits for exclusive access.
type createFunc func(ctx context.Context, seg segment, o createOptions) (segmentSender, error)

// dispatcherConfig holds the settings of a dispatcher.
type dispatcherConfig struct {
	maxAttempts int                           // 10
	retryDelay  func(check int) time.Duration // min(100ms*check, 500ms)
	sendTimeout time.Duration                 // effective value; 0 disables
	// closeTimeout bounds the wait for a segment producer to close; past it, the sends it did not
	// answer are retried or failed as if it had closed. 0 waits without a bound.
	closeTimeout time.Duration
	// accessMode is the producer's access mode. With an exclusive one, the segment producers are
	// created one at a time, in ascending segment id (see acquire), the producers of the segments
	// that a new layout makes active are created at once (a failure is logged and the next send
	// tries again), and the producer is fenced as a whole once a segment reports ProducerBusy.
	// With WaitForExclusive, the producer also releases the segments with larger ids before it
	// waits for a segment, and when a segment producer reconnects and must wait again (see
	// releaseFromLocked and accessLost).
	accessMode ProducerAccessMode
	log        log.Logger // nil discards the logs
	// createRetryInitial and createRetryMax bound the backoff between the creations of a segment
	// producer that fail in a way that can be retried; 0 means 100 ms and 30 s.
	createRetryInitial, createRetryMax time.Duration
}

// exclusive reports whether the producer has an exclusive access mode.
func (c dispatcherConfig) exclusive() bool { return c.accessMode != ProducerAccessModeShared }

// sendState is where a pending send is.
type sendState int

const (
	sendIdle     sendState = iota // not tracked: not submitted yet, being moved, or done
	sendQueued                    // in its segment's queue, waiting to be handed off
	sendInFlight                  // handed to its segment's producer, waiting for the callback
	sendParked                    // its segment is gone: waits to be routed again, in call order
	sendHeld                      // a new send whose key's segment is retiring, waiting in call order
)

// pendingSend is one message on its way to a segment. The fields after flush are guarded by the
// dispatcher's mu.
type pendingSend struct {
	order    uint64 // position in call order
	key      string // "" for a keyless message
	msg      *pulsar.ProducerMessage
	attempts int   // failures because the segment was gone
	lastErr  error // the last of them
	mem      *sendMemory
	done     func(id pulsar.MessageID, segmentID int64, err error)
	flush    bool // flush the segment producer once the message is handed to it, for Send

	state    sendState
	seg      *segState     // the segment it is queued, in flight or parked on
	handle   *senderHandle // the producer it is in flight on
	timer    *time.Timer   // the send timeout
	finished bool
}

// segState is the dispatcher's state of one segment: the sends routed to it, its producer and its
// retirement. It is guarded by the dispatcher's mu.
type segState struct {
	seg       segment
	queue     []*pendingSend // routed here and not handed off yet, in call order
	inFlight  int            // sends queued or handed off and not resolved
	parked    []*pendingSend // failed because the segment is gone, waiting to be routed again
	retiring  bool           // the segment is gone; the sends of its keys are held meanwhile
	retireErr error          // the failure that started the retirement
	retireGen uint64         // identifies the retirement that the pending check belongs to
	check     *time.Timer    // the next retirement check
	// terminal, once set, is the failure of every send routed to the segment: its producer was
	// fenced or its topic is gone, which is surfaced rather than retried. It lasts until a layout
	// drops the segment.
	terminal *Error
	sender   *senderHandle // the producer, nil until created and once dropped
	creation *creation     // the creation of the producer in progress, if any
	working  bool          // a worker goroutine hands the queue off
	// createBackoff paces the creations of the producer that the worker retries after a failure
	// that can be retried, and createErr is the last such failure; both are cleared by a creation
	// that succeeds.
	createBackoff *backoff
	createErr     error
	// blockedBy is the segment with a smaller id that lacked its producer when the last creation of
	// this one failed because of it (see failQueuedAboveLocked); its producer's creation wakes the
	// worker from its backoff (see kickBlockedLocked).
	blockedBy *segState
	kick      chan struct{} // capacity 1: wakes the worker from a creation backoff, or a drain
	// draining counts the producers of the segment that were released (see releaseFromLocked) and
	// have not answered or returned all their sends yet: until none is left, the worker hands
	// nothing off, since a returned send goes before the queued ones.
	draining int
}

func (x *segState) idle() bool { return x.inFlight == 0 && len(x.parked) == 0 && !x.retiring }

// senderHandle is a created segment producer. A call into it is an op; Close runs only once the
// handle is dropped and no op is in progress, because a v4 producer can panic when it is closed
// during a send or a flush. Dropping it ends ctx, which ends an op blocked in the producer. Its
// fields are guarded by the dispatcher's mu.
type senderHandle struct {
	sender     segmentSender
	ctx        context.Context
	cancel     context.CancelFunc
	ops        int
	dropped    bool
	dropErr    error                     // the failure its unresolved sends get once it is closed
	idle       chan struct{}             // closed once it is dropped and no op is in progress
	inFlight   map[*pendingSend]struct{} // sends handed off and not resolved
	flushing   bool                      // a flush after a synchronous send is in progress
	flushAgain bool                      // another one is due once it returns
	// abandoned holds the sends handed off that the dispatcher completed before the producer
	// answered them, as when they timed out. The producer may still hold and publish their
	// messages, without reserving any memory of its own, so they keep their memory until it answers
	// them, or until it is closed and its sends are reclaimed.
	abandoned map[*pendingSend]struct{}
	origin    *creation // the creation that created it, which identifies it to accessLost
	// released is set when it is dropped to release its segment (see releaseFromLocked): the sends
	// that it does not complete are queued again on the segment.
	released bool
}

// creationKind is why a segment producer is created.
type creationKind int

const (
	createForSends creationKind = iota // sends wait for it, and fail if it fails
	createEager                        // nobody waits for it; a failure is logged
	// createProbe creates the producer of a retiring segment again, to tell a segment whose
	// producer v4 closed because it was fenced or its topic deleted from one that was sealed.
	createProbe
	// createReacquire creates the producer of a segment again after the producer released it (see
	// releaseFromLocked). Nobody waits for it: a failure is logged, and the next send to the
	// segment tries again, as for createEager. Like a probe, it may give a retiring segment its
	// producer.
	createReacquire
)

// creation is a segment producer being created. Every send that waits for it shares its outcome.
// ready is closed once err is set.
type creation struct {
	kind  creationKind
	ready chan struct{}
	err   error
	// lost is set when the producer being created reports that it must wait for exclusive access
	// again before the creation returns (see accessLost).
	lost bool
}

// holdScope is a retiring segment and the layout it was active in, or nil when it is not known: a
// new send is held when its key routes to the segment in that layout, or always when it is nil.
type holdScope struct {
	segmentID int64
	layout    *segmentLayout
}

// flushWaiter is a flush that waits for the sends submitted before it.
type flushWaiter struct {
	before    uint64 // the sends with a smaller order are waited for
	remaining int
	done      chan struct{}
}

// completion is the outcome of a send, delivered outside the dispatcher's mu: it releases the
// send's memory, unless keepMem is set, calls done, and then, when d is set, settles the send with
// d.
type completion struct {
	s   *pendingSend
	id  pulsar.MessageID
	seg int64
	err error
	d   *dispatcher // the dispatcher that tracks s, or nil for a send it never tracked
	// keepMem leaves the memory of s reserved: s was completed while a segment producer has it, so
	// the producer's answer, or its close, releases the memory (see senderHandle.abandoned).
	keepMem bool
}

// deliver delivers cs in call order, so that the sends of a key complete in the order they were
// made, also when one operation fails several of them.
func deliver(cs []completion) {
	if len(cs) > 1 {
		slices.SortStableFunc(cs, func(a, b completion) int { return cmp.Compare(a.s.order, b.s.order) })
	}
	for _, c := range cs {
		if !c.keepMem {
			c.s.mem.release()
		}
		c.s.done(c.id, c.seg, c.err)
		if c.d != nil {
			c.d.settle(c.s)
		}
	}
}

// dispatcher routes the sends of a producer to the producers of its segments. It keeps per-key
// order across layout changes and retries the sends whose segment is gone (spec client-behavior
// §2–§4), following Java's ScalableTopicProducer: when a segment is gone, its failed sends are
// parked and the new sends of its keys are held, until the new layout is in and the segment has no
// send in flight; then the parked sends are routed again in call order, and then the held ones.
//
// A segment whose producer was fenced, or whose topic is gone, is not retried (spec error-model
// §3): its sends fail with ProducerBusy or NotFound. v4 closes such a producer on its own, and a
// later send then only learns that the producer is closed; that segment retires like a sealed one,
// and its first retirement check creates the producer again to tell them apart. A producer with an
// exclusive access mode that is fenced on one segment is fenced as a whole: all its sends fail
// with ProducerBusy, and it creates no segment producer any more, so that it never takes a segment
// back from the producer that fenced it.
//
// mu guards the whole state and is never held while calling into a segment producer or a done
// callback. Each segment with queued sends has a worker goroutine, the only caller of its
// producer's SendAsync, which creates the producer when needed and hands the queue off in order.
// A segment producer's SendAsync can block on v4's pending-message semaphore, which the
// acknowledgements read by the connection goroutines release, so it never runs on one: send
// callbacks, which v4 runs on a connection goroutine, only update the state and schedule work.
// Parked and held sends are routed again on a release goroutine, and routing only queues a send
// and wakes a worker.
type dispatcher struct {
	router *segmentRouter
	create createFunc
	cfg    dispatcherConfig
	log    log.Logger

	nextOrder atomic.Uint64
	closing   chan struct{}  // closed by close
	closers   sync.WaitGroup // goroutines closing dropped producers
	// createCtx is the ctx of the creations of segment producers, which close cancels: a creation
	// in progress then gives up, as one that waits for exclusive access.
	createCtx    context.Context
	cancelCreate context.CancelFunc

	mu     sync.Mutex
	closed bool
	// fenced, once set, is the ProducerBusy failure that fenced a producer with an exclusive access
	// mode: every send fails with it, and no segment producer is created any more.
	fenced           *Error
	layout           *segmentLayout
	segs             map[int64]*segState
	held             []*pendingSend // in call order
	holding          bool           // new sends of the keys of holdScopes are held
	holdScopes       []holdScope
	releaseScheduled bool
	outstanding      int    // sends submitted whose done callback has not returned
	flushBelow       uint64 // sends with a smaller order flush their producer after the handoff
	waiters          []*flushWaiter
	// droppedLastSeq is the largest LastSequenceID of the segment producers that were dropped,
	// recorded when each is dropped and again once it is closed, since a dropped producer can still
	// be acknowledged meanwhile; math.MinInt64 until one is dropped.
	droppedLastSeq int64
	// acquireQueue holds the creations of a producer with an exclusive access mode that wait for
	// their turn, and acquiring is set while a goroutine runs them (see acquire).
	acquireQueue []queuedCreation
	acquiring    bool
	// waitingFor is the segment whose creation acquire runs while that creation may wait for
	// exclusive access (WaitForExclusive), or nil: the sends queued meanwhile wait for it.
	waitingFor *segState
	// installed holds the ids of the segments that have had a producer: every later producer of one
	// of them is created as a recreation (see createOptions.recreated).
	installed map[int64]struct{}
}

// queuedCreation is a creation of the producer of x that waits in the acquire queue.
type queuedCreation struct {
	x *segState
	c *creation
}

// newDispatcher returns a dispatcher whose segment producers are created by create, with the
// access mode it is given. The ctx that create is given ends when the dispatcher closes: create
// then gives up on a creation in progress, as one that waits for exclusive access.
func newDispatcher(r *segmentRouter, create createFunc, cfg dispatcherConfig) *dispatcher {
	l := cfg.log
	if l == nil {
		l = log.DefaultNopLogger()
	}
	if cfg.createRetryInitial <= 0 {
		cfg.createRetryInitial = createRetryInitial
	}
	if cfg.createRetryMax <= 0 {
		cfg.createRetryMax = createRetryMax
	}
	createCtx, cancelCreate := context.WithCancel(context.Background())
	return &dispatcher{
		router:         r,
		create:         create,
		cfg:            cfg,
		log:            l,
		closing:        make(chan struct{}),
		createCtx:      createCtx,
		cancelCreate:   cancelCreate,
		segs:           make(map[int64]*segState),
		droppedLastSeq: math.MinInt64,
		installed:      make(map[int64]struct{}),
	}
}

// submit routes s on the current layout and queues it for its segment, holds it behind the parked
// sends of its key, or parks it on its retiring segment. s.done is then called once, with the v4
// id and the segment of the published message, or with an error that is a *Error or a context
// error. ctx bounds only the call: a send whose ctx has ended fails at once, as in v4.
func (d *dispatcher) submit(ctx context.Context, s *pendingSend) {
	if err := ctx.Err(); err != nil {
		deliver([]completion{{s: s, seg: noSegment, err: err}})
		return
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		deliver([]completion{{s: s, seg: noSegment, err: errProducerClosed}})
		return
	}
	// The order is taken under mu, so that it matches the order of the segment queues.
	s.order = d.nextOrder.Add(1) - 1
	d.outstanding++
	if d.cfg.sendTimeout > 0 {
		s.timer = time.AfterFunc(d.cfg.sendTimeout, func() { d.expire(s) })
	}
	out := d.dispatchLocked(s, false)
	d.mu.Unlock()
	deliver(out)
}

// dispatchLocked routes s on the current layout and queues it on its segment. A new send of a held
// key is held instead, a send routed to a retiring segment is parked there, and a send routed to a
// terminal segment fails; a released send, which is older than every held send, is never held.
func (d *dispatcher) dispatchLocked(s *pendingSend, released bool) []completion {
	if d.fenced != nil {
		return d.finishLocked(s, nil, noSegment, d.fenced)
	}
	if !released && d.holding && d.isHeldKeyLocked(s.key) {
		s.state = sendHeld
		d.held = append(d.held, s)
		return nil
	}
	if d.layout == nil {
		return d.finishLocked(s, nil, noSegment,
			newError(CategoryUnknown, "cannot route the message", errNoCoveringSegment))
	}
	id, err := d.router.route(s.key, d.layout)
	if err != nil {
		return d.finishLocked(s, nil, noSegment, newError(CategoryUnknown, "cannot route the message", err))
	}
	x := d.segLocked(id)
	if x.terminal != nil {
		return d.finishLocked(s, nil, x.seg.id, x.terminal)
	}
	if x.retiring {
		d.parkLocked(s, x)
		return nil
	}
	s.state, s.seg = sendQueued, x
	x.queue = append(x.queue, s)
	x.inFlight++
	if !x.working {
		x.working = true
		go d.work(x)
	}
	return nil
}

// isHeldKeyLocked reports whether a new send of key is held: whether a segment in holdScopes owns
// it. A keyless send has no order to keep and is never held.
func (d *dispatcher) isHeldKeyLocked(key string) bool {
	if key == "" {
		return false
	}
	for _, sc := range d.holdScopes {
		if sc.layout == nil {
			return true
		}
		// A layout that was applied covers every key; hold the send rather than risk its order
		// if it does not.
		if id, err := d.router.route(key, sc.layout); err != nil || id == sc.segmentID {
			return true
		}
	}
	return false
}

// segLocked returns the state of the active segment id, which it creates if needed. A segment of a
// fenced producer is terminal from the start.
func (d *dispatcher) segLocked(id int64) *segState {
	x, ok := d.segs[id]
	if !ok {
		seg, _ := d.layout.activeByID(id)
		x = &segState{seg: seg, terminal: d.fenced, kick: make(chan struct{}, 1)}
		d.segs[id] = x
	}
	return x
}

func (d *dispatcher) isActiveLocked(id int64) bool {
	if d.layout == nil {
		return false
	}
	_, ok := d.layout.activeByID(id)
	return ok
}

func (d *dispatcher) parkLocked(s *pendingSend, x *segState) {
	s.state, s.seg = sendParked, x
	x.parked = append(x.parked, s)
}

// work hands the queue of x off to its producer in order, creating the producer first if needed,
// and again after a backoff when a creation fails in a way that can be retried. It runs on its own
// goroutine while x has queued sends.
func (d *dispatcher) work(x *segState) {
	for {
		d.mu.Lock()
		if d.closed || len(x.queue) == 0 {
			x.working = false
			d.mu.Unlock()
			return
		}
		if x.terminal != nil || x.retiring || !d.isActiveLocked(x.seg.id) {
			// The segment is unusable or gone: nothing is handed to it, even to a producer that a
			// retirement check created again, until its parked sends are released.
			err := x.retireErr
			if err == nil {
				err = errSegmentNotActive
			}
			out := d.failQueueLocked(x, err)
			d.mu.Unlock()
			deliver(out)
			continue
		}
		h := x.sender
		if h == nil {
			c := d.ensureCreationLocked(x, createForSends)
			d.mu.Unlock()
			select {
			case <-c.ready:
				if isRetriableCreationError(c.err) {
					d.awaitCreationRetry(x)
				}
			case <-d.closing: // close fails the queued sends
			}
			continue
		}
		if x.draining > 0 {
			// A released producer of x may still return sends, which go before the queued ones.
			d.mu.Unlock()
			select {
			case <-x.kick:
			case <-d.closing:
			}
			continue
		}
		s := x.queue[0]
		x.queue[0] = nil
		x.queue = x.queue[1:]
		s.state, s.handle = sendInFlight, h
		h.inFlight[s] = struct{}{}
		h.ops++
		flush := s.flush || s.order < d.flushBelow
		d.mu.Unlock()

		h.sender.SendAsync(h.ctx, s.msg, d.callback(s, x, h))

		d.mu.Lock()
		if flush {
			d.flushAfterHandoffLocked(h)
		}
		d.endOpLocked(h)
		d.mu.Unlock()
	}
}

// awaitCreationRetry waits before the worker of x creates the producer of x again, after a
// creation failed in a way that can be retried. The wait ends after a backoff, when the dispatcher
// closes, or when x starts retiring or becomes terminal; it is skipped when the queued sends no
// longer need a new creation. Each queued send waits for at most its send timeout.
func (d *dispatcher) awaitCreationRetry(x *segState) {
	d.mu.Lock()
	// A kick from before is stale: what it signalled shows in the state checked below.
	select {
	case <-x.kick:
	default:
	}
	if d.closed || len(x.queue) == 0 || x.terminal != nil || x.retiring || x.sender != nil ||
		x.creation != nil || d.segs[x.seg.id] != x || !d.isActiveLocked(x.seg.id) {
		d.mu.Unlock()
		return
	}
	if b := x.blockedBy; b != nil && b.sender != nil {
		// The segment that blocked the creation got its producer before this backoff started.
		x.blockedBy = nil
		d.mu.Unlock()
		return
	}
	if x.createBackoff == nil {
		x.createBackoff = newBackoff(d.cfg.createRetryInitial, d.cfg.createRetryMax)
	}
	delay, err := x.createBackoff.next(), x.createErr
	d.mu.Unlock()
	d.log.WithError(err).WithField("segmentTopic", x.seg.attachTopic).WithField("delay", delay).
		Warn("Failed to create the producer of a segment: retrying after a backoff")
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-t.C:
	case <-x.kick:
	case <-d.closing:
	}
}

// callback returns the v4 callback of s, handed off on h, the producer of x. v4 runs it on a
// connection goroutine, or inside SendAsync when the send fails at once.
func (d *dispatcher) callback(s *pendingSend, x *segState,
	h *senderHandle) func(pulsar.MessageID, *pulsar.ProducerMessage, error) {
	return func(id pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
		d.mu.Lock()
		var out []completion
		if s.state != sendInFlight || s.handle != h {
			// Resolved already: it timed out, or it was retried when h was closed, which can be
			// before v4 reports why it closed h. A fenced or deleted segment still fails the sends
			// that wait for it. A send that was completed while h had it held its memory until now.
			_, abandoned := h.abandoned[s]
			delete(h.abandoned, s)
			if te, ok := terminalError(err); ok {
				out = d.terminalLocked(x, te)
			}
			d.mu.Unlock()
			if abandoned {
				s.mem.release()
			}
			deliver(out)
			return
		}
		delete(h.inFlight, s)
		x.inFlight--
		s.state, s.handle = sendIdle, nil
		switch {
		case err == nil:
			out = d.finishLocked(s, id, x.seg.id, nil)
		case h.released && isReleaseFailure(err):
			// h was closed to release x: s waits for the next producer of x.
			out = d.requeueLocked(s, x)
		case h.dropped && (errors.Is(err, context.Canceled) || errors.Is(err, pulsar.ErrContextExpired)):
			// Dropping h ended a handoff that was waiting in the producer: retry it as if the
			// segment were gone.
			out = d.failLocked(s, x, h.dropErr)
		default:
			if te, ok := terminalError(err); ok {
				out = d.terminalLocked(x, te)
			}
			out = append(out, d.failLocked(s, x, err)...)
		}
		if x.retiring {
			d.scheduleReleaseLocked()
		}
		d.mu.Unlock()
		deliver(out)
	}
}

// failQueueLocked fails the sends queued on x with err.
func (d *dispatcher) failQueueLocked(x *segState, err error) []completion {
	queue := x.queue
	x.queue = nil
	out := make([]completion, 0, len(queue))
	for _, s := range queue {
		x.inFlight--
		s.state = sendIdle
		out = append(out, d.failLocked(s, x, err)...)
	}
	if x.retiring {
		d.scheduleReleaseLocked()
	}
	return out
}

// requeueLocked queues s again on x, after the producer of x it was handed to was closed to release
// x (see releaseFromLocked). Once that producer has answered or returned all its sends, the queue
// of x is sorted back in call order, which puts s ahead of the sends queued since (see
// endDrainLocked). When x can no longer take sends, s fails as if x were gone.
func (d *dispatcher) requeueLocked(s *pendingSend, x *segState) []completion {
	if d.closed || x.terminal != nil || x.retiring || d.segs[x.seg.id] != x || !d.isActiveLocked(x.seg.id) {
		err := x.retireErr
		if err == nil {
			err = errSegmentNotActive
		}
		return d.failLocked(s, x, err)
	}
	s.state, s.seg = sendQueued, x
	x.queue = append(x.queue, s)
	x.inFlight++
	if !x.working {
		x.working = true
		go d.work(x)
	}
	return nil
}

// failLocked handles the failure err of s on x, which no longer tracks s. A terminal segment fails
// s with its terminal error. When err says the segment is gone, s is parked until the segment
// retires, unless it runs out of attempts, and the segment starts retiring; any other failure ends
// s.
func (d *dispatcher) failLocked(s *pendingSend, x *segState, err error) []completion {
	if x.terminal != nil {
		return d.finishLocked(s, nil, x.seg.id, x.terminal)
	}
	if !isSegmentGone(err) {
		return d.finishLocked(s, nil, x.seg.id, fromV4Error(err))
	}
	if d.closed {
		// No layout is coming.
		return d.finishLocked(s, nil, x.seg.id, errProducerClosed)
	}
	s.attempts++
	s.lastErr = err
	var scope *segmentLayout
	if d.isActiveLocked(x.seg.id) {
		scope = d.layout
	}
	d.startRetiringLocked(x, err, scope)
	if s.attempts >= d.cfg.maxAttempts {
		return d.finishLocked(s, nil, x.seg.id, fromV4Error(err))
	}
	d.parkLocked(s, x)
	return nil
}

// startRetiringLocked starts the retirement of x, which is gone because of err, unless it is
// retiring already: from now on the new sends of the keys x owns in scope are held, and its
// producer is dropped. While the layout keeps x active, retirement checks bound the wait for a new
// layout.
func (d *dispatcher) startRetiringLocked(x *segState, err error, scope *segmentLayout) {
	if x.retiring || x.terminal != nil {
		return
	}
	x.retiring, x.retireErr = true, err
	x.retireGen++
	notify(x.kick) // a worker backing off a creation fails its queue at once
	d.holdScopes = append(d.holdScopes, holdScope{segmentID: x.seg.id, layout: scope})
	if !d.holding {
		d.holding = true
		d.log.WithField("segmentID", x.seg.id).Debug("Segment retiring: holding the sends of its keys")
	}
	if d.isActiveLocked(x.seg.id) {
		d.scheduleCheckLocked(x, x.retireGen, 1)
	}
	d.dropSenderLocked(x, err)
}

// terminalLocked handles te, a failure of x that is surfaced rather than retried: a ProducerBusy
// failure fences a producer with an exclusive access mode as a whole, and any other one makes x
// terminal, unless x is gone already.
func (d *dispatcher) terminalLocked(x *segState, te *Error) []completion {
	switch {
	case d.closed:
		return nil
	case te.Category == CategoryProducerBusy && d.cfg.exclusive():
		return d.fenceLocked(te)
	case d.segs[x.seg.id] != x:
		return nil
	default:
		return d.terminateLocked(x, te)
	}
}

// fenceLocked fences the producer out of the topic because of te, a ProducerBusy failure of one of
// its segments: another producer took exclusive access, or holds it. Every segment becomes
// terminal, the held sends fail with te at once, as do the sends made from now on, and no segment
// producer is created any more: creating one could take a segment back from the producer that
// fenced this one. As with a fenced v4 producer, the application creates a new producer to try
// again.
func (d *dispatcher) fenceLocked(te *Error) []completion {
	if d.fenced != nil {
		return nil
	}
	d.fenced = te
	d.log.WithError(te).Warn("The producer was fenced: failing its sends")
	held := d.held
	d.held = nil
	out := make([]completion, 0, len(held))
	for _, s := range held {
		s.state = sendIdle
		out = append(out, d.finishLocked(s, nil, noSegment, te)...)
	}
	d.holding, d.holdScopes = false, nil
	for _, x := range d.segs {
		out = append(out, d.terminateLocked(x, te)...)
	}
	return out
}

// terminateLocked records that x is unusable for this producer because of te: its producer was
// fenced or its topic is gone. The sends waiting on x fail with te at once, and so do the sends
// routed to it from now on; x stops retiring, so that the sends held for its keys are released and
// fail too, and its producer is dropped.
func (d *dispatcher) terminateLocked(x *segState, te *Error) []completion {
	if x.terminal == nil {
		x.terminal = te
		notify(x.kick) // no worker backs off a creation for a terminal segment
		if d.fenced == nil {
			d.log.WithError(te).WithField("segmentID", x.seg.id).Warn("Failing the sends of a segment that is fenced or gone")
		}
	}
	waiting := slices.Concat(x.parked, x.queue)
	x.inFlight -= len(x.queue)
	x.parked, x.queue = nil, nil
	out := make([]completion, 0, len(waiting))
	for _, s := range waiting {
		s.state, s.seg = sendIdle, nil
		out = append(out, d.finishLocked(s, nil, x.seg.id, te)...)
	}
	if x.retiring {
		d.endRetirementLocked(x)
		d.scheduleReleaseLocked()
	}
	d.dropSenderLocked(x, te)
	return out
}

// endRetirementLocked ends the retirement of x. Its keys stay held until the hold clears.
func (d *dispatcher) endRetirementLocked(x *segState) {
	x.retiring, x.retireErr = false, nil
	if x.check != nil {
		x.check.Stop()
		x.check = nil
	}
}

func (d *dispatcher) scheduleCheckLocked(x *segState, gen uint64, check int) {
	x.check = time.AfterFunc(d.cfg.retryDelay(check), func() { d.checkRetirement(x, gen, check) })
}

// checkRetirement runs the retirement check number check of x while the layout keeps x active.
// When x retired because its producer was closed without saying why, the first check creates the
// producer again: v4 closes a producer on its own when it is fenced or its topic deleted, as well
// as when the segment is sealed. After the last check, once nothing is in flight on x, its parked
// sends fail with their last failure.
func (d *dispatcher) checkRetirement(x *segState, gen uint64, check int) {
	d.mu.Lock()
	if d.closed || d.segs[x.seg.id] != x || !x.retiring || x.retireGen != gen || !d.isActiveLocked(x.seg.id) {
		d.mu.Unlock()
		return
	}
	if check == 1 && x.sender == nil && x.creation == nil && isProducerClosed(x.retireErr) {
		d.ensureCreationLocked(x, createProbe)
	}
	if check < d.cfg.maxAttempts || x.inFlight > 0 {
		d.scheduleCheckLocked(x, gen, check+1)
		d.mu.Unlock()
		return
	}
	parked, retireErr := x.parked, x.retireErr
	x.parked = nil
	d.endRetirementLocked(x)
	var out []completion
	for _, s := range parked {
		s.state, s.seg = sendIdle, nil
		err := s.lastErr
		if err == nil {
			err = retireErr // parked on the retiring segment when it was submitted
		}
		out = append(out, d.finishLocked(s, nil, x.seg.id, fromV4Error(err))...)
	}
	d.scheduleReleaseLocked()
	d.mu.Unlock()
	deliver(out)
}

func (d *dispatcher) scheduleReleaseLocked() {
	if d.releaseScheduled || !d.holding || d.closed {
		return
	}
	d.releaseScheduled = true
	go d.release()
}

// release routes the parked sends of the segments that have retired again, in call order, and
// then, once no segment is retiring, the held sends (Java's releaseSends). A segment has retired
// once none of its sends is queued or in flight, and the layout has dropped it, none is parked, or
// a retirement check created its producer again.
func (d *dispatcher) release() {
	d.mu.Lock()
	d.releaseScheduled = false
	var out []completion
	for !d.closed && d.holding {
		var batch []*pendingSend
		retiring := false
		for id, x := range d.segs {
			if !x.retiring {
				continue
			}
			active := d.isActiveLocked(id)
			if x.inFlight > 0 || (active && len(x.parked) > 0 && x.sender == nil) {
				retiring = true
				continue
			}
			batch = append(batch, x.parked...)
			x.parked = nil
			d.endRetirementLocked(x)
			if !active {
				delete(d.segs, id)
			}
		}
		switch {
		case len(batch) > 0:
			// The sends of retired segments interleave after a merge: restore the call order.
			slices.SortFunc(batch, func(a, b *pendingSend) int { return cmp.Compare(a.order, b.order) })
		case retiring:
			d.mu.Unlock()
			deliver(out)
			return
		case len(d.held) == 0:
			d.holding, d.holdScopes = false, nil
			d.log.Debug("Retired segments done: no longer holding sends")
			d.mu.Unlock()
			deliver(out)
			return
		default:
			batch, d.held = d.held, nil
		}
		for _, s := range batch {
			s.state, s.seg = sendIdle, nil
			out = append(out, d.dispatchLocked(s, true)...)
		}
	}
	d.mu.Unlock()
	deliver(out)
}

// ensureCreationLocked returns the creation of the producer of x and starts one of kind if none is
// in progress. A fenced producer, or a terminal segment, creates nothing: the creation it returns
// has failed already. With an exclusive access mode, the creation waits for its turn in the
// acquire queue.
func (d *dispatcher) ensureCreationLocked(x *segState, kind creationKind) *creation {
	if x.creation != nil {
		return x.creation
	}
	c := &creation{kind: kind, ready: make(chan struct{})}
	if x.terminal != nil {
		c.err = x.terminal
		close(c.ready)
		return c
	}
	x.creation = c
	if !d.cfg.exclusive() {
		go d.runCreation(x, c)
		return c
	}
	d.acquireQueue = append(d.acquireQueue, queuedCreation{x: x, c: c})
	if !d.acquiring {
		d.acquiring = true
		go d.acquire()
	}
	return c
}

// acquire runs the creations in the acquire queue one at a time, the one of the segment with the
// smallest id first, until the queue is empty. A producer with an exclusive access mode thus
// acquires the segments in the order that every producer of the topic shares: while it waits for
// a segment, as with WaitForExclusive, it holds no segment with a larger id, so two producers
// cannot each hold a segment that the other waits for.
//
// With WaitForExclusive, a creation that may wait first releases the segments with a larger id that
// the producer holds (see releaseFromLocked), as when a segment with a smaller id lost its producer:
// they are acquired again after it. The reconnections of the segment producers keep the order too
// (see accessLost).
//
// To keep that so when a creation fails, a segment is never acquired while one with a smaller id
// lacks its producer (see missingLocked): the creations of the larger ids that are queued then fail
// as well, in a way that can be retried, and when one of them is queued again, the producer of the
// smaller id is created first. A probe, which never waits, is exempt. A creation whose turn comes
// after the dispatcher closed, or once its segment is no longer active or usable, fails without
// creating anything.
func (d *dispatcher) acquire() {
	for {
		d.mu.Lock()
		if len(d.acquireQueue) == 0 {
			d.acquiring = false
			d.mu.Unlock()
			return
		}
		next := 0
		for i, q := range d.acquireQueue {
			if q.x.seg.id < d.acquireQueue[next].x.seg.id {
				next = i
			}
		}
		q := d.acquireQueue[next]
		var err error
		switch {
		case d.closed:
			err = errProducerClosed
		case q.x.terminal != nil:
			err = q.x.terminal
		case d.segs[q.x.seg.id] != q.x || !d.isActiveLocked(q.x.seg.id):
			err = errSegmentNotActive
		}
		// A probe asks for plain exclusive access and never waits, so it is not ordered: the parked
		// sends of its segment can move to the producer it creates, whatever the segments with smaller
		// ids lack.
		probe := q.c.kind == createProbe
		var m *segState
		if !probe {
			m = d.missingBelowLocked(q.x.seg.id)
		}
		switch {
		case err != nil:
			d.acquireQueue = slices.Delete(d.acquireQueue, next, next+1)
			d.failCreationLocked(q, err)
			d.mu.Unlock()
			continue
		case m != nil:
			// The producer lacks the producer of a segment with a smaller id, whose creation failed:
			// create it first, and q after.
			c := &creation{kind: createEager, ready: make(chan struct{})}
			m.creation = c
			q = queuedCreation{x: m, c: c}
		default:
			d.acquireQueue = slices.Delete(d.acquireQueue, next, next+1)
		}
		if d.cfg.accessMode == ProducerAccessModeWaitForExclusive && !probe {
			// The creation may wait for exclusive access: it must not hold a segment with a larger id
			// meanwhile.
			d.releaseFromLocked(q.x.seg.id + 1)
			d.waitingFor = q.x
		}
		d.mu.Unlock()
		d.runCreation(q.x, q.c)
		d.mu.Lock()
		d.waitingFor = nil
		switch {
		case q.x.sender != nil:
			d.kickBlockedLocked(q.x)
		case !probe && d.missingLocked(q.x):
			d.failQueuedAboveLocked(q.x, q.c.err)
		}
		d.mu.Unlock()
	}
}

// missingLocked reports whether x is a segment of the current layout whose producer the producer
// needs and lacks, and is not creating: active, neither terminal nor retiring, and without a
// producer, as after a failed creation.
func (d *dispatcher) missingLocked(x *segState) bool {
	return !d.closed && d.segs[x.seg.id] == x && d.isActiveLocked(x.seg.id) && x.terminal == nil &&
		!x.retiring && x.sender == nil && x.creation == nil
}

// missingBelowLocked returns the missing segment (see missingLocked) with the smallest id below id,
// or nil.
func (d *dispatcher) missingBelowLocked(id int64) *segState {
	if d.layout == nil {
		return nil
	}
	var lowest *segState
	for _, seg := range d.layout.active {
		if seg.id >= id || (lowest != nil && seg.id > lowest.seg.id) {
			continue
		}
		if x := d.segLocked(seg.id); d.missingLocked(x) {
			lowest = x
		}
	}
	return lowest
}

// failQueuedAboveLocked fails the queued creations of the segments with an id larger than that of m,
// whose producer is missing (see missingLocked) because its creation failed with cause, in a way
// that can be retried: a send waiting for one of them retries it after a backoff. The creations
// fail with an error that has no cause, so that it can never look like a segment that is gone; the
// same error, wrapping cause, is recorded as the last creation failure of each of their segments,
// which the creation backoff logs, and which the timeout of a send that waits for it names.
func (d *dispatcher) failQueuedAboveLocked(m *segState, cause error) {
	msg := fmt.Sprintf("waiting for the producer of segment %d, which has a smaller id, to be created", m.seg.id)
	err, withCause := newError(CategoryUnknown, msg, nil), newError(CategoryUnknown, msg, cause)
	d.acquireQueue = slices.DeleteFunc(d.acquireQueue, func(q queuedCreation) bool {
		if q.x.seg.id <= m.seg.id {
			return false
		}
		q.x.createErr, q.x.blockedBy = withCause, m
		d.failCreationLocked(q, err)
		return true
	})
}

// kickBlockedLocked wakes the workers of the segments whose last creation failed because x lacked
// its producer, now that x has one: they create their producers at once, instead of after their
// creation backoff, which can last up to createRetryMax.
func (d *dispatcher) kickBlockedLocked(x *segState) {
	for _, y := range d.segs {
		if y.blockedBy == x {
			y.blockedBy = nil
			notify(y.kick)
		}
	}
}

// failCreationLocked fails the creation q, which has not started, with err.
func (d *dispatcher) failCreationLocked(q queuedCreation, err error) {
	if q.x.creation == q.c {
		q.x.creation = nil
	}
	q.c.err = err
	close(q.c.ready)
}

// creationMode returns the access mode a segment producer is created with. A probe of a producer
// with an exclusive access mode asks for plain exclusive access: it must find out whether another
// producer holds the segment without fencing it, which a new producer with fencing does, since it
// has no topic epoch.
func (d *dispatcher) creationMode(kind creationKind) ProducerAccessMode {
	if kind == createProbe && d.cfg.exclusive() {
		return ProducerAccessModeExclusive
	}
	return d.cfg.accessMode
}

// runCreation creates the producer of x and publishes the outcome in c. A producer of a segment
// that had one before is a recreation, which does not take InitialSequenceID (see createOptions).
// A creation that fails in a way that can be retried leaves the sends waiting for it, for the
// worker to create the producer again after a backoff; any other failed creation fails them.
// Either way the failed creation is forgotten, so that the next one tries again. A producer created
// after close, or for a segment that is no longer active or usable, is closed at once.
//
// A ProducerBusy failure fences a producer with an exclusive access mode: another producer holds
// the segment. Otherwise, a probe of a retiring segment that fails as fenced or gone makes the
// segment terminal, and any other probe failure leaves the segment waiting for a new layout. A
// probe that succeeds releases the parked sends onto the new producer.
func (d *dispatcher) runCreation(x *segState, c *creation) {
	o := createOptions{mode: d.creationMode(c.kind)}
	if o.mode == ProducerAccessModeWaitForExclusive {
		o.lost = func() { d.accessLost(x, c) }
	}
	// Only one creation of a segment runs at a time, and only a creation installs a producer.
	d.mu.Lock()
	_, o.recreated = d.installed[x.seg.id]
	d.mu.Unlock()
	sender, err := d.create(d.createCtx, x.seg, o)
	d.mu.Lock()
	if x.creation == c {
		x.creation = nil
	}
	var out []completion
	var discard segmentSender
	current := d.segs[x.seg.id] == x
	switch {
	case err != nil:
		c.err = err
		te, terminal := terminalError(err)
		switch {
		case d.closed:
		case terminal && te.Category == CategoryProducerBusy && d.cfg.exclusive():
			out = d.fenceLocked(te)
		case !current:
		case (c.kind == createProbe || c.kind == createReacquire) && x.retiring:
			if terminal {
				out = d.terminateLocked(x, te)
			}
		case isRetriableCreationError(err):
			// The queued sends wait: the worker of x creates the producer again after a backoff.
			x.createErr = err
		default:
			out = d.failQueueLocked(x, err)
		}
	case d.closed:
		c.err, discard = errProducerClosed, sender
	case x.terminal != nil:
		c.err, discard = x.terminal, sender
	case !current || !d.isActiveLocked(x.seg.id) || (x.retiring && c.kind != createProbe && c.kind != createReacquire):
		c.err, discard = errSegmentNotActive, sender
	default:
		ctx, cancel := context.WithCancel(context.Background())
		x.sender = &senderHandle{sender: sender, ctx: ctx, cancel: cancel, idle: make(chan struct{}),
			inFlight: make(map[*pendingSend]struct{}), abandoned: make(map[*pendingSend]struct{}), origin: c}
		d.installed[x.seg.id] = struct{}{}
		x.createBackoff, x.createErr, x.blockedBy = nil, nil, nil
		// The worker of x may back off a creation of its own that failed, as when this one was made
		// for a segment with a larger id: it hands its queue off at once.
		notify(x.kick)
		if x.retiring {
			d.scheduleReleaseLocked()
		}
		if c.lost {
			// The producer reported that it must wait for exclusive access again before it was
			// installed (see accessLost).
			d.releaseFromLocked(x.seg.id)
		}
	}
	closed := d.closed
	close(c.ready)
	d.mu.Unlock()
	if discard != nil {
		discard.Close()
	}
	deliver(out)
	if err != nil && !closed {
		switch c.kind {
		case createEager:
			d.log.WithError(err).WithField("segmentTopic", x.seg.attachTopic).
				Warn("Failed to create the producer of a new segment")
		case createReacquire:
			d.log.WithError(err).WithField("segmentTopic", x.seg.attachTopic).
				Warn("Failed to acquire a released segment again: the next send to it tries again")
		}
	}
}

// accessLost handles the report of the producer of x that c created, with WaitForExclusive: it
// reconnected and must wait for exclusive access to x again, as when another producer was granted x
// while it was disconnected. That wait would break the order of acquisition, since the producer
// would wait for x while it holds the segments with larger ids, and would hold x if it got it while
// waiting for a segment with a smaller id. So that producer is withdrawn: the producer releases x
// and the segments with larger ids that it holds, and acquires them again in ascending id (see
// releaseFromLocked). A report that comes before the producer is installed is handled once
// runCreation installs it; a report of a producer that is gone already is ignored. It never
// blocks, since it runs on the reconnection goroutine of the producer.
func (d *dispatcher) accessLost(x *segState, c *creation) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.fenced != nil || d.segs[x.seg.id] != x {
		return
	}
	if x.creation == c {
		c.lost = true
		return
	}
	if h := x.sender; h != nil && h.origin == c {
		d.log.WithField("segmentID", x.seg.id).Warn("The producer of a segment must wait for exclusive access " +
			"again: releasing the segments from it up, to acquire them again in ascending segment id")
		d.releaseFromLocked(x.seg.id)
	}
}

// releaseFromLocked releases the segments with an id of at least from that the producer holds, so
// that a WaitForExclusive producer does not keep waiting for a segment while it holds one with a
// larger id.
// Their producers are closed, which releases the segments on the broker, and withdraws a producer
// that waits for exclusive access; and they are created again, in ascending id, after the
// creations of the segments with smaller ids (see acquire). Meanwhile, the sends of those segments
// wait: those queued stay queued, those that a closed producer does not complete are queued again,
// in call order, and none is handed off until the closed producers have answered or returned all
// their sends. Each send waits for at most its send timeout.
func (d *dispatcher) releaseFromLocked(from int64) {
	var released []*segState
	for _, x := range d.segs {
		if x.seg.id < from || x.sender == nil {
			continue
		}
		x.sender.released = true
		x.draining++
		d.dropSenderLocked(x, errSegmentReleased)
		released = append(released, x)
	}
	if len(released) == 0 {
		return
	}
	ids := make([]int64, 0, len(released))
	for _, x := range released {
		ids = append(ids, x.seg.id)
		if x.terminal == nil && d.isActiveLocked(x.seg.id) {
			d.ensureCreationLocked(x, createReacquire)
		}
	}
	slices.Sort(ids)
	d.log.WithField("segmentIDs", ids).Info("Released segments, to acquire them again in ascending segment id")
}

// endDrainLocked records that a released producer of x has answered or returned all its sends. Once
// none is left, the queue of x is sorted back in call order, which puts the sends that the released
// producers returned ahead of those queued since, and keeps the order of each key, and the worker
// of x may hand it off again.
func (d *dispatcher) endDrainLocked(x *segState) {
	x.draining--
	if x.draining > 0 {
		return
	}
	slices.SortStableFunc(x.queue, func(a, b *pendingSend) int { return cmp.Compare(a.order, b.order) })
	notify(x.kick)
}

// dropSenderLocked drops the producer of x, if any, and closes it on a goroutine of its own.
func (d *dispatcher) dropSenderLocked(x *segState, reason error) {
	h := x.sender
	if h == nil {
		return
	}
	x.sender = nil
	d.dropLocked(h, reason)
	d.closers.Add(1)
	go func() {
		defer d.closers.Done()
		d.closeSender(x, h)
	}()
}

func (d *dispatcher) dropLocked(h *senderHandle, reason error) {
	h.dropped, h.dropErr = true, reason
	h.cancel()
	if h.ops == 0 {
		close(h.idle)
	}
	d.recordLastSeqLocked(h)
}

// recordLastSeqLocked records the LastSequenceID of h, which is dropped, so that the producer's
// LastSequenceID never falls back once h is gone.
func (d *dispatcher) recordLastSeqLocked(h *senderHandle) {
	d.droppedLastSeq = max(d.droppedLastSeq, h.sender.LastSequenceID())
}

// startOpLocked starts an op on h, unless h is dropped.
func (d *dispatcher) startOpLocked(h *senderHandle) bool {
	if h.dropped {
		return false
	}
	h.ops++
	return true
}

func (d *dispatcher) endOpLocked(h *senderHandle) {
	h.ops--
	if h.dropped && h.ops == 0 {
		close(h.idle)
	}
}

// closeSender closes the dropped producer h of x once no op is in progress. The sends that are
// still in flight on it then never get their callback, since v4 drops the messages that are still
// batched when it closes a producer: they fail with the reason h was dropped for, and the sends
// that were completed while h had them release their memory. The wait is bounded by closeTimeout,
// because v4's Close can hang when it races the producer closing itself; past it, the sends are
// reclaimed the same way, and the close goes on in the background.
func (d *dispatcher) closeSender(x *segState, h *senderHandle) {
	closed := make(chan struct{})
	go func() {
		<-h.idle
		h.sender.Close()
		d.mu.Lock()
		d.recordLastSeqLocked(h) // with the acknowledgements that came after the drop
		d.mu.Unlock()
		close(closed)
	}()
	if !d.awaitClose(closed) {
		d.log.WithField("segmentTopic", x.seg.attachTopic).WithField("timeout", d.cfg.closeTimeout).
			Warn("Timed out closing the producer of a segment: retrying or failing its pending sends")
	}
	d.mu.Lock()
	out := make([]completion, 0, len(h.inFlight))
	for s := range h.inFlight {
		delete(h.inFlight, s)
		x.inFlight--
		s.state, s.handle = sendIdle, nil
		if h.released {
			out = append(out, d.requeueLocked(s, x)...)
		} else {
			out = append(out, d.failLocked(s, x, h.dropErr)...)
		}
	}
	if h.released {
		d.endDrainLocked(x)
	}
	abandoned := h.abandoned
	h.abandoned = nil
	if x.retiring {
		d.scheduleReleaseLocked()
	}
	d.mu.Unlock()
	for s := range abandoned {
		s.mem.release()
	}
	deliver(out)
}

// awaitClose waits until closed is closed, or until closeTimeout ends; it reports whether closed
// was closed.
func (d *dispatcher) awaitClose(closed <-chan struct{}) bool {
	if d.cfg.closeTimeout <= 0 {
		<-closed
		return true
	}
	t := time.NewTimer(d.cfg.closeTimeout)
	defer t.Stop()
	select {
	case <-closed:
		return true
	case <-t.C:
		return false
	}
}

// flushAfterHandoffLocked flushes h after a synchronous send was handed to it, without waiting:
// Send does not wait for the batch, as in v4. A flush in progress is followed by one more, so
// that at most one flush per producer is outstanding.
func (d *dispatcher) flushAfterHandoffLocked(h *senderHandle) {
	if h.flushing {
		h.flushAgain = true
		return
	}
	if !d.startOpLocked(h) {
		return
	}
	h.flushing = true
	go func() {
		for {
			// A failed flush fails its sends, which report it.
			_ = h.sender.FlushWithCtx(h.ctx)
			d.mu.Lock()
			if h.flushAgain && !h.dropped {
				h.flushAgain = false
				d.mu.Unlock()
				continue
			}
			h.flushing, h.flushAgain = false, false
			d.endOpLocked(h)
			d.mu.Unlock()
			return
		}
	}()
}

// expire fails s with ErrTimeout, whatever its retry state, unless it is done.
func (d *dispatcher) expire(s *pendingSend) {
	d.mu.Lock()
	var out []completion
	if !s.finished {
		msg := fmt.Sprintf("the send did not complete within %v", d.cfg.sendTimeout)
		switch {
		case s.state != sendQueued:
		case s.seg.createErr != nil:
			// Its cause stays the last segment-gone failure, so the error has a single category.
			msg += fmt.Sprintf(" (the producer of its segment could not be created: %v)", s.seg.createErr)
		case s.seg.sender == nil && d.waitingFor != nil:
			// Its segment was released, or lacks its producer, and is acquired after the segment
			// whose creation waits for exclusive access.
			msg += fmt.Sprintf(" (waiting for exclusive access to segment %d)", d.waitingFor.seg.id)
		}
		out = d.finishLocked(s, nil, noSegment, newError(CategoryTimeout, msg, s.lastErr))
	}
	d.mu.Unlock()
	deliver(out)
}

// finishLocked ends s with its outcome, stops tracking it, and returns its completion, which
// settles s once its done callback has returned. The caller must deliver the completion once it
// has released mu: deliver calls done and then settle, which takes mu, and a flush that waits for s
// returns only once s is settled, so a completion that is not delivered makes such a flush wait
// until its ctx ends. When a segment producer has s, s keeps its memory until the producer answers
// it or is closed.
func (d *dispatcher) finishLocked(s *pendingSend, id pulsar.MessageID, segmentID int64, err error) []completion {
	if s.finished {
		return nil
	}
	s.finished = true
	abandoned := d.untrackLocked(s)
	if s.timer != nil {
		s.timer.Stop()
	}
	return []completion{{s: s, id: id, seg: segmentID, err: err, d: d, keepMem: abandoned}}
}

// settle counts s, whose done callback has returned, out of the outstanding sends and out of the
// flushes that wait for it. A flush therefore returns only once the callbacks of the sends it
// waits for have returned, as in v4, whose Flush completes after the callbacks of its batch.
func (d *dispatcher) settle(s *pendingSend) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.outstanding--
	for i := 0; i < len(d.waiters); {
		w := d.waiters[i]
		if s.order < w.before {
			if w.remaining--; w.remaining == 0 {
				close(w.done)
				d.waiters = slices.Delete(d.waiters, i, i+1)
				continue
			}
		}
		i++
	}
}

// untrackLocked removes s from where it waits. A send in flight is abandoned on its producer,
// which then releases its memory (see senderHandle.abandoned); untrackLocked reports whether s
// was.
func (d *dispatcher) untrackLocked(s *pendingSend) (abandoned bool) {
	x := s.seg
	switch s.state {
	case sendQueued:
		x.queue = slices.DeleteFunc(x.queue, func(q *pendingSend) bool { return q == s })
		x.inFlight--
	case sendInFlight:
		delete(s.handle.inFlight, s)
		s.handle.abandoned[s] = struct{}{}
		abandoned = true
		x.inFlight--
	case sendParked:
		x.parked = slices.DeleteFunc(x.parked, func(p *pendingSend) bool { return p == s })
	case sendHeld:
		d.held = slices.DeleteFunc(d.held, func(h *pendingSend) bool { return h == s })
	default:
		return false
	}
	s.state, s.seg, s.handle = sendIdle, nil, nil
	if x == nil || x.retiring {
		d.scheduleReleaseLocked()
	}
	return abandoned
}

// applyLayout switches to l, unless l is not newer than the current layout: the initial layout can
// arrive after a newer one. The producers of the segments that left the active set are closed;
// their sends then fail as segment gone and are routed again on l, in call order. It never blocks,
// so that it can run on the DAG watch's event goroutine.
func (d *dispatcher) applyLayout(l *segmentLayout) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || (d.layout != nil && l.epoch <= d.layout.epoch) {
		return
	}
	old := d.layout
	d.layout = l
	for id, x := range d.segs {
		if d.isActiveLocked(id) {
			continue
		}
		if x.idle() {
			delete(d.segs, id)
		} else {
			// Its keys are those it owned in the old layout.
			d.startRetiringLocked(x, errSegmentNotActive, old)
		}
		if x.sender != nil {
			d.log.WithField("segmentID", id).Info("Closing the producer of a segment that is no longer active")
		}
		d.dropSenderLocked(x, errSegmentNotActive)
	}
	if d.cfg.exclusive() && old != nil && d.fenced == nil {
		for _, seg := range l.active {
			if x := d.segLocked(seg.id); x.sender == nil && !x.retiring && x.terminal == nil {
				d.ensureCreationLocked(x, createEager)
			}
		}
	}
	d.scheduleReleaseLocked()
}

// attach creates the producers of the active segments that have none, and waits for them or until
// ctx ends. When a layout change drops a segment while its producer is created, it attaches to the
// segments of the new layout. It returns the first creation failure, as a *Error, or ctx's error.
func (d *dispatcher) attach(ctx context.Context) error {
	for {
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return errProducerClosed
		}
		var epoch uint64
		var pending []*creation
		if d.layout != nil {
			epoch = d.layout.epoch
			// In ascending segment id, the order of acquisition with an exclusive access mode, so
			// that the first failure reported is the one that failed the creations after it.
			active := slices.SortedFunc(slices.Values(d.layout.active), func(a, b segment) int {
				return cmp.Compare(a.id, b.id)
			})
			for _, seg := range active {
				if x := d.segLocked(seg.id); x.sender == nil {
					pending = append(pending, d.ensureCreationLocked(x, createForSends))
				}
			}
		}
		d.mu.Unlock()
		dropped := false
		for _, c := range pending {
			select {
			case <-c.ready:
			case <-ctx.Done():
				return ctx.Err()
			}
			switch {
			case c.err == nil:
			case errors.Is(c.err, errSegmentNotActive):
				dropped = true
			case d.isClosed():
				// Closing cancelled the creation.
				return errProducerClosed
			default:
				return fromV4Error(c.err)
			}
		}
		if !dropped {
			return nil
		}
		d.mu.Lock()
		changed := d.layout != nil && d.layout.epoch != epoch
		d.mu.Unlock()
		if !changed {
			return newError(CategoryUnknown, "cannot attach to the segments of the topic", errSegmentNotActive)
		}
	}
}

// flush flushes the producer of every segment, and waits until every send submitted before the
// call has completed, and its done callback has returned, or until ctx ends. A send that is not
// handed off yet flushes its producer once it is. It returns the flush failures, joined, except
// those of a segment that is gone, whose sends are retried; and ctx's error, once, if ctx ended
// before the sends completed or before a segment producer flushed.
func (d *dispatcher) flush(ctx context.Context) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return errProducerClosed
	}
	before := d.nextOrder.Load()
	d.flushBelow = max(d.flushBelow, before)
	var w *flushWaiter
	if d.outstanding > 0 {
		w = &flushWaiter{before: before, remaining: d.outstanding, done: make(chan struct{})}
		d.waiters = append(d.waiters, w)
	}
	var handles []*senderHandle
	for _, x := range d.segs {
		if h := x.sender; h != nil && d.startOpLocked(h) {
			handles = append(handles, h)
		}
	}
	d.mu.Unlock()

	errs := make([]error, len(handles), len(handles)+1)
	var wg sync.WaitGroup
	for i, h := range handles {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = d.flushSender(ctx, h)
		}()
	}
	wg.Wait()
	ended := false
	if w != nil {
		select {
		case <-w.done:
		case <-ctx.Done():
			d.mu.Lock()
			d.waiters = slices.DeleteFunc(d.waiters, func(o *flushWaiter) bool { return o == w })
			d.mu.Unlock()
			ended = true
		}
	}
	// The flush of every segment producer that ctx ended reports ctx's error: report it once, after
	// the other failures.
	errs = slices.DeleteFunc(errs, func(err error) bool {
		if err != nil && errors.Is(err, ctx.Err()) {
			ended = true
			return true
		}
		return false
	})
	if ended {
		errs = append(errs, ctx.Err())
	}
	return errors.Join(errs...)
}

// flushSender flushes h, on which an op was started, until ctx ends or h is dropped. It returns
// ctx's error if ctx ended before h flushed: h may still hold a send that the dispatcher completed
// already, as when it timed out, which no flush waiter then reports.
func (d *dispatcher) flushSender(ctx context.Context, h *senderHandle) error {
	fctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(h.ctx, cancel)
	err := h.sender.FlushWithCtx(fctx)
	stop()
	cancel()
	d.mu.Lock()
	dropped := h.dropped
	d.endOpLocked(h)
	d.mu.Unlock()
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case dropped || isSegmentGone(err):
		return nil
	default:
		return fromV4Error(err)
	}
}

// lastSequenceID returns the largest LastSequenceID of the segment producers, open or dropped, or
// floor if that is larger. Dropping a producer does not lower it: a split or a merge drops the
// producers of the old segments, and the producers of their successors start their sequence again.
// An open producer's value can still go back, with sequence ids that the application sets. v4
// records the sequence id of each acknowledged entry, which for a batch of a segment producer is
// the sequence id of its last message; it writes the batches of a flush in the order of these ids.
func (d *dispatcher) lastSequenceID(floor int64) int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	last := max(floor, d.droppedLastSeq)
	for _, x := range d.segs {
		if x.sender != nil {
			last = max(last, x.sender.sender.LastSequenceID())
		}
	}
	return last
}

// isClosed reports whether close was called.
func (d *dispatcher) isClosed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closed
}

// waitingCount returns how many sends are parked or held.
func (d *dispatcher) waitingCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := len(d.held)
	for _, x := range d.segs {
		n += len(x.parked)
	}
	return n
}

// close fails the sends that are held, parked or queued, including those waiting for a producer
// to be created, with ErrAlreadyClosed. It then closes the segment producers, and the sends in
// flight on them fail as the producers close. It cancels the creations in progress, as one that
// waits for exclusive access, and fails those waiting for their turn, but does not wait for a
// creation to end: a producer created nevertheless is closed once it is. It is idempotent.
func (d *dispatcher) close() {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	close(d.closing)
	d.cancelCreate()
	for _, q := range d.acquireQueue {
		d.failCreationLocked(q, errProducerClosed)
	}
	d.acquireQueue = nil
	waiting := d.held
	d.held = nil
	type drop struct {
		x *segState
		h *senderHandle
	}
	var drops []drop
	for _, x := range d.segs {
		waiting = append(waiting, x.parked...)
		waiting = append(waiting, x.queue...)
		x.inFlight -= len(x.queue)
		x.parked, x.queue = nil, nil
		if x.check != nil {
			x.check.Stop()
		}
		if h := x.sender; h != nil {
			x.sender = nil
			d.dropLocked(h, errProducerClosed)
			drops = append(drops, drop{x: x, h: h})
		}
	}
	out := make([]completion, 0, len(waiting))
	for _, s := range waiting {
		s.state, s.seg = sendIdle, nil
		out = append(out, d.finishLocked(s, nil, noSegment, errProducerClosed)...)
	}
	d.holding, d.holdScopes = false, nil
	d.mu.Unlock()
	deliver(out)

	for _, dr := range drops {
		d.closers.Add(1)
		go func() {
			defer d.closers.Done()
			d.closeSender(dr.x, dr.h)
		}()
	}
	d.closers.Wait()
}

// isSegmentGone reports whether err, or an error it wraps, says that the segment of a send is
// gone: sealed by a split or merge, terminated by a migration, or no longer active. Such a send is
// retried on the new layout. It matches Java's isSegmentGoneError.
func isSegmentGone(err error) bool {
	if err == nil {
		return false
	}
	if isTerminated(err) || isProducerClosed(err) {
		return true
	}
	return anyError(err, func(e error) bool {
		msg := e.Error()
		return strings.Contains(msg, "AlreadyClosed") || strings.Contains(msg, errSegmentNotActive.Error())
	})
}

// isTerminated reports whether err, or an error it wraps, says that the segment's topic was
// terminated: sealed by a split or merge, or by a migration.
func isTerminated(err error) bool {
	if errors.Is(err, pulsar.ErrTopicTerminated) {
		return true
	}
	return anyError(err, func(e error) bool {
		if v4, ok := e.(*pulsar.Error); ok && v4.Result() == pulsar.TopicTerminated {
			return true
		}
		msg := e.Error()
		return strings.Contains(msg, "TopicTerminated") || strings.Contains(msg, "already terminated")
	})
}

// isProducerClosed reports whether err says that the segment producer is closed, without saying
// that the segment was terminated. v4 closes a producer on its own when it is fenced or its topic
// is deleted, as well as when its topic is terminated.
func isProducerClosed(err error) bool {
	return !isTerminated(err) && anyError(err, func(e error) bool {
		v4, ok := e.(*pulsar.Error)
		return ok && (v4.Result() == pulsar.ProducerClosed || v4.Result() == pulsar.AlreadyClosedError)
	})
}

// isReleaseFailure reports whether err is how a segment producer fails a send when it is closed to
// release its segment (see releaseFromLocked): the producer is closed, or the handoff was ended.
func isReleaseFailure(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, pulsar.ErrContextExpired) || isProducerClosed(err)
}

// terminalError returns err as a *Error when it says that the segment is unusable for this
// producer: the producer was fenced (ProducerBusy), or the segment's topic is gone (NotFound).
// These failures are surfaced, not retried (spec error-model §3).
func terminalError(err error) (*Error, bool) {
	if err == nil {
		return nil, false
	}
	var e *Error
	if errors.As(fromV4Error(err), &e) && (e.Category == CategoryProducerBusy || e.Category == CategoryNotFound) {
		return e, true
	}
	return nil, false
}

// isRetriableCreationError reports whether err, the failure to create a segment producer, is
// transient, so that the sends waiting for the producer wait for another creation instead of
// failing (spec error-model §3): the broker could not be reached or was not ready, a request timed
// out, or v4 reported the failure without a type, as it does for a failed dial or lookup. A
// segment that is gone is handled as such, and every other failure is surfaced.
func isRetriableCreationError(err error) bool {
	if err == nil || isSegmentGone(err) {
		return false
	}
	var e *Error
	if !errors.As(fromV4Error(err), &e) {
		return false
	}
	switch e.Category {
	case CategoryNotConnected, CategoryTimeout, CategoryUnknown:
		return true
	default:
		return false
	}
}

// anyError reports whether match is true for err or for an error in its tree.
func anyError(err error, match func(error) bool) bool {
	if err == nil {
		return false
	}
	if match(err) {
		return true
	}
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		return anyError(u.Unwrap(), match)
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			if anyError(e, match) {
				return true
			}
		}
	}
	return false
}
