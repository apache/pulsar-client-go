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
	"crypto/rand"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

var errCheckpointConsumerClosed = newError(CategoryAlreadyClosed, "the consumer is closed", nil)

// sealedProbeInterval is how often a sealed segment that has nothing to read is probed for its end.
const sealedProbeInterval = time.Second

// CheckpointConsumerOptions configures a CheckpointConsumer.
type CheckpointConsumerOptions struct {
	// Topic is the topic to read. It is required.
	Topic string
	// StartPosition is where the consumer starts reading each segment of the topic: after the
	// position that it holds for the segment, or at the first message of a segment that it holds
	// no position for. A checkpoint that CheckpointConsumer.Checkpoint returned, also through Bytes
	// and ParseCheckpoint, resumes after the messages it covers, except that it can deliver again
	// the messages received while a chunked message was incomplete, and those of the entry right before
	// it, see CheckpointConsumer.Checkpoint. EarliestCheckpoint starts every segment at its first
	// message.
	//
	// The zero value is LatestCheckpoint. It covers the segments that exist when the consumer is
	// created: each of them starts after its last message when the consumer attaches it, and the
	// consumer reads each segment that a split or a merge creates afterwards from its first message,
	// with or without a ConsumerGroup. Without a consumer group, the consumer attaches every segment
	// when it is created. With a ConsumerGroup, it attaches a segment once the controller assigns it
	// to the consumer. A segment that existed when the consumer was created and that a rebalance
	// moves to it later starts after its last message at that moment, which skips the messages
	// written to it before: a stored checkpoint is the way to resume without a gap. A segment created
	// afterwards is read from its first message even when a rebalance moves it, so its messages can
	// be delivered again.
	StartPosition Checkpoint
	// ConsumerGroup, when set, makes the consumers of the topic that share it, in any process,
	// share the segments of the topic. "" reads every segment.
	ConsumerGroup string
	// Name is the consumer name. The reader of each segment is named <Name>-seg-<segment id>. ""
	// means a generated name: "v5-checkpoint-" followed by 8 random characters.
	Name string
	// ReceiverQueueSize is the largest number of messages that the consumer, and the reader of
	// each segment, buffer ahead of Receive. 0 or less means the default of 1000.
	ReceiverQueueSize int
	// Decryption, when set, decrypts end-to-end encrypted payloads.
	Decryption *MessageDecryptionInfo
}

// CheckpointConsumer reads a scalable topic without a subscription: it reads each segment of the
// topic with a reader of its own, and keeps, for each segment, the position of the highest message
// that Receive, ReceiveBatch or Messages has returned from it. Checkpoint returns these positions
// as one atomic snapshot, which the application can store, as with Checkpoint.Bytes, and pass back
// as CheckpointConsumerOptions.StartPosition to resume after the messages that the snapshot covers.
// Without a consumer group, the consumer reads a segment that a split or a merge created only once
// each of its parents has been read to its end, so that the messages of a key keep their order.
// The consumer never acknowledges anything, and the broker keeps no position for it: the messages
// it can read are those that the topic's retention keeps. A message that the consumer has queued
// from a segment that it has stopped reading since is still delivered, but no longer moves the
// checkpoint. The messages it buffers ahead of the application count against the client's memory
// limit (see ClientOptions.MemoryLimitBytes) until Receive, ReceiveBatch or Messages returns them,
// or Close drops them. A CheckpointConsumer is safe for concurrent use.
type CheckpointConsumer[T any] struct {
	client *Client
	// ws caches the writer schemas of the messages, for AutoConsumeSchema. It lives as long as the
	// consumer, so that a re-created topic does not decode with the schemas of its predecessor.
	ws      *writerSchemas
	schema  *Schema[T]
	opts    CheckpointConsumerOptions // with the defaults and the effective name in place
	created time.Time                 // when the consumer was created, which bounds the wait of start
	topic   string                    // the resolved topic, set by start
	// from is where each segment starts reading. It is set before start, and not changed after.
	from   Checkpoint
	queue  *receiveQueue[T]
	open   func(readerSegment, pulsar.MessageID) (segmentReader, error)
	lastID func(readerSegment) (pulsar.MessageID, error)
	// feed delivers the targets: the DAG watch of the topic, or the session with the controller of
	// the consumer group. It is nil until set, before start.
	feed streamSession
	log  log.Logger
	// probeInterval is how often a sealed segment that has nothing to read is probed for its end.
	probeInterval time.Duration

	latest  atomic.Pointer[checkpointTarget] // the newest target, which the reconcile goroutine applies
	wake    chan struct{}                    // capacity 1: a newer target arrived
	running atomic.Bool                      // set when the reconcile goroutine starts
	closing chan struct{}                    // closed by Close
	done    chan struct{}                    // closed when the reconcile goroutine exits
	tasks   sync.WaitGroup                   // the segment goroutines

	mu     sync.Mutex
	closed bool // guarded by mu
	// segs are the segments of the applied target; Close keeps them, so that Checkpoint still
	// answers. Guarded by mu.
	segs    map[int64]*checkpointSegment
	applied *checkpointTarget // the target applied last; guarded by mu

	closeOnce sync.Once
}

// checkpointTarget is the set of segments that a checkpoint consumer reads: those of the topic's
// layout, or those that the controller of its consumer group assigned to it.
type checkpointTarget struct {
	epoch    uint64
	segments []readerSegment   // sorted by id
	parents  map[int64][]int64 // the parents of each segment; nil for a consumer group
	sealed   map[int64]bool    // the sealed segments; nil for a consumer group
}

// checkpointSegment is a segment of the target and its goroutine, which reads it from the
// position that the segment starts at.
type checkpointSegment struct {
	seg readerSegment
	// ctx ends when the segment leaves the target or the consumer closes: the segment's goroutine
	// stops, and a message it has read but not queued is dropped.
	ctx    context.Context
	cancel context.CancelFunc
	// ready is closed once the reader of the segment first opens, once the segment is held, once
	// the segment turns out not to exist, or once an open fails in a way that retrying cannot fix,
	// which sets err first.
	ready chan struct{}
	err   error

	// Guarded by the CheckpointConsumer's mu.
	//
	// position is the position of the checkpoint; nil until the start is resolved. It is replaced,
	// never changed in place.
	position pulsar.MessageID
	// received is the id of the highest message received, or the start if none: position may be
	// before it, see resumeAfter.
	received pulsar.MessageID
	gone     bool // the segment does not exist
	// lastErr is the latest failure to open the segment, to resolve its start, or to probe its
	// reader for a message left once the segment is sealed.
	lastErr error
	// held is set while a parent of the segment has not been read to its end: the reader of the
	// segment does not open until release is closed, which clears held.
	held    bool
	release chan struct{}
	sealed  bool // the segment is sealed: its reader reads it to its end, then stops
	drained bool // the segment, sealed, has been read to its end; it is not read again
	// last is set once the segment has been read to its end: it is the id of the last message queued
	// from the segment, detached from the reader, which is closed for good. The position becomes last
	// once that message is received, so that it keeps no reference to the closed reader.
	last pulsar.MessageID
	// cancelRead ends the reads of the open reader, which then reads in sealed mode; nil if none.
	cancelRead context.CancelFunc

	// Used only by the segment's goroutine.
	//
	// resume is where the reader opens after: the start, then the position of the last message
	// queued. queued is the id of that message, or the start if none, and incomplete is what its
	// reader returned for it from IncompleteChunkID. They are nil once the goroutine has stopped, so
	// that they keep no reference to a closed reader.
	resume, queued, incomplete pulsar.MessageID
	backoff                    *backoff // paces the retries; reset after each successful open
}

// NewCheckpointConsumer creates a checkpoint consumer of o.Topic, and creates the topic if it does
// not exist. Without a consumer group, the consumer reads every segment of the topic, sealed ones
// included, and reads a segment that a split or a merge created only once each of its parents
// has been read to its end, so that the messages of a key keep their order. NewCheckpointConsumer
// returns once the topic is resolved and the reader of each segment has opened, is waiting for the
// parents of its segment, or found that its segment no longer exists. A reader that fails to open
// because authentication or authorization fails, the schema is incompatible or the configuration
// is invalid fails NewCheckpointConsumer; the other failures are retried in the background. ctx
// bounds the call, and so does the client's operation timeout.
func NewCheckpointConsumer[T any](ctx context.Context, c *Client, s *Schema[T],
	o CheckpointConsumerOptions) (*CheckpointConsumer[T], error) {
	if err := validateCheckpointOptions(c, s, o); err != nil {
		return nil, err
	}
	cc := newCheckpointConsumer(c, s, o, nil, nil)
	if o.ConsumerGroup != "" {
		session := newAssignmentSession(c, cc.opts.Topic, cc.opts.ConsumerGroup, cc.Name(),
			pb.ScalableConsumerType_CHECKPOINT, cc.onAssignment)
		return startGroupedCheckpointConsumer(ctx, cc, session, func(ctx context.Context) (*segmentLayout, error) {
			return currentLayout(ctx, c, cc.opts.Topic)
		})
	}
	watch := newDagWatch(depsFrom(c), o.Topic, true, cc.onLayout)
	cc.feed = watch
	l, err := startWatch(ctx, watch, c.internals.OperationTimeout)
	if err == nil {
		cc.from = startOf(o.StartPosition, l)
		err = cc.start(ctx, l.topic, targetOfLayout(l))
	}
	if err != nil {
		_ = cc.Close() // also closes the watch
		return nil, err
	}
	return cc, nil
}

// groupSession is the session of a checkpoint consumer with the controller of its consumer group.
// *assignmentSession implements it.
type groupSession interface {
	streamSession
	start(ctx context.Context) (topic string, initial *assignment, err error)
}

var _ groupSession = (*assignmentSession)(nil)

// startGroupedCheckpointConsumer starts cc as a CHECKPOINT consumer of its consumer group through
// session: the controller assigns it segments, which it reads independently. A Latest start covers
// the segments of the layout that layoutOf returns, which it calls before session subscribes, so
// that a segment created afterwards, by a split or a merge, is read from its first message, as
// without a consumer group; each segment of that layout starts after its last message once it is
// attached. Any other start needs no layout. On failure it closes cc, which closes the session and
// so unsubscribes.
func startGroupedCheckpointConsumer[T any](ctx context.Context, cc *CheckpointConsumer[T], session groupSession,
	layoutOf func(context.Context) (*segmentLayout, error)) (*CheckpointConsumer[T], error) {
	cc.feed = session
	if cc.from.kind == checkpointLatest {
		// Before the subscribe: a segment created in between is one that the consumer reads in full.
		l, err := layoutOf(ctx)
		if err != nil {
			_ = cc.Close()
			return nil, err
		}
		cc.from = startOf(cc.from, l)
	}
	topic, initial, err := session.start(ctx)
	if err == nil {
		err = cc.start(ctx, topic, targetOfAssignment(initial))
	}
	if err != nil {
		_ = cc.Close()
		return nil, err
	}
	return cc, nil
}

// currentLayout returns the layout of topic, which it creates if it does not exist, through a DAG
// watch that it closes before it returns. ctx bounds it and, when ctx has no deadline, so does the
// client's operation timeout.
func currentLayout(ctx context.Context, c *Client, topic string) (*segmentLayout, error) {
	w := newDagWatch(depsFrom(c), topic, true, nil)
	defer w.close()
	return startWatch(ctx, w, c.internals.OperationTimeout)
}

// validateCheckpointOptions checks the settings that a checkpoint consumer requires.
func validateCheckpointOptions[T any](c *Client, s *Schema[T], o CheckpointConsumerOptions) error {
	switch {
	case c == nil:
		return newError(CategoryInvalidConfiguration, "a client is required", nil)
	case o.Topic == "":
		return newError(CategoryInvalidConfiguration, "a topic is required", nil)
	case s == nil:
		return newError(CategoryInvalidConfiguration, "a schema is required", nil)
	}
	return nil
}

// withCheckpointDefaults returns o with the defaults in place of the settings that are not set,
// including a generated name.
func withCheckpointDefaults(o CheckpointConsumerOptions) CheckpointConsumerOptions {
	if o.Name == "" {
		o.Name = "v5-checkpoint-" + strings.ToLower(rand.Text()[:8])
	}
	if o.ReceiverQueueSize <= 0 {
		o.ReceiverQueueSize = defaultReceiverQueueSize
	}
	return o
}

// newCheckpointConsumer returns a consumer that is not started, whose readers open creates and
// for which lastID resolves the latest position of a segment. A nil open or lastID uses v4
// readers.
func newCheckpointConsumer[T any](c *Client, s *Schema[T], o CheckpointConsumerOptions,
	open func(readerSegment, pulsar.MessageID) (segmentReader, error),
	lastID func(readerSegment) (pulsar.MessageID, error)) *CheckpointConsumer[T] {
	// Snapshot what the caller may change or share: every segment, including those added later,
	// is read with the snapshot.
	o = withCheckpointDefaults(o)
	if o.Decryption != nil {
		dec := *o.Decryption
		o.Decryption = &dec
	}
	cc := &CheckpointConsumer[T]{
		client:  c,
		ws:      newWriterSchemas(c.fetchWriterSchema),
		schema:  s,
		opts:    o,
		created: time.Now(),
		from:    o.StartPosition,
		queue:   newReceiveQueue[T](o.ReceiverQueueSize, c.internals.MemLimit),
		open:    open,
		lastID:  lastID,
		log:     c.internals.Logger.SubLogger(log.Fields{"topic": o.Topic, "consumerName": o.Name}),
		wake:    make(chan struct{}, 1),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
		segs:    make(map[int64]*checkpointSegment),

		probeInterval: sealedProbeInterval,
	}
	cfg := readerConfig{
		name: o.Name, receiverQueueSize: o.ReceiverQueueSize, decryption: o.Decryption, schema: s.v4Schema(),
	}
	if cc.open == nil {
		cc.open = func(seg readerSegment, start pulsar.MessageID) (segmentReader, error) {
			return openSegmentReader(c, cfg, seg, start)
		}
	}
	if cc.lastID == nil {
		cc.lastID = func(seg readerSegment) (pulsar.MessageID, error) { return lastMessageIDOf(c, cfg, seg) }
	}
	return cc
}

// targetOfLayout returns the target of a consumer without a consumer group on the layout l: every
// active and sealed segment of l, with the parents of each and the sealed ones.
func targetOfLayout(l *segmentLayout) *checkpointTarget {
	t := &checkpointTarget{
		epoch:   l.epoch,
		parents: make(map[int64][]int64),
		sealed:  make(map[int64]bool, len(l.sealed)),
	}
	add := func(s segment) {
		t.segments = append(t.segments, readerSegment{id: s.id, attachTopic: s.attachTopic, legacy: s.legacy})
		if len(s.parents) > 0 {
			t.parents[s.id] = s.parents
		}
	}
	for _, s := range l.active {
		add(s)
	}
	for _, s := range l.sealed {
		add(s)
		t.sealed[s.id] = true
	}
	slices.SortFunc(t.segments, func(a, b readerSegment) int { return cmp.Compare(a.id, b.id) })
	return t
}

// startOf returns where a consumer that starts at p on the layout l starts each segment: the latest
// position becomes the end of each segment of l, so that a segment created after the consumer
// started is read from its first message. Any other p stays as it is.
func startOf(p Checkpoint, l *segmentLayout) Checkpoint {
	if p.kind != checkpointLatest {
		return p
	}
	ids := make([]int64, 0, len(l.active)+len(l.sealed))
	for _, s := range l.active {
		ids = append(ids, s.id)
	}
	for _, s := range l.sealed {
		ids = append(ids, s.id)
	}
	return latestOf(ids)
}

// onLayout is the callback of the DAG watch. It runs on the event goroutine of the watch, so it only
// offers the target of l, which wakes the reconcile goroutine: it never blocks and takes no lock.
func (c *CheckpointConsumer[T]) onLayout(l *segmentLayout) {
	c.offer(targetOfLayout(l))
}

// onAssignment is the callback of the controller session. Like onLayout, it only offers the target
// of a, which wakes the reconcile goroutine.
func (c *CheckpointConsumer[T]) onAssignment(a *assignment) {
	c.offer(targetOfAssignment(a))
}

// targetOfAssignment returns the target of a consumer in a consumer group on the assignment a: the
// segments the controller assigned, which it assigns whole, so bucket ranges are ignored. There
// are no parents and no sealed segments: each segment is read independently.
func targetOfAssignment(a *assignment) *checkpointTarget {
	t := &checkpointTarget{epoch: a.epoch}
	for _, s := range a.segments {
		t.segments = append(t.segments, readerSegment{id: s.id, attachTopic: s.attachTopic, legacy: s.legacy})
	}
	slices.SortFunc(t.segments, func(x, y readerSegment) int { return cmp.Compare(x.id, y.id) })
	return t
}

// offer makes t the newest target and wakes the reconcile goroutine, unless the newest target has
// a higher epoch. An equal epoch replaces it, since a rebalance of a consumer group keeps the
// layout epoch. It reports whether it did.
func (c *CheckpointConsumer[T]) offer(t *checkpointTarget) bool {
	for {
		cur := c.latest.Load()
		if cur != nil && t.epoch < cur.epoch {
			return false
		}
		if c.latest.CompareAndSwap(cur, t) {
			notify(c.wake)
			return true
		}
	}
}

// start applies the newest target and waits until the reader of each of its segments has opened,
// or the segment turned out not to exist. topic is the resolved topic and initial the feed's
// initial target. If an open fails in a way that retrying cannot fix, ctx ends, or the client's
// operation timeout elapses since the consumer was created, start closes the consumer and returns
// the failure. It returns only once no open is in flight.
func (c *CheckpointConsumer[T]) start(ctx context.Context, topic string, initial *checkpointTarget) error {
	c.topic = topic
	// The feed may have offered the initial target, or a newer one, already: the initial target
	// stands in only if nothing as recent was offered, so that it never replaces a newer target of
	// the same epoch.
	for {
		cur := c.latest.Load()
		if (cur != nil && cur.epoch >= initial.epoch) || c.latest.CompareAndSwap(cur, initial) {
			break
		}
	}
	segs := c.apply(c.latest.Load())
	c.running.Store(true)
	go c.reconcile()
	if err := c.client.addChild(c); err != nil {
		_ = c.Close()
		return err
	}
	var deadline <-chan struct{} // nil, which never fires, without an operation timeout
	if timeout := c.client.internals.OperationTimeout; timeout > 0 {
		// Closed, not sent on, once the timeout elapses, so that every awaitReady below sees it.
		dctx, cancel := context.WithDeadline(context.Background(), c.created.Add(timeout))
		defer cancel()
		deadline = dctx.Done()
	}
	for _, sc := range segs {
		if err := c.awaitReady(ctx, sc, deadline); err != nil {
			_ = c.Close()
			return err
		}
	}
	if c.isClosed() {
		// The consumer was closed meanwhile, as by the client, maybe before addChild.
		_ = c.Close()
		c.client.removeChild(c)
		return errCheckpointConsumerClosed
	}
	return nil
}

// awaitReady waits until sc is ready, and returns the failure that made it ready, if any, or until
// sc leaves the target, as a newer target may remove it before its reader ever opens: its goroutine
// then stops without making it ready, and start no longer waits for it. It fails with ctx's error
// once ctx ends, with the last failure of sc once deadline is closed, unless sc is ready or has
// left the target by then, and with ErrAlreadyClosed once the consumer closes.
func (c *CheckpointConsumer[T]) awaitReady(ctx context.Context, sc *checkpointSegment,
	deadline <-chan struct{}) error {
	select {
	case <-sc.ready:
		return sc.err
	case <-sc.ctx.Done():
		// Also when the consumer closes, which start reports once it has waited for every segment.
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closing:
		return errCheckpointConsumerClosed
	case <-deadline:
		// select picks at random among the cases that are ready: a segment that is ready, or that
		// has left the target, wins over the deadline, which stays closed for the later segments.
		switch {
		case isDone(sc.ready):
			return sc.err
		case sc.ctx.Err() != nil:
			return nil
		}
		c.mu.Lock()
		err := sc.lastErr
		c.mu.Unlock()
		if err == nil {
			err = newError(CategoryTimeout,
				fmt.Sprintf("the reader of segment %d did not open within the operation timeout", sc.seg.id), nil)
		}
		return err
	}
}

// isFatalReaderError reports whether err, the failure to open the reader of a segment, fails start
// because retrying cannot fix it. A segment that is not found is not read, which does not fail
// start.
func isFatalReaderError(err error) bool {
	var e *Error
	if !errors.As(err, &e) {
		return false
	}
	switch e.Category {
	case CategoryAuthentication, CategoryAuthorization, CategoryIncompatibleSchema, CategoryInvalidConfiguration:
		return true
	default:
		return false
	}
}

// reconcile is the reconcile goroutine. It applies the newest target whenever one arrives, until
// the consumer closes; the targets that arrive meanwhile are coalesced.
func (c *CheckpointConsumer[T]) reconcile() {
	defer close(c.done)
	for {
		select {
		case <-c.closing:
			return
		case <-c.wake:
			c.apply(c.latest.Load())
		}
	}
}

// apply converges the segments onto target: it stops reading each segment that left target, and
// starts the goroutine of each segment of target that has none, which is held while a parent of
// the segment has not been read to its end. It marks the sealed segments, and ends the reads of
// those newly sealed, so that their readers read them to their end. A segment that turned out not
// to exist, or that has been read to its end, keeps its goroutine, which has stopped, until it
// leaves target. apply never blocks. It returns the segments it started.
func (c *CheckpointConsumer[T]) apply(target *checkpointTarget) []*checkpointSegment {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	wanted := make(map[int64]bool, len(target.segments))
	for _, seg := range target.segments {
		wanted[seg.id] = true
	}
	var removed []int64
	for id, sc := range c.segs {
		if !wanted[id] {
			sc.cancel() // the goroutine closes the reader
			delete(c.segs, id)
			removed = append(removed, id)
		}
	}
	changed := target != c.applied
	c.applied = target // the parents of the segments are those of target from now on
	var started []*checkpointSegment
	for _, seg := range target.segments {
		sc := c.segs[seg.id]
		if sc == nil {
			ctx, cancel := context.WithCancel(context.Background())
			sc = &checkpointSegment{
				seg: seg, ctx: ctx, cancel: cancel, ready: make(chan struct{}), release: make(chan struct{}),
				backoff: newBackoff(subscribeRetryInitial, subscribeRetryMax),
			}
			c.segs[seg.id] = sc
			started = append(started, sc)
		}
		sealed := target.sealed[seg.id]
		if sealed && !sc.sealed && sc.cancelRead != nil {
			sc.cancelRead() // the reader of the segment goes on in sealed mode
		}
		sc.sealed = sealed
	}
	// Every new segment is in segs before any is held, so that a segment added with its parents
	// waits for them.
	var added, held []int64
	for _, sc := range started {
		sc.held = !c.parentsDrainedLocked(sc.seg.id)
		if sc.held {
			held = append(held, sc.seg.id)
		}
		added = append(added, sc.seg.id)
		c.tasks.Add(1)
		go c.run(sc)
	}
	c.releaseLocked() // a parent may have left the layout
	if changed || len(added) > 0 || len(removed) > 0 {
		slices.Sort(removed)
		c.log.WithFields(log.Fields{
			"epoch": target.epoch, "segments": len(target.segments), "added": added, "removed": removed,
			"held": held,
		}).Info("Applying the segments to read")
	}
	return started
}

// parentsDrainedLocked reports whether each parent of segment id has been read to its end, does
// not exist, or is not in the target, as a parent pruned from the layout is not. A segment of a
// consumer group has no parents. c.mu must be held.
func (c *CheckpointConsumer[T]) parentsDrainedLocked(id int64) bool {
	for _, p := range c.applied.parents[id] {
		if ps := c.segs[p]; ps != nil && !ps.drained && !ps.gone {
			return false
		}
	}
	return true
}

// releaseLocked releases each held segment whose parents have all been read to their end. It is
// called whenever a segment may no longer hold another: when a target is applied, and when a
// segment is read to its end or turns out not to exist. c.mu must be held.
func (c *CheckpointConsumer[T]) releaseLocked() {
	for _, sc := range c.segs {
		if sc.held && c.parentsDrainedLocked(sc.seg.id) {
			sc.held = false
			close(sc.release)
		}
	}
}

// Receive returns the next message, and waits until one arrives, ctx ends or the consumer is
// closed. The checkpoint moves to the message, unless it already covers it. Receive fails with
// ctx's error, or with ErrAlreadyClosed once the consumer is closed.
func (c *CheckpointConsumer[T]) Receive(ctx context.Context) (*Message[T], error) {
	m, err := c.queue.pop(ctx)
	if err != nil {
		return nil, err
	}
	c.advance(m)
	return m, nil
}

// ReceiveBatch waits until at least one message has arrived, then returns the messages that have
// arrived, up to maxMessages, which must be positive. It moves the checkpoint and fails as Receive
// does.
func (c *CheckpointConsumer[T]) ReceiveBatch(ctx context.Context, maxMessages int) ([]*Message[T], error) {
	ms, err := c.queue.popBatch(ctx, maxMessages)
	if err != nil {
		return nil, err
	}
	c.advance(ms...)
	return ms, nil
}

// Messages returns an iterator over the messages that Receive returns. The iteration stops after
// yielding the first error, such as ctx's error or ErrAlreadyClosed.
func (c *CheckpointConsumer[T]) Messages(ctx context.Context) iter.Seq2[*Message[T], error] {
	return func(yield func(*Message[T], error) bool) {
		for {
			m, err := c.Receive(ctx)
			if !yield(m, err) || err != nil {
				return
			}
		}
	}
}

// advance moves the position of the segment of each of ms to the one of the message, if the message
// is the highest received. A message whose segment has left the target since it was queued, or whose
// segment was read again since, moves nothing.
func (c *CheckpointConsumer[T]) advance(ms ...*Message[T]) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range ms {
		sc := m.source
		if sc == nil || sc.gone || c.segs[sc.seg.id] != sc {
			continue
		}
		if id := m.id.v4ID(); compareV4(id, sc.received) > 0 {
			sc.position, sc.received = m.resume, id
			if sc.drained && compareV4(id, sc.last) == 0 {
				sc.position, sc.received = sc.last, sc.last // detached from the closed reader
			}
		}
	}
}

// Checkpoint returns the position of each segment that the consumer reads, as one atomic snapshot:
// the position of the highest message of the segment that Receive, ReceiveBatch or Messages has
// returned, or the position at which the segment started if none. A consumer started with the
// checkpoint reads each segment after its position. While a message that was published in chunks
// around the highest message is not complete, the position stays before its first chunk, so that
// the consumer started with the checkpoint receives it: that consumer then also receives again the
// messages received since that chunk, and it can receive again those of the entry right before it. If
// the last chunk never arrives, the consumer discards the incomplete message after up to a minute, and
// the position moves on with the next message. A segment that does not exist, or whose start has not
// been resolved yet, has no position. Checkpoint still answers after Close.
func (c *CheckpointConsumer[T]) Checkpoint() Checkpoint {
	c.mu.Lock()
	positions := make(map[int64]pulsar.MessageID, len(c.segs))
	for id, sc := range c.segs {
		if sc.gone || sc.position == nil {
			continue
		}
		positions[id] = sc.position
	}
	c.mu.Unlock()
	// A position is replaced, never changed in place, and v4 does not change an id once it has
	// returned it, so the positions copied are detached without c.mu held.
	for id, p := range positions {
		positions[id] = detachedID(p)
	}
	return Checkpoint{kind: checkpointPositions, positions: positions}
}

// detachedID returns a copy of id that holds no reference to the v4 consumer that returned id.
func detachedID(id pulsar.MessageID) pulsar.MessageID {
	if cp, err := pulsar.DeserializeMessageID(id.Serialize()); err == nil {
		return cp
	}
	return id // not reached: what Serialize returns deserializes
}

func (c *CheckpointConsumer[T]) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// Topic returns the canonical name of the topic, as resolved by the broker.
func (c *CheckpointConsumer[T]) Topic() string { return c.topic }

// Name returns the consumer name: the one from the options, or the generated one if none was set.
func (c *CheckpointConsumer[T]) Name() string { return c.opts.Name }

// Close stops reading and closes the reader of each segment, then stops following the segments of
// the topic. It waits for what each segment has in flight: the open of its reader, the lookup of
// its last message id, or the probe of a sealed segment for its end, which can take up to the
// client's operation timeout while the broker cannot be reached. Close acknowledges nothing, since a
// checkpoint consumer never does: Checkpoint still returns the positions of the messages received
// before Close, from which a new consumer can resume. Afterwards Receive fails with
// ErrAlreadyClosed. Close is idempotent.
func (c *CheckpointConsumer[T]) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		for _, sc := range c.segs {
			sc.cancel() // the goroutine of the segment closes its reader
		}
		c.mu.Unlock()
		close(c.closing)
		c.queue.close() // releases the goroutines waiting in pushWith, and the callers of Receive
		if c.running.Load() {
			<-c.done
		}
		c.tasks.Wait()
		if c.feed != nil {
			c.feed.close()
		}
		c.client.removeChild(c)
	})
	return nil
}

func (c *CheckpointConsumer[T]) closeByClient() { _ = c.Close() }
