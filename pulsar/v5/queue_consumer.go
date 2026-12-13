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
	"iter"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// SubscriptionInitialPosition is where a new subscription starts reading.
type SubscriptionInitialPosition int

const (
	// SubscriptionPositionLatest starts a new subscription after the last published message. It is
	// the default.
	SubscriptionPositionLatest SubscriptionInitialPosition = iota
	// SubscriptionPositionEarliest starts a new subscription at the oldest available message.
	SubscriptionPositionEarliest
)

func (p SubscriptionInitialPosition) toV4() pulsar.SubscriptionInitialPosition {
	if p == SubscriptionPositionEarliest {
		return pulsar.SubscriptionPositionEarliest
	}
	return pulsar.SubscriptionPositionLatest
}

// NackBackoffPolicy computes the redelivery delay of a negatively acknowledged message.
type NackBackoffPolicy = pulsar.NackBackoffPolicy

// MessageDecryptionInfo configures the decryption of end-to-end encrypted payloads.
type MessageDecryptionInfo = pulsar.MessageDecryptionInfo

// The defaults of QueueConsumerOptions, which are those of v4 and Java.
const (
	defaultReceiverQueueSize = 1000
	defaultAckGroupTime      = 100 * time.Millisecond
	defaultMaxAckGroupSize   = 1000
)

// The backoff between the retries of the segment subscribes that fail.
const (
	subscribeRetryInitial = 100 * time.Millisecond
	subscribeRetryMax     = 30 * time.Second
)

var errQueueConsumerClosed = newError(CategoryAlreadyClosed, "the consumer is closed", nil)

// QueueConsumerOptions configures a QueueConsumer.
type QueueConsumerOptions struct {
	// Topic is the topic to consume. Exactly one of Topic and Namespace must be set.
	Topic string
	// Namespace, when set, subscribes to every scalable topic of a namespace whose properties hold
	// every pair of its PropertyFilters, as topics join and leave the namespace or start or stop
	// matching (PIP-468). Exactly one of Topic and Namespace must be set. It requires a pulsar:// or
	// pulsar+ssl:// service URL, and cannot be used with DeadLetter.
	//
	// The consumer runs a queue consumer of each topic with these options, which never creates its
	// topic and, when Name is set, is named <Name>-<local name of the topic>. They put their
	// messages into the one queue of the consumer, of ReceiverQueueSize messages. Message.Topic
	// returns the topic of the message, and Topic returns "namespace://" followed by the name of the
	// namespace. Ack, AckWithTxn and Nack go to the consumer of the topic of the message, which its
	// id names. A topic whose subscribe fails is retried with backoff until it is attached or leaves
	// the set. A topic that leaves the set is detached without acknowledging anything; the messages
	// that it has already put into the queue are still received. A namespace that does not exist is
	// not an error: the broker does not check it, and the consumer starts with no topics.
	Namespace *NamespaceSelector
	// Subscription is the name of the subscription, whose consumers share its messages. It is
	// required.
	Subscription string
	// Name is the consumer name. When it is set, the consumer of each segment is named
	// <Name>-seg-<segment id>, and with Namespace, the consumer of each topic is named
	// <Name>-<local name of the topic>.
	Name string
	// InitialPosition is where the subscription starts when it is new. The default is Latest.
	InitialPosition SubscriptionInitialPosition
	// SubscriptionProperties are set on the subscription when it is created.
	SubscriptionProperties map[string]string
	// ReceiverQueueSize is the largest number of messages that the consumer, and the consumer of
	// each segment, buffer ahead of Receive. 0 or less means the default of 1000. The consumer of a
	// segment starts with a small queue, which grows up to this size while the application keeps
	// up and shrinks while the client's memory usage is near ClientOptions.MemoryLimitBytes, which
	// the buffered messages count against.
	ReceiverQueueSize int
	// AckGroupTime is the longest time an acknowledgment waits to be sent with others. 0 or less
	// means the default of 100 ms.
	AckGroupTime time.Duration
	// MaxAckGroupSize is the largest number of acknowledgments sent together. 0 means the default
	// of 1000; 1 sends each acknowledgment at once.
	MaxAckGroupSize uint32
	// NackRedeliveryDelay is the delay after which a negatively acknowledged message is
	// redelivered. 0 means the default of 1 minute; a negative value is rejected.
	NackRedeliveryDelay time.Duration
	// NackBackoffPolicy, when set, gives the redelivery delay instead of NackRedeliveryDelay. Nack
	// knows only the id of a message, so the delay is the one the policy gives for the first
	// redelivery, as with v4's NackID.
	NackBackoffPolicy NackBackoffPolicy
	// PriorityLevel is the priority of the consumer: the broker dispatches to the consumers of the
	// lowest level first, while they have room. The default, 0, is the highest priority.
	PriorityLevel int
	// Decryption, when set, decrypts end-to-end encrypted payloads.
	Decryption *MessageDecryptionInfo
	// DeadLetter, when set, forwards the messages redelivered more than its MaxRedeliveries times
	// to a dead-letter topic instead of delivering them to the application. When nil, a message
	// is redelivered for as long as it is negatively acknowledged. It cannot be used with
	// Namespace: the default dead-letter topic of each topic would be created in the namespace,
	// whose consumer would then receive its own dead letters.
	DeadLetter *DeadLetterPolicy
}

// segmentReceiver is the consumer of one segment. v4SegmentConsumer implements it.
type segmentReceiver interface {
	Receive(ctx context.Context) (pulsar.Message, error)
	AckID(pulsar.MessageID) error
	// AckIDWithTxn acknowledges the message in txn, and waits for the broker's answer.
	AckIDWithTxn(id pulsar.MessageID, txn pulsar.Transaction) error
	NackID(pulsar.MessageID)
	Close()
}

// v4SegmentConsumer is the v4 consumer of a segment of a queue or stream consumer, made by
// v5bridge.SubscribeSegment, with the operations that only the bridge gives.
type v4SegmentConsumer struct{ pulsar.Consumer }

var _ segmentReceiver = v4SegmentConsumer{}

// AckIDWithTxn acknowledges id, a message of the segment, in txn. It returns once the broker has
// answered, and registers the subscription with the transaction.
func (c v4SegmentConsumer) AckIDWithTxn(id pulsar.MessageID, txn pulsar.Transaction) error {
	return v5bridge.AckIDWithTxn(c.Consumer, id, txn, false)
}

// AckIDCumulativeWithTxn acknowledges every message of the segment up to id in txn, as
// AckIDWithTxn does. It fails, wrapping pulsar.ErrInvalidAck, on a Shared or Key_Shared consumer.
func (c v4SegmentConsumer) AckIDCumulativeWithTxn(id pulsar.MessageID, txn pulsar.Transaction) error {
	return v5bridge.AckIDWithTxn(c.Consumer, id, txn, true)
}

// QueueConsumer receives the messages of a scalable topic, which it shares with the other
// consumers of its subscription, with no ordering guarantee and no key affinity. Each message is
// acknowledged with Ack, or negatively acknowledged with Nack to have it redelivered. The consumer
// follows the layout of the topic: it subscribes to every active and sealed segment, keeps a
// sealed segment until the segment leaves the layout, and subscribes again, with backoff, to a
// segment whose subscribe fails or whose consumer closes. The messages it buffers ahead of the
// application count against the client's memory limit (see ClientOptions.MemoryLimitBytes) until
// Receive, ReceiveBatch or Messages returns them, or Close drops them. A QueueConsumer is safe for
// concurrent use.
type QueueConsumer[T any] struct {
	client *Client
	// ws caches the writer schemas of the messages, for AutoConsumeSchema. It lives as long as the
	// consumer, so that a re-created topic does not decode with the schemas of its predecessor.
	ws        *writerSchemas
	schema    *Schema[T]
	opts      QueueConsumerOptions // with the defaults in place
	topic     string               // the resolved topic, set by start
	watch     *dagWatch
	queue     *receiveQueue[T]
	child     *nsChildSpec[T]    // set by asChild for the child of a namespace consumer, nil otherwise
	ns        *queueNamespace[T] // set on a namespace consumer, which has no segments of its own
	subscribe func(segment) (segmentReceiver, error)
	log       log.Logger
	dlq       *dlqForwarder // nil without a dead-letter policy; set by start

	latest      atomic.Pointer[segmentLayout] // the newest layout, which every reconcile converges to
	wake        chan struct{}                 // capacity 1: a reconcile is requested
	retryWanted chan struct{}                 // capacity 1: a subscribe failed and must be retried
	running     atomic.Bool                   // set when the reconcile goroutine starts
	closing     chan struct{}                 // closed by Close
	done        chan struct{}                 // closed when the reconcile goroutine exits
	loops       sync.WaitGroup                // the receive loops
	closers     sync.WaitGroup                // the closes of the consumers of detached segments

	mu      sync.RWMutex
	closed  bool                       // guarded by mu
	segs    map[int64]*segmentConsumer // the segments subscribed or being subscribed; guarded by mu
	backoff *backoff                   // paces the retries of the failed subscribes; guarded by mu

	closeOnce sync.Once
}

// segmentConsumer is one subscribe of a segment and, once it succeeds, the consumer of the segment.
type segmentConsumer struct {
	seg        segment
	ctx        context.Context // ends when the segment is detached or the QueueConsumer closes
	cancel     context.CancelFunc
	subscribed chan struct{} // closed when the subscribe completes
	// err is the failure of the subscribe while the segment was still wanted. It is set before
	// subscribed is closed.
	err error

	// Guarded by the QueueConsumer's mu.
	recv   segmentReceiver // the consumer of the segment, once subscribed
	failed bool            // the subscribe failed, or the consumer closed on its own: retry it
}

// SubscribeQueue subscribes a queue consumer to o.Topic, which it creates if it does not exist,
// or to the topics of o.Namespace (see below). It returns once the topic is resolved and the
// subscribe of each segment has completed. A subscribe that fails because something is not found,
// authentication or authorization fails, the schema is incompatible or the configuration is
// invalid fails SubscribeQueue; the other failures are retried in the background. ctx bounds the
// call; when it has no deadline, the client's operation timeout bounds the resolution of the topic.
//
// With o.Namespace, SubscribeQueue first waits for the set of topics of the namespace, bounded by
// ctx and, when ctx has no deadline, by the client's operation timeout, whose expiry fails it with
// ErrTimeout. Any failure to get the set fails it, such as an http:// or https:// service URL with
// ErrInvalidServiceURL, or a broker without scalable topics with ErrNotSupported. It then
// subscribes to each topic of the set, as above but without creating the topic, concurrently, and
// waits for the first attempt of each, bounded by ctx. Once ctx ends, it cancels those subscribes
// and fails with ctx's error once they have returned. A cancelled subscribe returns once it has
// closed the consumers of the segments that it subscribed, so when the broker does not answer,
// SubscribeQueue may return up to about the client's operation timeout after ctx ends, however
// many topics are subscribing. A topic whose subscribe fails does not fail SubscribeQueue: it is
// retried with backoff until it is attached or leaves the set. A DeadLetter policy fails
// SubscribeQueue with ErrInvalidConfiguration.
func SubscribeQueue[T any](ctx context.Context, c *Client, s *Schema[T],
	o QueueConsumerOptions) (*QueueConsumer[T], error) {
	switch {
	case c == nil:
		return nil, newError(CategoryInvalidConfiguration, "a client is required", nil)
	case o.Subscription == "":
		return nil, newError(CategoryInvalidConfiguration, "a subscription is required", nil)
	case s == nil:
		return nil, newError(CategoryInvalidConfiguration, "a schema is required", nil)
	case o.NackRedeliveryDelay < 0:
		return nil, newError(CategoryInvalidConfiguration, "the nack redelivery delay must not be negative", nil)
	}
	if err := checkTarget(o.Topic, o.Namespace); err != nil {
		return nil, err
	}
	if o.Namespace == nil {
		return subscribeQueueTopic(ctx, c, s, o, nil)
	}
	if o.DeadLetter != nil {
		return nil, newError(CategoryInvalidConfiguration, "a dead-letter policy cannot be used with a namespace", nil)
	}
	// The options of the consumer of each topic derive from these, for the topics that join later
	// too.
	o = snapshotQueueOptions(o)
	return startNamespaceQueue(ctx, c, s, o, topicsWatchDepsFrom(c),
		func(ctx context.Context, topic string, child *nsChildSpec[T]) (*QueueConsumer[T], error) {
			return subscribeQueueTopic(ctx, c, s, queueChildOptions(o, topic), child)
		})
}

// subscribeQueueTopic is SubscribeQueue once the arguments are checked. A non-nil child makes the
// consumer the child of a namespace consumer, whose DAG watch does not create the topic.
func subscribeQueueTopic[T any](ctx context.Context, c *Client, s *Schema[T], o QueueConsumerOptions,
	child *nsChildSpec[T]) (*QueueConsumer[T], error) {
	q := newQueueConsumer(c, s, o, nil)
	if child != nil {
		q.asChild(child)
	}
	l, err := startWatch(ctx, q.watch, c.internals.OperationTimeout)
	if err != nil {
		return nil, err
	}
	if err := q.start(ctx, l); err != nil {
		return nil, err
	}
	return q, nil
}

// newQueueConsumer returns a consumer that is not started, whose segment consumers subscribe
// creates. A nil subscribe subscribes to the segments with v4 consumers.
func newQueueConsumer[T any](c *Client, s *Schema[T], o QueueConsumerOptions,
	subscribe func(segment) (segmentReceiver, error)) *QueueConsumer[T] {
	o = snapshotQueueOptions(o)
	q := &QueueConsumer[T]{
		client:      c,
		ws:          newWriterSchemas(c.fetchWriterSchema),
		schema:      s,
		opts:        o,
		queue:       newReceiveQueue[T](o.ReceiverQueueSize, c.internals.MemLimit),
		subscribe:   subscribe,
		log:         c.internals.Logger.SubLogger(log.Fields{"topic": o.Topic, "subscription": o.Subscription}),
		wake:        make(chan struct{}, 1),
		retryWanted: make(chan struct{}, 1),
		closing:     make(chan struct{}),
		done:        make(chan struct{}),
		segs:        make(map[int64]*segmentConsumer),
		backoff:     newBackoff(subscribeRetryInitial, subscribeRetryMax),
	}
	if q.subscribe == nil {
		q.subscribe = q.subscribeSegment
	}
	q.watch = newDagWatch(depsFrom(c), o.Topic, true, q.onLayout)
	return q
}

// asChild makes q the child of a namespace consumer, as spec says: q puts its messages, stamped,
// into spec.queue, which its Close leaves open, it is not registered with the Client, which the
// namespace consumer is, it has no dead-letter forwarder, and its DAG watch does not create the
// topic. It must be called before the DAG watch starts, and so before start.
func (q *QueueConsumer[T]) asChild(spec *nsChildSpec[T]) {
	q.child = spec
	q.queue = spec.queue
	q.watch.createIfMissing = false
}

// snapshotQueueOptions returns o with the defaults in place, and with copies of what the caller
// may change or share: every segment, including those created after a split, is subscribed with
// the snapshot.
func snapshotQueueOptions(o QueueConsumerOptions) QueueConsumerOptions {
	o = withQueueDefaults(o)
	o.SubscriptionProperties = maps.Clone(o.SubscriptionProperties)
	if o.Decryption != nil {
		dec := *o.Decryption
		o.Decryption = &dec
	}
	if o.DeadLetter != nil {
		dl := *o.DeadLetter
		o.DeadLetter = &dl
	}
	return o
}

// withQueueDefaults returns o with the defaults in place of the settings that are not set.
func withQueueDefaults(o QueueConsumerOptions) QueueConsumerOptions {
	if o.ReceiverQueueSize <= 0 {
		o.ReceiverQueueSize = defaultReceiverQueueSize
	}
	if o.AckGroupTime <= 0 {
		o.AckGroupTime = defaultAckGroupTime
	}
	if o.MaxAckGroupSize == 0 {
		o.MaxAckGroupSize = defaultMaxAckGroupSize
	}
	return o
}

// start applies the initial layout l: it subscribes to the segments of the newest layout and
// waits until each of these subscribes has completed, or until ctx ends. If a subscribe fails in
// a way that retrying cannot fix, it closes the consumer and returns the failure.
func (q *QueueConsumer[T]) start(ctx context.Context, l *segmentLayout) error {
	q.topic = l.topic
	// A test may have set the forwarder already. A child has none: the namespace consumer rejects a
	// dead-letter policy.
	if dl := q.opts.DeadLetter; dl != nil && q.dlq == nil && q.child == nil {
		if dl.Topic == "" {
			t, err := defaultDLQTopic(q.topic)
			if err != nil {
				_ = q.Close()
				return err
			}
			dl.Topic = t
		}
		q.dlq = newDLQForwarder(q.client, *dl, q.topic, q.opts.Subscription)
	}
	// The watch may have passed a newer layout to onLayout already.
	q.offerLayout(l)
	initial := q.reconcile(false)
	q.running.Store(true)
	go q.run()
	if q.child == nil { // the namespace consumer of a child is registered with the Client
		if err := q.client.addChild(q); err != nil {
			_ = q.Close()
			return err
		}
	}
	for _, sc := range initial {
		select {
		case <-sc.subscribed:
		case <-ctx.Done():
			_ = q.Close()
			return ctx.Err()
		}
		if isFatalSubscribeError(sc.err) {
			_ = q.Close()
			return sc.err
		}
	}
	if q.isClosed() {
		// The client was closed meanwhile.
		return errQueueConsumerClosed
	}
	return nil
}

// isFatalSubscribeError reports whether err, the failure of a segment subscribe, fails
// SubscribeQueue because retrying cannot fix it.
func isFatalSubscribeError(err error) bool {
	var e *Error
	if !errors.As(err, &e) {
		return false
	}
	switch e.Category {
	case CategoryNotFound, CategoryAuthentication, CategoryAuthorization, CategoryIncompatibleSchema,
		CategoryInvalidConfiguration:
		return true
	default:
		return false
	}
}

// onLayout is the callback of the DAG watch. It runs on the event goroutine of the watch, so it
// only records the layout and wakes the reconcile goroutine: it never blocks and takes no lock.
func (q *QueueConsumer[T]) onLayout(l *segmentLayout) {
	if q.offerLayout(l) {
		notify(q.wake)
	}
}

// offerLayout makes l the newest layout, unless the newest one is at least as recent. It reports
// whether it did.
func (q *QueueConsumer[T]) offerLayout(l *segmentLayout) bool {
	for {
		cur := q.latest.Load()
		if cur != nil && l.epoch <= cur.epoch {
			return false
		}
		if q.latest.CompareAndSwap(cur, l) {
			return true
		}
	}
}

// notify sends on ch, whose capacity is 1, without blocking: a signal that is already pending
// wakes the receiver as well.
func notify(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// run is the reconcile goroutine. It converges the segment consumers onto the newest layout
// whenever one arrives, and retries the failed subscribes after a backoff, with at most one retry
// pending. Requests that arrive while it is busy are coalesced: one reconcile applies the newest
// layout.
func (q *QueueConsumer[T]) run() {
	defer close(q.done)
	var retry *time.Timer
	defer func() {
		if retry != nil {
			retry.Stop()
		}
	}()
	for {
		var retryC <-chan time.Time
		if retry != nil {
			retryC = retry.C
		}
		select {
		case <-q.closing:
			return
		case <-q.wake:
			q.reconcile(false)
		case <-retryC:
			retry = nil
			q.reconcile(true)
		case <-q.retryWanted:
			if retry == nil {
				q.mu.Lock()
				delay := q.backoff.next()
				q.mu.Unlock()
				q.log.WithField("delay", delay).Info("Retrying the failed segment subscribes after a backoff")
				retry = time.NewTimer(delay)
			}
		}
	}
}

// reconcile converges the segment consumers onto the newest layout: it detaches the segments that
// left the layout, and subscribes to its active and sealed segments that have no consumer and,
// when retryFailed is set, to those whose subscribe failed. It never blocks: the subscribes and
// the closes run on their own goroutines. It returns the subscribes it started.
func (q *QueueConsumer[T]) reconcile(retryFailed bool) []*segmentConsumer {
	l := q.latest.Load()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	wanted := make(map[int64]bool, len(l.active)+len(l.sealed))
	for _, segs := range [][]segment{l.active, l.sealed} {
		for _, seg := range segs {
			wanted[seg.id] = true
		}
	}
	detached := 0
	for id, sc := range q.segs {
		if !wanted[id] {
			delete(q.segs, id)
			q.detachLocked(sc)
			detached++
		}
	}
	var started []*segmentConsumer
	for _, segs := range [][]segment{l.active, l.sealed} {
		for _, seg := range segs {
			if sc := q.segs[seg.id]; sc == nil || (sc.failed && retryFailed) {
				started = append(started, q.subscribeLocked(seg))
			}
		}
	}
	if len(started) > 0 || detached > 0 {
		q.log.WithFields(log.Fields{
			"epoch": l.epoch, "active": len(l.active), "sealed": len(l.sealed),
			"subscribing": len(started), "detached": detached,
		}).Info("Reconciling the segment consumers with the layout")
	}
	return started
}

// detachLocked stops the receive loop of sc and closes its consumer on another goroutine. A
// subscribe that is in flight closes its consumer once it completes.
func (q *QueueConsumer[T]) detachLocked(sc *segmentConsumer) {
	sc.cancel()
	if recv := sc.recv; recv != nil && !sc.failed {
		q.closers.Add(1)
		go func() {
			defer q.closers.Done()
			recv.Close()
		}()
	}
}

// subscribeLocked starts a subscribe of seg on another goroutine.
func (q *QueueConsumer[T]) subscribeLocked(seg segment) *segmentConsumer {
	ctx, cancel := context.WithCancel(context.Background())
	sc := &segmentConsumer{seg: seg, ctx: ctx, cancel: cancel, subscribed: make(chan struct{})}
	q.segs[seg.id] = sc
	go q.attach(sc)
	return sc
}

// attach subscribes to the segment of sc and, if the segment is still wanted, starts its receive
// loop. A failed subscribe is retried after a backoff.
func (q *QueueConsumer[T]) attach(sc *segmentConsumer) {
	recv, err := q.subscribe(sc.seg)
	q.mu.Lock()
	// The outcome counts only if the segment is still wanted: neither was it detached nor did the
	// QueueConsumer close during the subscribe.
	current := !q.closed && q.segs[sc.seg.id] == sc
	if current && err != nil {
		sc.err, sc.failed = err, true
		sc.cancel()
	} else if current {
		sc.recv = recv
		q.loops.Add(1)
		go q.receive(sc)
		if q.allAttachedLocked() {
			q.backoff.reset()
		}
	}
	q.mu.Unlock()
	close(sc.subscribed)
	switch {
	case current && err != nil:
		q.log.WithError(err).WithField("segmentID", sc.seg.id).Warn("Failed to subscribe to a segment")
		notify(q.retryWanted)
	case !current && err == nil:
		// The segment was detached, or the consumer closed, during the subscribe.
		recv.Close()
	}
}

// allAttachedLocked reports whether every segment of the newest layout has a working consumer.
func (q *QueueConsumer[T]) allAttachedLocked() bool {
	l := q.latest.Load()
	for _, segs := range [][]segment{l.active, l.sealed} {
		for _, seg := range segs {
			if sc := q.segs[seg.id]; sc == nil || sc.recv == nil || sc.failed {
				return false
			}
		}
	}
	return true
}

// receive is the receive loop of a segment: it moves the messages of the segment's consumer to the
// queue until the segment is detached, the QueueConsumer closes, or the segment's consumer closes.
// A child stamps each message before it puts it into the queue.
func (q *QueueConsumer[T]) receive(sc *segmentConsumer) {
	defer q.loops.Done()
	for {
		m, err := sc.recv.Receive(sc.ctx)
		if err != nil {
			if sc.ctx.Err() == nil {
				q.segmentLost(sc, err)
			}
			return
		}
		msg := newMessage(m, newMessageID(sc.seg.id, m.ID()), q.topic, q.schema, q.ws)
		if q.dlq != nil && q.dlq.shouldForward(m.RedeliveryCount()) {
			if !q.deadLetter(sc, m, msg.id) {
				return
			}
			continue
		}
		if q.child != nil {
			msg = q.child.stamp(msg)
		}
		if err := q.queue.push(sc.ctx, msg); err != nil {
			return
		}
	}
}

// deadLetter forwards m, which exceeded the maximum redeliveries, to the dead-letter topic and
// acknowledges it. A failed forward negatively acknowledges m, so that it is redelivered and
// forwarded again. It reports false when the segment was detached or the consumer closed, which
// ends the receive loop.
func (q *QueueConsumer[T]) deadLetter(sc *segmentConsumer, m pulsar.Message, id MessageID) bool {
	if err := q.dlq.forward(sc.ctx, m, id); err != nil {
		if sc.ctx.Err() != nil {
			return false
		}
		q.log.WithError(err).WithField("messageID", id.String()).
			Warn("Failed to forward a message to the dead-letter topic, it will be redelivered")
		sc.recv.NackID(m.ID())
		return true
	}
	if err := sc.recv.AckID(m.ID()); err != nil {
		q.log.WithError(err).WithField("messageID", id.String()).
			Warn("Failed to acknowledge a message forwarded to the dead-letter topic")
	}
	return true
}

// segmentLost handles the end of the consumer of sc, which v4 closes on its own when it gives up
// reconnecting: the segment is subscribed again after a backoff.
func (q *QueueConsumer[T]) segmentLost(sc *segmentConsumer, err error) {
	q.mu.Lock()
	current := !q.closed && q.segs[sc.seg.id] == sc
	if current {
		sc.failed = true
		sc.cancel()
	}
	q.mu.Unlock()
	if !current {
		return
	}
	q.log.WithError(err).WithField("segmentID", sc.seg.id).Warn("The consumer of a segment closed, subscribing again")
	sc.recv.Close()
	notify(q.retryWanted)
}

// subscribeSegment subscribes to seg with a v4 Shared consumer. It blocks until the broker accepts
// the consumer or the subscribe fails.
func (q *QueueConsumer[T]) subscribeSegment(seg segment) (segmentReceiver, error) {
	v, err := v5bridge.SubscribeSegment(q.client.v4, segmentConsumerOptions(q.opts, q.schema.v4Schema(), seg),
		v5bridge.SegmentConsumerOptions{})
	if err != nil {
		return nil, fromV4Error(err)
	}
	consumer, ok := v.(pulsar.Consumer)
	if !ok {
		return nil, newError(CategoryUnknown, fmt.Sprintf("unexpected segment consumer type %T", v), nil)
	}
	return v4SegmentConsumer{consumer}, nil
}

// segmentConsumerOptions returns the v4 options of the consumer of seg, derived from the user's
// options o, with the defaults in place, and the v4 schema s.
func segmentConsumerOptions(o QueueConsumerOptions, s pulsar.Schema, seg segment) pulsar.ConsumerOptions {
	v := pulsar.ConsumerOptions{
		Topic:                       seg.attachTopic,
		SubscriptionName:            o.Subscription,
		Type:                        pulsar.Shared,
		SubscriptionInitialPosition: o.InitialPosition.toV4(),
		SubscriptionProperties:      maps.Clone(o.SubscriptionProperties),
		Properties:                  segmentProperties(nil, seg.legacy),
		// The consumer prefetches up to ReceiverQueueSize messages, and charges them to the client's
		// memory limit until it hands them on, shrinking its queue while the usage is near the limit.
		ReceiverQueueSize:                 o.ReceiverQueueSize,
		EnableAutoScaledReceiverQueueSize: true,
		AckGroupingOptions:                &pulsar.AckGroupingOptions{MaxTime: o.AckGroupTime, MaxSize: o.MaxAckGroupSize},
		// Ack acknowledges only the message it names, also in a batch (see batchIndexAckID).
		EnableBatchIndexAcknowledgment: true,
		NackRedeliveryDelay:            o.NackRedeliveryDelay,
		NackBackoffPolicy:              o.NackBackoffPolicy,
		PriorityLevel:                  o.PriorityLevel,
		Schema:                         s,
		// DLQ and RetryEnable stay unset: v4 would derive the dead-letter topic from the name of
		// the segment, so the V5 consumer handles dead letters itself.
	}
	if o.Name != "" {
		v.Name = fmt.Sprintf("%s-seg-%d", o.Name, seg.id)
	}
	if o.Decryption != nil {
		// v4 writes the MessageCrypto it creates through this pointer: give each segment its own
		// copy, so that concurrent subscribes do not race and the user's settings stay unchanged.
		dec := *o.Decryption
		v.Decryption = &dec
	}
	return v
}

// Receive returns the next message, and waits until one arrives, ctx ends or the consumer is
// closed. It fails with ctx's error, or with ErrAlreadyClosed once the consumer is closed.
func (q *QueueConsumer[T]) Receive(ctx context.Context) (*Message[T], error) {
	return q.queue.pop(ctx)
}

// ReceiveBatch waits until at least one message has arrived, then returns the messages that have
// arrived, up to maxMessages, which must be positive. It fails as Receive does.
func (q *QueueConsumer[T]) ReceiveBatch(ctx context.Context, maxMessages int) ([]*Message[T], error) {
	return q.queue.popBatch(ctx, maxMessages)
}

// Messages returns an iterator over the messages that Receive returns. The iteration stops after
// yielding the first error, such as ctx's error or ErrAlreadyClosed.
func (q *QueueConsumer[T]) Messages(ctx context.Context) iter.Seq2[*Message[T], error] {
	return func(yield func(*Message[T], error) bool) {
		for {
			m, err := q.Receive(ctx)
			if !yield(m, err) || err != nil {
				return
			}
		}
	}
}

// Ack acknowledges the message with id, which may also come from another client, such as Java's,
// through Bytes and ParseMessageID. Only that message is acknowledged, also when it is one message
// of a batch, provided that the broker acknowledges at batch-index level, as it does by default:
// the other messages of the batch are still redelivered unless they are acknowledged too. A
// restored id whose batch size is unknown (0) still acknowledges the whole entry, and a broker with
// batch-index acknowledgment disabled may ignore the acknowledgment of part of a batch and
// redeliver the message. Acknowledgments are sent in groups (see AckGroupTime) without waiting for
// the broker, so a nil error does not mean that the broker has recorded it. The id of a message
// whose segment is no longer attached is dropped without an error: the message is either gone or
// will be redelivered. Ack fails with ctx's error if ctx has ended, and with ErrAlreadyClosed once
// the consumer is closed.
//
// With QueueConsumerOptions.Namespace, Ack acknowledges the message on the consumer of its topic,
// which the id names, also once restored by ParseMessageID. The id of a message whose topic has no
// consumer, as when the topic left the set, also while Ack runs, or when its subscribe has not
// succeeded yet, is dropped without an error. An id that names no topic, such as the zero id, a
// sentinel or an id of a consumer of one topic, fails with ErrInvalidConfiguration.
func (q *QueueConsumer[T]) Ack(ctx context.Context, id MessageID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if q.ns != nil {
		return q.ns.ack(ctx, id)
	}
	recv, err := q.receiverOf(id)
	if recv == nil {
		return err
	}
	if err := recv.AckID(batchIndexAckID(segmentAckID(id.v4ID()))); err != nil {
		if again, _ := q.receiverOf(id); again != recv {
			// The segment was detached meanwhile.
			return nil
		}
		return fromV4Error(err)
	}
	return nil
}

// AckWithTxn acknowledges the message with id in txn, as Ack does, but waits for the broker to
// record the acknowledgment as part of the transaction, and has it take effect when txn commits.
// If txn aborts, the message is not acknowledged and the broker redelivers it, as with a message
// that is negatively acknowledged. The acknowledgment is not grouped.
//
// AckWithTxn returns nil once the broker has recorded the acknowledgment in txn. It also returns
// nil, without acknowledging, when the segment of the message has left the layout of the topic,
// before or during the call, as do a sentinel and the id of a segment that the topic does not
// have: the controller removes a segment only once every subscription has acknowledged all its
// messages, so the message cannot be redelivered. Otherwise the message can be redelivered, and
// AckWithTxn fails, so that the application aborts txn: with ErrNotConnected while the segment has
// no working consumer, as while its consumer, lost, is subscribed again, or when that consumer is
// lost during the call, and otherwise with the broker's error, such as ErrTransactionConflict.
// Unlike Ack, it does not drop the id of a message whose segment is still in the layout.
//
// The arguments are checked first: a nil txn, a Transaction that Client.NewTransaction did not
// make, or the zero id fails with ErrInvalidConfiguration. Then an ended ctx fails with ctx's
// error, a txn that is not open with ErrTransactionConflict, and a closed consumer with
// ErrAlreadyClosed. ctx is checked only before the acknowledgment is sent: AckWithTxn then waits
// for the broker whatever ctx does, for up to about twice the client's operation timeout, which
// bounds both adding the subscription to txn and the broker's answer.
//
// With QueueConsumerOptions.Namespace, AckWithTxn acknowledges the message on the consumer of its
// topic, as Ack does, after the checks above. It returns nil, without acknowledging, when the
// topic has left the set, before or during the call. While the topic is in the set but has no
// consumer, as while its subscribe has not succeeded yet, or when the topic left the set and
// joined it again during the call, it fails with ErrNotConnected, since the message will be
// redelivered. An id that names no topic fails with ErrInvalidConfiguration.
func (q *QueueConsumer[T]) AckWithTxn(ctx context.Context, id MessageID, txn *Transaction) error {
	if err := checkTransaction(txn); err != nil {
		return err
	}
	if id.v4ID() == nil {
		return newError(CategoryInvalidConfiguration, "the message id must not be the zero MessageID", nil)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := txn.checkOpen(); err != nil {
		return err
	}
	if q.ns != nil {
		return q.ns.ackWithTxn(ctx, id, txn)
	}
	recv, err := q.txnReceiverOf(id)
	if recv == nil {
		return err
	}
	if err := recv.AckIDWithTxn(batchIndexAckID(segmentAckID(id.v4ID())), txn.v4); err != nil {
		again, againErr := q.txnReceiverOf(id)
		switch {
		case again == recv:
			return fromV4Error(err)
		case errors.Is(againErr, ErrAlreadyClosed):
			return newError(CategoryAlreadyClosed, "the consumer closed during the acknowledgment", err)
		case again == nil && againErr == nil:
			return nil // the segment left the layout meanwhile
		default:
			return newError(CategoryNotConnected,
				fmt.Sprintf("the consumer of segment %d was lost during the acknowledgment", id.segment()), err)
		}
	}
	return nil
}

// Nack negatively acknowledges the message with id: the message is redelivered after
// NackRedeliveryDelay, or the delay of NackBackoffPolicy. The id of a message whose segment is no
// longer attached is ignored, as is any id once the consumer is closed. With
// QueueConsumerOptions.Namespace, Nack goes to the consumer of the topic of the message, and the
// id of a message whose topic has no consumer, or an id that names no topic, is ignored too.
func (q *QueueConsumer[T]) Nack(id MessageID) {
	if q.ns != nil {
		q.ns.nack(id)
		return
	}
	if recv, _ := q.receiverOf(id); recv != nil {
		recv.NackID(segmentAckID(id.v4ID()))
	}
}

// segmentAckID returns the id that the consumer of the segment of a message acknowledges, given the
// v4 id v4 of the message. That consumer has a single partition consumer, at index 0, to which it
// routes an id by its partition index, which an id from another client may set otherwise: Java
// sets -1 for a message of a segment topic, which is not partitioned, and the index of the
// partition for a legacy segment. Such an id is copied with partition index 0.
func segmentAckID(v4 pulsar.MessageID) pulsar.MessageID {
	if v4.PartitionIdx() == 0 {
		return v4
	}
	var data pb.MessageIdData
	if err := proto.Unmarshal(v4.Serialize(), &data); err != nil {
		return v4
	}
	data.Partition = proto.Int32(0)
	b, err := proto.Marshal(&data)
	if err != nil {
		return v4
	}
	id, err := pulsar.DeserializeMessageID(b)
	if err != nil {
		return v4
	}
	return id
}

// batchIndexAckID returns the id that the consumer of a segment acknowledges for the v4 id v4,
// which segmentAckID returned. The consumer acknowledges at batch-index level, through the batch
// tracker that the ids it returns share; an id without one, as an id restored with ParseMessageID,
// would acknowledge the whole batch, so that the siblings that were not processed would never be
// redelivered. Such an id that names one message of a batch gets a tracker of its own instead.
func batchIndexAckID(v4 pulsar.MessageID) pulsar.MessageID {
	if v, ok := v5bridge.BatchIndexAckID(v4); ok {
		if id, ok := v.(pulsar.MessageID); ok {
			return id
		}
	}
	return v4
}

// receiverOf returns the consumer of the segment of id, or nil if the segment has no working
// consumer or id is not the id of a message. It fails once the QueueConsumer is closed.
func (q *QueueConsumer[T]) receiverOf(id MessageID) (segmentReceiver, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return nil, errQueueConsumerClosed
	}
	if id.v4ID() == nil {
		return nil, nil
	}
	if sc := q.segs[id.segment()]; sc != nil && sc.recv != nil && !sc.failed {
		return sc.recv, nil
	}
	return nil, nil
}

// txnReceiverOf returns the consumer of the segment of id, a message id that is not zero, for an
// acknowledgment in a transaction, which must not drop the id of a message that can be
// redelivered. It returns nil and no error only if the segment is not in the layout: the
// controller prunes a sealed segment from the layout once its retention has passed and every
// subscription has acknowledged all its messages, and then deletes its topic, so none of them can
// be redelivered. It fails with ErrNotConnected while the segment, in the layout, has no working
// consumer: the subscribe of the segment is in flight, or its consumer was lost and waits to be
// subscribed again, or the newest layout has added it and reconcile has not subscribed it yet. It
// fails with ErrAlreadyClosed once the QueueConsumer is closed.
func (q *QueueConsumer[T]) txnReceiverOf(id MessageID) (segmentReceiver, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return nil, errQueueConsumerClosed
	}
	seg := id.segment()
	sc := q.segs[seg]
	switch l := q.latest.Load(); {
	case sc != nil && sc.recv != nil && !sc.failed:
		return sc.recv, nil
	case sc != nil || l != nil && l.contains(seg):
		return nil, newError(CategoryNotConnected, fmt.Sprintf("segment %d has no working consumer", seg), nil)
	default:
		return nil, nil
	}
}

func (q *QueueConsumer[T]) isClosed() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.closed
}

// Subscription returns the name of the subscription.
func (q *QueueConsumer[T]) Subscription() string { return q.opts.Subscription }

// Topic returns the canonical name of the topic, as resolved by the broker, or, with
// QueueConsumerOptions.Namespace, "namespace://" followed by the name of the namespace.
func (q *QueueConsumer[T]) Topic() string { return q.topic }

// Name returns the consumer name from the options, which is empty when none was set.
func (q *QueueConsumer[T]) Name() string { return q.opts.Name }

// Close stops receiving, closes the consumers of the segments, which send the pending
// acknowledgments first, and stops following the layout of the topic. Close never acknowledges
// anything on the application's behalf: the messages received but not acknowledged are
// redelivered to the other consumers of the subscription. Afterwards Receive and Ack fail with
// ErrAlreadyClosed. Close is idempotent.
//
// With QueueConsumerOptions.Namespace, Close stops watching the namespace and drops the messages
// in the queue, then closes the consumer of each topic as above, concurrently, and cancels the
// subscribes of topics in flight, which it waits for. A cancelled subscribe returns once it has
// closed the consumers of the segments that it subscribed, so when the broker does not answer,
// Close may wait for the subscribes in flight up to about the client's operation timeout, for all
// the topics concurrently.
func (q *QueueConsumer[T]) Close() error {
	q.closeOnce.Do(func() {
		if q.ns != nil {
			q.ns.close()
			return
		}
		q.mu.Lock()
		q.closed = true
		recvs := make([]segmentReceiver, 0, len(q.segs))
		for _, sc := range q.segs {
			sc.cancel() // releases its receive loop from Receive
			if sc.recv != nil && !sc.failed {
				recvs = append(recvs, sc.recv)
			}
		}
		q.segs = nil
		q.mu.Unlock()
		close(q.closing)
		if q.child == nil {
			// Releases the receive loops blocked in push, and the callers of Receive. Those loops of a
			// child, which leaves the namespace consumer's queue open, end through their segments'
			// contexts, cancelled above or as the segments were detached.
			q.queue.close()
		}
		q.watch.close()
		if q.running.Load() {
			<-q.done
		}
		q.loops.Wait()
		if q.dlq != nil {
			// No receive loop is left to forward.
			q.dlq.close()
		}
		var wg sync.WaitGroup
		for _, r := range recvs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r.Close()
			}()
		}
		wg.Wait()
		q.closers.Wait()
		if q.child == nil {
			q.client.removeChild(q)
		}
	})
	return nil
}

func (q *QueueConsumer[T]) closeByClient() { _ = q.Close() }
