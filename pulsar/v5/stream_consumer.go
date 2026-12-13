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
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// streamConsumerCount numbers the stream consumers of the process, which gives each one its uid.
var streamConsumerCount atomic.Uint64

var errStreamConsumerClosed = newError(CategoryAlreadyClosed, "the consumer is closed", nil)

// defaultDrainWarnInterval is how often a drain that waits for the application warns.
const defaultDrainWarnInterval = 10 * time.Second

// StreamConsumerOptions configures a StreamConsumer.
type StreamConsumerOptions struct {
	// Topic is the topic to consume. Exactly one of Topic and Namespace must be set.
	Topic string
	// Namespace, when set, subscribes to every scalable topic of a namespace whose properties hold
	// every pair of its PropertyFilters, as topics join and leave the namespace or start or stop
	// matching (PIP-468). Exactly one of Topic and Namespace must be set. It requires a pulsar:// or
	// pulsar+ssl:// service URL.
	//
	// The consumer runs a stream consumer of each topic with these options, which never creates its
	// topic and is named <Name>-<local name of the topic>. They put their messages into the one queue
	// of the consumer, of ReceiverQueueSize messages, which keeps the order of each key within each
	// topic. Message.Topic returns the topic of the message, and Topic returns "namespace://"
	// followed by the name of the namespace. A topic whose subscribe fails is retried with backoff
	// until it is attached or leaves the set. A topic that leaves the set is detached without
	// acknowledging anything; the messages that it has already put into the queue are still
	// received. A namespace that does not exist is not an error: the broker does not check it, and
	// the consumer starts with no topics.
	Namespace *NamespaceSelector
	// Subscription is the name of the subscription, among whose consumers the topic's controller
	// assigns the segments of the topic. It is required.
	Subscription string
	// Name identifies the consumer to the topic's controller, which gives a consumer that
	// reconnects under the same name its segments back within a grace period. The consumer of
	// each segment is named <Name>-seg-<segment id>, and with Namespace, the consumer of each topic
	// is named <Name>-<local name of the topic>. "" means a generated name: "v5-stream-" followed by
	// 8 random characters.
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
	// ReadCompacted reads the compacted view of the segments that the consumer owns alone. A
	// segment that it shares with other consumers is read in full, since the broker does not
	// support compacted reads for such a subscription.
	ReadCompacted bool
	// ReplicateSubscriptionState replicates the state of the subscription to the other clusters
	// of the topic's geo-replication.
	ReplicateSubscriptionState bool
	// Decryption, when set, decrypts end-to-end encrypted payloads.
	Decryption *MessageDecryptionInfo
}

// streamReceiver is the consumer of one segment of a stream consumer. v4SegmentConsumer implements
// it.
type streamReceiver interface {
	Receive(ctx context.Context) (pulsar.Message, error)
	AckID(pulsar.MessageID) error
	AckIDCumulative(pulsar.MessageID) error
	// AckIDWithTxn acknowledges the message in txn, and waits for the broker's answer.
	AckIDWithTxn(id pulsar.MessageID, txn pulsar.Transaction) error
	// AckIDCumulativeWithTxn acknowledges every message up to id in txn, and waits for the broker's
	// answer.
	AckIDCumulativeWithTxn(id pulsar.MessageID, txn pulsar.Transaction) error
	Close()
}

var _ streamReceiver = v4SegmentConsumer{}

// streamSession is the controller session of a stream consumer. *assignmentSession implements it.
type streamSession interface{ close() }

var _ streamSession = (*assignmentSession)(nil)

// StreamConsumer receives the messages of a scalable topic with per-key order. The topic's
// controller assigns the segments of the topic among the consumers of the subscription: the
// consumer reads a segment that it owns alone in order, and receives the messages of the keys
// whose entry buckets it was given from a segment that it shares with other consumers. When the
// controller moves a segment to other consumers, or changes whether the consumer shares it, the
// consumer stops receiving from the segment at once but releases it only once the application has
// acknowledged every message that the segment put into the consumer's queue, which keeps the order
// of each key across the move: a consumer that stops acknowledging holds up the move. The id of
// each message carries a position for every segment of the consumer (see AckCumulative). The
// messages it buffers ahead of the application count against the client's memory limit (see
// ClientOptions.MemoryLimitBytes) until Receive, ReceiveBatch or Messages returns them, or Close
// drops them. A StreamConsumer is safe for concurrent use.
type StreamConsumer[T any] struct {
	client *Client
	// ws caches the writer schemas of the messages, for AutoConsumeSchema. It lives as long as the
	// consumer, so that a re-created topic does not decode with the schemas of its predecessor.
	ws        *writerSchemas
	schema    *Schema[T]
	opts      StreamConsumerOptions // with the defaults and the effective name in place
	created   time.Time             // when SubscribeStream began, which bounds the retries of start
	uid       uint64                // identifies the consumer in the process, from 1; see MessageID.consumer
	topic     string                // the resolved topic, set by start
	queue     *receiveQueue[T]
	child     *nsChildSpec[T]     // set by asChild for the child of a namespace consumer, nil otherwise
	ns        *streamNamespace[T] // set on a namespace consumer, which has no session and no segments
	subscribe func(assignedSegment) (streamReceiver, error)
	session   streamSession // nil until SubscribeStream sets it
	log       log.Logger

	latest      atomic.Pointer[assignment] // the newest assignment, which every round converges to
	wake        chan struct{}              // capacity 1: a newer assignment arrived
	retryWanted chan struct{}              // capacity 1: a segment was lost, subscribe it again
	started     chan struct{}              // closed once start succeeds, which starts the receive loops
	running     atomic.Bool                // set when the reconcile goroutine starts
	closing     chan struct{}              // closed by Close
	done        chan struct{}              // closed when the reconcile goroutine exits
	tasks       sync.WaitGroup             // the subscribes, the drains and the receive loops
	// drainWarnInterval is how often a drain that waits for the application warns.
	drainWarnInterval time.Duration

	mu     sync.Mutex
	closed bool // guarded by mu
	// segs are the segments attached or being subscribed, and draining those being drained; a
	// segment is in one of them at most. Guarded by mu.
	segs     map[int64]*streamSegment
	draining map[int64]*streamSegment
	attaches uint64      // the number of subscribes started, which numbers the incarnations; guarded by mu
	enqueued uint64      // the number of messages put into the queue, which numbers them; guarded by mu
	applied  *assignment // the assignment of the last round; guarded by mu
	// released are the incarnations that put messages into the queue and whose drain completed: every
	// message that they put was acknowledged before their consumers closed. An acknowledgment in a
	// transaction skips their positions. It holds one entry per such drain for the life of the
	// consumer. Guarded by mu.
	released map[uint64]struct{}

	closeOnce sync.Once
}

// streamSegment is one subscribe of a segment and, once it succeeds, the consumer of the segment
// and what has been delivered from it. Each subscribe of a segment is a distinct incarnation of it,
// which acknowledges only the messages that it delivered.
type streamSegment struct {
	seg         assignedSegment
	incarnation uint64 // unique among the subscribes of the StreamConsumer
	// ctx ends when delivery from the segment stops: the receive loop ends, and a message it has
	// received but not put into the queue is dropped.
	ctx        context.Context
	cancel     context.CancelFunc
	subscribed chan struct{} // closed when the subscribe completes
	// drained is closed, under the StreamConsumer's mu, once a draining segment has nothing left to
	// acknowledge: its consumer may close.
	drained chan struct{}

	// Guarded by the StreamConsumer's mu.
	recv     streamReceiver // the consumer of the segment, once subscribed
	err      error          // the failure of the subscribe, or why the consumer was lost
	failed   bool           // the subscribe failed, or the consumer was lost: subscribe again
	draining bool           // delivery has stopped, and the consumer closes once drained
	// delivered is the id of the latest message put into the queue from the segment, nil if none.
	delivered pulsar.MessageID
	// highest is the id of the highest message put into the queue from a segment that the consumer
	// owns alone, nil if none. Once the broker replays the segment, as after a reconnect of its
	// consumer, it is above delivered until the replay catches up.
	highest pulsar.MessageID
	// unacked are the messages put into the queue from a shared segment and not yet acknowledged,
	// by position. A message delivered again while unacknowledged has one entry, for its latest
	// delivery.
	unacked map[positionKey]unackedMessage
	// acked is the last position acknowledged cumulatively on a segment that the consumer owns
	// alone, nil if none since delivery from the segment last went backwards.
	acked pulsar.MessageID
	// txnAcked is the last position acknowledged cumulatively in a transaction on a segment that the
	// consumer owns alone, nil if none since delivery from the segment last went backwards. It is
	// kept apart from acked, so that a plain acknowledgment of the position is still sent, which
	// takes effect if the transaction aborts.
	txnAcked pulsar.MessageID
	// txnAckedBy is the transaction of the acknowledgment that set txnAcked, nil when txnAcked is.
	txnAckedBy pulsar.Transaction
	// inflightAcks is the number of AckCumulative and AckCumulativeWithTxn calls whose v4
	// acknowledgments for the segment have not returned yet.
	inflightAcks int
}

// positionKey is the position of a message in its segment, which compareV4 orders.
type positionKey struct {
	ledger, entry int64
	batch         int32
}

func positionOf(id pulsar.MessageID) positionKey {
	return positionKey{ledger: id.LedgerID(), entry: id.EntryID(), batch: id.BatchIdx()}
}

// unackedMessage is a message put into the queue from a shared segment and not yet acknowledged.
type unackedMessage struct {
	id       pulsar.MessageID // as last delivered
	sequence uint64           // the sequence of its last delivery, as in MessageID
}

// streamAck is what one AckCumulative or AckCumulativeWithTxn call sends to the consumer of a
// segment.
type streamAck struct {
	sc   *streamSegment
	recv streamReceiver
	upTo pulsar.MessageID   // on a segment owned alone, the position to acknowledge cumulatively
	msgs []unackedMessage   // on a shared segment, the messages to acknowledge one by one, in order
	txn  pulsar.Transaction // the transaction of the acknowledgments, nil for plain ones
	err  error              // the first failure of the v4 acknowledgments
	// failed are the messages of msgs whose acknowledgment in txn failed.
	failed []unackedMessage
	// prevTxnAcked and prevTxnAckedBy are, for upTo in txn, the mark of sc before upTo replaced it.
	prevTxnAcked   pulsar.MessageID
	prevTxnAckedBy pulsar.Transaction
}

// SubscribeStream subscribes a stream consumer to o.Topic, which it creates if it does not exist,
// or to the topics of o.Namespace (see below). It registers the consumer with the topic's
// controller, and fails if that fails, then returns once every segment that the controller assigns
// to the consumer is attached. A subscribe of a segment that fails because something is not found,
// authentication or authorization fails, the schema is incompatible or the configuration is
// invalid fails SubscribeStream at once. Other failures, such as a segment still attached to
// another consumer during a rebalance, are retried with backoff until the client's operation
// timeout has elapsed since the call began, which fails SubscribeStream with the last failure.
// Once ctx ends, SubscribeStream fails with ctx's error, but ctx is checked only between the
// subscribe attempts: a subscribe in flight completes first, which the operation timeout bounds,
// and so does the wait for the controller's reply to the unsubscribe when it fails, so it may
// return up to about two operation timeouts after ctx ends.
// No message is received before SubscribeStream returns.
//
// With o.Namespace, SubscribeStream first waits for the set of topics of the namespace, bounded by
// ctx and, when ctx has no deadline, by the client's operation timeout, whose expiry fails it with
// ErrTimeout. Any failure to get the set fails it, such as an http:// or https:// service URL with
// ErrInvalidServiceURL, or a broker without scalable topics with ErrNotSupported. It then
// subscribes to each topic of the set, as above but without creating the topic, concurrently, and
// waits for the first attempt of each, bounded by ctx. Once ctx ends, it cancels those subscribes
// and fails with ctx's error once they have returned: as above, a subscribe checks ctx only between
// its steps, so when the broker does not answer, SubscribeStream may return up to about two
// operation timeouts after ctx ends, however many topics are subscribing. A topic whose subscribe
// fails does not fail SubscribeStream: it is retried with backoff until it is attached or leaves
// the set.
func SubscribeStream[T any](ctx context.Context, c *Client, s *Schema[T],
	o StreamConsumerOptions) (*StreamConsumer[T], error) {
	switch {
	case c == nil:
		return nil, newError(CategoryInvalidConfiguration, "a client is required", nil)
	case o.Subscription == "":
		return nil, newError(CategoryInvalidConfiguration, "a subscription is required", nil)
	case s == nil:
		return nil, newError(CategoryInvalidConfiguration, "a schema is required", nil)
	}
	if err := checkTarget(o.Topic, o.Namespace); err != nil {
		return nil, err
	}
	if o.Namespace == nil {
		return subscribeStreamTopic(ctx, c, s, o, nil)
	}
	// The options of the consumer of each topic derive from these, including the generated name,
	// for the topics that join later too.
	o = snapshotStreamOptions(o)
	return startNamespaceStream(ctx, c, s, o, topicsWatchDepsFrom(c),
		func(ctx context.Context, topic string, child *nsChildSpec[T]) (*StreamConsumer[T], error) {
			return subscribeStreamTopic(ctx, c, s, streamChildOptions(o, topic), child)
		})
}

// subscribeStreamTopic is SubscribeStream once the arguments are checked. A non-nil child makes the
// consumer the child of a namespace consumer, whose controller session does not create the topic.
func subscribeStreamTopic[T any](ctx context.Context, c *Client, s *Schema[T], o StreamConsumerOptions,
	child *nsChildSpec[T]) (*StreamConsumer[T], error) {
	consumer := newStreamConsumer(c, s, o, nil, nil)
	if child != nil {
		consumer.asChild(child)
	}
	session := newAssignmentSession(c, o.Topic, o.Subscription, consumer.Name(),
		pb.ScalableConsumerType_STREAM, consumer.onAssignment)
	session.createIfMissing = child == nil
	consumer.session = session
	topic, initial, err := session.start(ctx)
	if err == nil {
		err = consumer.start(ctx, topic, initial)
	}
	if err != nil {
		_ = consumer.Close()
		return nil, err
	}
	return consumer, nil
}

// newStreamConsumer returns a consumer that is not started, whose segment consumers subscribe
// creates and whose controller session is session. A nil subscribe subscribes to the segments
// with v4 consumers.
func newStreamConsumer[T any](c *Client, s *Schema[T], o StreamConsumerOptions,
	subscribe func(assignedSegment) (streamReceiver, error), session streamSession) *StreamConsumer[T] {
	o = snapshotStreamOptions(o)
	consumer := &StreamConsumer[T]{
		client:    c,
		ws:        newWriterSchemas(c.fetchWriterSchema),
		schema:    s,
		opts:      o,
		created:   time.Now(),
		uid:       streamConsumerCount.Add(1),
		queue:     newReceiveQueue[T](o.ReceiverQueueSize, c.internals.MemLimit),
		subscribe: subscribe,
		session:   session,
		log: c.internals.Logger.SubLogger(log.Fields{
			"topic": o.Topic, "subscription": o.Subscription, "consumerName": o.Name,
		}),
		wake:              make(chan struct{}, 1),
		retryWanted:       make(chan struct{}, 1),
		started:           make(chan struct{}),
		closing:           make(chan struct{}),
		done:              make(chan struct{}),
		drainWarnInterval: defaultDrainWarnInterval,
		segs:              make(map[int64]*streamSegment),
		draining:          make(map[int64]*streamSegment),
		released:          make(map[uint64]struct{}),
	}
	if consumer.subscribe == nil {
		consumer.subscribe = consumer.subscribeSegment
	}
	return consumer
}

// asChild makes s the child of a namespace consumer, as spec says: s puts its messages, stamped,
// into spec.queue, which its Close leaves open, and it is not registered with the Client, which
// the namespace consumer is. It must be called before start.
func (s *StreamConsumer[T]) asChild(spec *nsChildSpec[T]) {
	s.child = spec
	s.queue = spec.queue
}

// snapshotStreamOptions returns o with the defaults in place, and with copies of what the caller
// may change or share: every segment, including those assigned later, is subscribed with the
// snapshot.
func snapshotStreamOptions(o StreamConsumerOptions) StreamConsumerOptions {
	o = withStreamDefaults(o)
	o.SubscriptionProperties = maps.Clone(o.SubscriptionProperties)
	if o.Decryption != nil {
		dec := *o.Decryption
		o.Decryption = &dec
	}
	return o
}

// withStreamDefaults returns o with the defaults in place of the settings that are not set,
// including a generated name.
func withStreamDefaults(o StreamConsumerOptions) StreamConsumerOptions {
	if o.Name == "" {
		o.Name = "v5-stream-" + strings.ToLower(rand.Text()[:8])
	}
	if o.ReceiverQueueSize <= 0 {
		o.ReceiverQueueSize = defaultReceiverQueueSize
	}
	if o.AckGroupTime <= 0 {
		o.AckGroupTime = defaultAckGroupTime
	}
	return o
}

// onAssignment is the callback of the controller session. It runs on the session's event
// goroutine, so it only records the assignment and wakes the reconcile goroutine: it never
// blocks and takes no lock.
func (s *StreamConsumer[T]) onAssignment(a *assignment) {
	if s.offer(a) {
		notify(s.wake)
	}
}

// offer makes a the newest assignment, unless the newest one has a higher epoch. An equal epoch
// replaces it, since a rebalance keeps the layout epoch. It reports whether it did.
func (s *StreamConsumer[T]) offer(a *assignment) bool {
	for {
		cur := s.latest.Load()
		if cur != nil && a.epoch < cur.epoch {
			return false
		}
		if s.latest.CompareAndSwap(cur, a) {
			return true
		}
	}
}

// start attaches every segment of the newest assignment, then starts delivering. topic is the
// resolved topic and initial the session's initial assignment. If a subscribe fails in a way that
// retrying cannot fix, ctx ends, or the retries outlast the client's operation timeout, start
// closes the consumer and returns the failure; it returns only once no subscribe is in flight.
func (s *StreamConsumer[T]) start(ctx context.Context, topic string, initial *assignment) error {
	s.topic = topic
	// A session passes the initial assignment, and any newer one, to onAssignment before its start
	// returns. The initial assignment stands in only when none was offered, so that it never
	// replaces a newer one of the same epoch.
	s.latest.CompareAndSwap(nil, initial)
	if err := s.attachAll(ctx); err != nil {
		_ = s.Close()
		return err
	}
	close(s.started)
	s.running.Store(true)
	go s.run()
	if s.child != nil {
		return nil // the namespace consumer is registered with the Client
	}
	if err := s.client.addChild(s); err != nil {
		_ = s.Close()
		return err
	}
	return nil
}

// receive is the receive loop of a segment. Once start has succeeded, it moves the messages of
// the segment's consumer to the queue until delivery from the segment stops or the segment's
// consumer closes, which loses the segment. A child stamps each message as it enters the queue.
func (s *StreamConsumer[T]) receive(sc *streamSegment) {
	defer s.tasks.Done()
	select {
	case <-s.started:
	case <-sc.ctx.Done():
		return
	}
	for {
		m, err := sc.recv.Receive(sc.ctx)
		if err != nil {
			if sc.ctx.Err() == nil {
				// The segment's consumer closed on its own: v4 gave up reconnecting.
				s.segmentLost(sc, err)
			}
			return
		}
		ok, err := s.queue.pushWith(sc.ctx, func() *Message[T] {
			msg := s.build(sc, m)
			if msg != nil && s.child != nil {
				// With the queue's lock held, as the namespace consumer's order is the queue's, and
				// after build has released mu.
				msg = s.child.stamp(msg)
			}
			return msg
		})
		if err != nil || !ok {
			return
		}
	}
}

// build returns the message to put into the queue for m, received from sc. The queue calls it
// with its lock held, so the queue's order is the order of delivery: build numbers m with the next
// sequence, records it as the latest message delivered from sc, and as the highest one when sc is
// owned alone, and stamps it with the position vector. Once delivery from sc has stopped, as when
// sc drains, build returns nil, which drops m: m stays unacknowledged, for the next owner of the
// segment.
func (s *StreamConsumer[T]) build(sc *streamSegment, m pulsar.Message) *Message[T] {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sc.ctx.Err() != nil {
		return nil
	}
	id := m.ID()
	if sc.delivered != nil && compareV4(id, sc.delivered) <= 0 {
		// Delivery went backwards, as when the broker redelivers the messages of the segment: an
		// acknowledgment issued before may not have taken effect, so none is skipped any more.
		sc.acked, sc.txnAcked, sc.txnAckedBy = nil, nil, nil
	}
	sc.delivered = id
	s.enqueued++
	if !sc.seg.shared() && compareV4(id, sc.highest) > 0 { // a nil highest sorts before every id
		sc.highest = id
	}
	if sc.seg.shared() {
		if sc.unacked == nil {
			sc.unacked = make(map[positionKey]unackedMessage)
		}
		// A message delivered again replaces its entry, so that it is acknowledged once, and only
		// once the application has received its latest delivery.
		sc.unacked[positionOf(id)] = unackedMessage{id: id, sequence: s.enqueued}
	}
	positions, incarnations := s.vectorLocked()
	mid := newStreamMessageID(sc.seg.id, id, positions)
	mid.incarnations, mid.sequence, mid.consumer = incarnations, s.enqueued, s.uid
	return newMessage(m, mid, s.topic, s.schema, s.ws)
}

// vectorLocked returns a snapshot of the position vector and the incarnation of the segment that
// each position comes from. For each attached or draining segment, the vector holds the id of the
// latest message put into the queue from a shared segment, and of the highest one from a segment
// owned alone: the consumer of such a segment receives it in order, so every message up to the
// highest one has been put into the queue, also when the broker replays the segment. A lost
// segment has left the vector, as has a drained one once its consumer is closed.
func (s *StreamConsumer[T]) vectorLocked() (map[int64]pulsar.MessageID, map[int64]uint64) {
	n := len(s.segs) + len(s.draining)
	positions, incarnations := make(map[int64]pulsar.MessageID, n), make(map[int64]uint64, n)
	add := func(sc *streamSegment) {
		pos := sc.highest
		if sc.seg.shared() {
			pos = sc.delivered
		}
		if pos != nil {
			positions[sc.seg.id], incarnations[sc.seg.id] = pos, sc.incarnation
		}
	}
	for _, sc := range s.segs {
		if !sc.failed {
			add(sc)
		}
	}
	for _, sc := range s.draining {
		add(sc)
	}
	return positions, incarnations
}

// subscribeSegment subscribes to seg with a v4 consumer: an Exclusive one for a segment that the
// consumer owns alone, a Key_Shared one with entry-bucket dispatch for a shared segment. It blocks
// until the broker accepts the consumer or the subscribe fails.
func (s *StreamConsumer[T]) subscribeSegment(seg assignedSegment) (streamReceiver, error) {
	opts, bridgeOpts := streamSegmentOptions(s.opts, s.schema.v4Schema(), seg)
	v, err := v5bridge.SubscribeSegment(s.client.v4, opts, bridgeOpts)
	if err != nil {
		return nil, fromV4Error(err)
	}
	consumer, ok := v.(pulsar.Consumer)
	if !ok {
		return nil, newError(CategoryUnknown, fmt.Sprintf("unexpected segment consumer type %T", v), nil)
	}
	return v4SegmentConsumer{consumer}, nil
}

// streamSegmentOptions returns the v4 options of the consumer of seg, derived from the user's
// options o, with the defaults and the effective name in place, and the v4 schema sch.
func streamSegmentOptions(o StreamConsumerOptions, sch pulsar.Schema,
	seg assignedSegment) (pulsar.ConsumerOptions, v5bridge.SegmentConsumerOptions) {
	v := pulsar.ConsumerOptions{
		Topic:                       seg.attachTopic,
		SubscriptionName:            o.Subscription,
		Name:                        fmt.Sprintf("%s-seg-%d", o.Name, seg.id),
		Type:                        pulsar.Exclusive,
		SubscriptionInitialPosition: o.InitialPosition.toV4(),
		SubscriptionProperties:      maps.Clone(o.SubscriptionProperties),
		Properties:                  segmentProperties(nil, seg.legacy),
		// The consumer prefetches up to ReceiverQueueSize messages, and charges them to the client's
		// memory limit until it hands them on, shrinking its queue while the usage is near the limit.
		ReceiverQueueSize:                 o.ReceiverQueueSize,
		EnableAutoScaledReceiverQueueSize: true,
		AckGroupingOptions: &pulsar.AckGroupingOptions{
			MaxTime: o.AckGroupTime,
			MaxSize: defaultMaxAckGroupSize,
		},
		// An individual ack acknowledges only the message it names, also in a batch (see
		// batchIndexAckID).
		EnableBatchIndexAcknowledgment: true,
		ReplicateSubscriptionState:     o.ReplicateSubscriptionState,
		Schema:                         sch,
		// DLQ and RetryEnable stay unset: a stream consumer never redelivers on its own.
	}
	var bridgeOpts v5bridge.SegmentConsumerOptions
	if seg.shared() {
		// Every consumer of the segment declares its full bucket boundary list, as assigned; the
		// broker routes each entry by its bucket stamp. The policy is built directly, since
		// NewKeySharedPolicySticky rejects single-value ranges.
		v.Type = pulsar.KeyShared
		v.KeySharedPolicy = &pulsar.KeySharedPolicy{Mode: pulsar.KeySharedPolicyModeSticky, HashRanges: seg.bucketRanges}
		bridgeOpts.EntryBucketDispatch = true
	} else {
		// The broker rejects read-compacted Key_Shared subscriptions.
		v.ReadCompacted = o.ReadCompacted
	}
	if o.Decryption != nil {
		// v4 writes the MessageCrypto it creates through this pointer: give each segment its own
		// copy, so that concurrent subscribes do not race and the user's settings stay unchanged.
		dec := *o.Decryption
		v.Decryption = &dec
	}
	return v, bridgeOpts
}

// Receive returns the next message, and waits until one arrives, ctx ends or the consumer is
// closed. It fails with ctx's error, or with ErrAlreadyClosed once the consumer is closed.
func (s *StreamConsumer[T]) Receive(ctx context.Context) (*Message[T], error) {
	return s.queue.pop(ctx)
}

// ReceiveBatch waits until at least one message has arrived, then returns the messages that have
// arrived, up to maxMessages, which must be positive. It fails as Receive does.
func (s *StreamConsumer[T]) ReceiveBatch(ctx context.Context, maxMessages int) ([]*Message[T], error) {
	return s.queue.popBatch(ctx, maxMessages)
}

// Messages returns an iterator over the messages that Receive returns. The iteration stops after
// yielding the first error, such as ctx's error or ErrAlreadyClosed.
func (s *StreamConsumer[T]) Messages(ctx context.Context) iter.Seq2[*Message[T], error] {
	return func(yield func(*Message[T], error) bool) {
		for {
			m, err := s.Receive(ctx)
			if !yield(m, err) || err != nil {
				return
			}
		}
	}
}

// AckCumulative acknowledges the message with id and the messages received before it, on every
// segment of the consumer. The id holds a position for each segment: of the highest message
// received from the segment up to the message with id on a segment that the consumer owns alone,
// and of the latest one on a segment that it shares. On a segment that the consumer owns alone,
// every message up to that position is acknowledged, also when the broker replayed the segment.
// On a segment that it shares with other consumers, where redelivered messages arrive out of
// order, the messages that it received up to the message with id and has not acknowledged are
// acknowledged, whatever their positions; a message received more than once counts from its
// latest delivery. The id may also come from another client, such as Java's, through Bytes and
// ParseMessageID. An id that holds no positions acknowledges up to its own message, and the zero
// id and the sentinels acknowledge nothing.
//
// A position is acknowledged only on the consumer of the segment that delivered it, while that
// consumer is attached or draining. A segment that is no longer attached is skipped, and so are
// the positions from before a segment was subscribed again, as after it changed between owned
// alone and shared or after its consumer was lost: their messages that were not acknowledged go to
// the segment's next consumer. An id restored by ParseMessageID knows neither which consumer
// delivered its positions, so they apply to the segment's current consumer, nor the order in which
// the consumer received its messages, so on a shared segment it acknowledges the messages received
// at or below its position; an id received from another consumer is handled the same way.
//
// AckCumulative records the messages as acknowledged before it sends the acknowledgments, so an
// acknowledgment that fails is not sent again by a later call. Acknowledgments are sent in groups
// (see AckGroupTime) without waiting for the broker, so a nil error does not mean that the broker
// has recorded them. AckCumulative fails with ctx's error if ctx has ended, with ErrAlreadyClosed
// once the consumer is closed, and otherwise with the first failure to acknowledge on a segment,
// after trying every segment.
//
// With StreamConsumerOptions.Namespace, the id holds, for each topic, the position vector of the
// latest message that the topic had put into the queue up to the message with id, and
// AckCumulative acknowledges each topic's part on the consumer of the topic, as above. The part of
// a topic acknowledges as an id of that consumer, except in an id restored by ParseMessageID, or
// when the topic's consumer was replaced since, as when the topic left the set and joined it
// again: then it acknowledges as a restored id. A topic without a consumer is skipped: one that
// left the set, also while AckCumulative runs, or whose subscribe has not succeeded yet. An id that
// does not come from a namespace consumer, such as the zero id, a sentinel or an id of a consumer
// of one topic, fails with ErrInvalidConfiguration. AckCumulative fails with the first failure on a
// topic, after trying every topic.
func (s *StreamConsumer[T]) AckCumulative(ctx context.Context, id MessageID) error {
	return s.ackCumulative(ctx, id, nil)
}

// AckCumulativeWithTxn acknowledges the message with id and the messages received before it in
// txn, as AckCumulative does, but waits for the broker to record the acknowledgments as part of the
// transaction, and has them take effect when txn commits. On a segment that the consumer owns
// alone, it acknowledges cumulatively in txn; on a segment that it shares, it acknowledges in txn,
// one by one, the messages that AckCumulative would acknowledge. The acknowledgments are not
// grouped.
//
// An acknowledgment in a transaction is recorded apart from the plain ones: a later AckCumulative
// of the same position on a segment owned alone is still sent, and acknowledges the messages if
// txn aborts. On a segment owned alone, AckCumulativeWithTxn skips a position at or below the last
// one that it acknowledged, if it did so in txn, or in a transaction that has committed since, as
// the broker has the position already. After that transaction ended without committing, as when it
// aborted or timed out, the position is acknowledged again in txn, also below the last one. While
// that transaction is still open or committing, the acknowledgment in txn is sent too, and fails
// with the broker's answer, such as ErrTransactionConflict. The acknowledgments in a transaction
// count as plain ones for the release of a segment that the controller moves to other consumers
// (see StreamConsumer), whether txn commits or not.
//
// AckCumulativeWithTxn returns nil once the broker has recorded in txn every acknowledgment that it
// sent. It skips, as AckCumulative does, the positions whose messages cannot be redelivered: those
// of a segment that the consumer released once its drain completed, which required every message
// that it delivered to be acknowledged. It also skips the positions of an id restored by
// ParseMessageID, or received from another consumer, on a segment that the consumer does not hold,
// since it cannot tell whether it delivered them. Any other position that it cannot acknowledge
// fails the call, so that the application aborts txn, since its messages will be redelivered: a
// position delivered by a consumer of a segment that was lost, or of a segment whose consumer is
// lost or still being subscribed, fails it with ErrNotConnected before anything is sent. An
// acknowledgment that fails fails it, after every segment has been tried, with the broker's error,
// such as ErrTransactionConflict, or with ErrNotConnected when the consumer of the segment was lost
// meanwhile. Such an acknowledgment does not count as made: a later AckCumulativeWithTxn that covers
// its messages sends it again. On a shared segment, the messages stay unacknowledged, since they
// entered no transaction.
//
// If txn aborts, the broker redelivers the messages acknowledged in txn on a shared segment. On a
// segment owned alone, the messages acknowledged cumulatively in txn are not redelivered until the
// consumer of the segment reconnects, and neither are the messages whose acknowledgment failed or
// was never made, since the consumer redelivers nothing on its own. A later cumulative
// acknowledgment, plain or in another transaction, would cover them: they would be acknowledged
// without their work ever being committed. So once a transaction that holds the work of messages
// that the consumer delivered ends without committing, as when it aborts or times out, close the
// StreamConsumer and subscribe again before acknowledging anything else.
//
// The arguments are checked first: a nil txn, a Transaction that Client.NewTransaction did not
// make, or the zero id fails with ErrInvalidConfiguration. Then an ended ctx fails with ctx's
// error, a txn that is not open with ErrTransactionConflict, and a closed consumer with
// ErrAlreadyClosed. ctx is checked only before the acknowledgments are sent: AckCumulativeWithTxn
// then waits for the broker whatever ctx does, for up to about twice the client's operation timeout
// for each acknowledgment, which bounds both adding the subscription to txn and the broker's
// answer. It sends the acknowledgments one after the other: one for each segment owned alone, and
// one for each message on a shared segment.
//
// With StreamConsumerOptions.Namespace, AckCumulativeWithTxn acknowledges in txn on every topic of
// the id, as AckCumulative does, one topic after the other, and skips a topic that left the set,
// before or during the call. A topic that is still in the set but whose subscribe has not succeeded
// yet fails the call with ErrNotConnected before anything is sent on any topic, since its messages
// will be redelivered. The other failures above apply to each topic on its own: a position that
// cannot be acknowledged fails the call before anything is sent on its topic, but the
// acknowledgments of other topics may have been sent in txn already, and the call still tries every
// topic. A topic that left the set and joined it again during the call fails it with
// ErrNotConnected too. Abort txn on any such failure, as above.
func (s *StreamConsumer[T]) AckCumulativeWithTxn(ctx context.Context, id MessageID, txn *Transaction) error {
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
	return s.ackCumulative(ctx, id, txn.v4)
}

// ackCumulative is AckCumulative, whose acknowledgments are in txn unless txn is nil.
func (s *StreamConsumer[T]) ackCumulative(ctx context.Context, id MessageID, txn pulsar.Transaction) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.ns != nil {
		if s.ns.isClosed() {
			return errStreamConsumerClosed
		}
		return s.ns.ackCumulative(ctx, id, txn)
	}
	positions := id.positionVector()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errStreamConsumerClosed
	}
	// The numbers of an id of another consumer mean nothing here: it acknowledges as a restored one
	// does.
	own := id.consumer == s.uid
	var sequence uint64
	if own {
		sequence = id.sequence
	}
	// Every target is found before anything is recorded, so that an acknowledgment in a
	// transaction that cannot skip a position fails without having acknowledged anything.
	targets := make(map[int64]*streamSegment, len(positions))
	for seg := range positions {
		var incarnation uint64
		var known bool
		if own {
			incarnation, known = id.incarnations[seg]
		}
		sc := s.ackTargetLocked(seg, incarnation, known)
		if sc == nil && txn != nil {
			if err := s.unskippableLocked(seg, incarnation, known); err != nil {
				s.mu.Unlock()
				return err
			}
		}
		targets[seg] = sc
	}
	acks := make([]streamAck, 0, len(positions))
	for seg, pos := range positions {
		if a, ok := s.ackLocked(targets[seg], pos, sequence, txn); ok {
			acks = append(acks, a)
		}
	}
	s.mu.Unlock()
	if len(acks) == 0 {
		return nil
	}
	for i := range acks {
		acks[i].send()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	for _, a := range acks {
		a.sc.inflightAcks--
		if a.err != nil {
			// The failure of a plain acknowledgment for a segment detached meanwhile is ignored, as a
			// plain acknowledgment for a segment that is not attached is skipped. That of an
			// acknowledgment in a transaction is not: its messages are redelivered.
			held := s.holdsLocked(a.sc)
			if held {
				a.undoFailedLocked()
			}
			if err == nil && (held || a.txn != nil) {
				err = s.ackFailureLocked(a, held)
			}
		}
		s.checkDrainedLocked(a.sc)
	}
	return err
}

// unskippableLocked returns why an acknowledgment in a transaction cannot skip a position of
// segment id for which ackTargetLocked found no incarnation, or nil if it can. It can when the
// messages up to the position cannot be redelivered: the incarnation that delivered it was released
// once its drain completed. It also can, for a position whose incarnation is not known, when the
// consumer does not hold the segment, since it cannot tell whether it delivered the position, as
// AckCumulative cannot. Otherwise the messages are redelivered to the next consumer of the segment,
// and it fails with ErrNotConnected: the incarnation that delivered the position was lost, or the
// consumer of the segment is lost or still being subscribed.
func (s *StreamConsumer[T]) unskippableLocked(id int64, incarnation uint64, known bool) error {
	if known {
		if _, ok := s.released[incarnation]; ok {
			return nil
		}
		return newError(CategoryNotConnected,
			fmt.Sprintf("the consumer of segment %d that delivered the acknowledged messages was lost", id), nil)
	}
	if s.segs[id] != nil {
		return newError(CategoryNotConnected, fmt.Sprintf("segment %d has no working consumer", id), nil)
	}
	return nil
}

// ackFailureLocked returns the error of the failed acknowledgments of a. held reports whether the
// consumer still holds a.sc; if not, the acknowledgments were in a transaction, and the consumer of
// a.sc was lost, or the StreamConsumer closed, while they were in flight.
func (s *StreamConsumer[T]) ackFailureLocked(a streamAck, held bool) error {
	switch {
	case held:
		return fromV4Error(a.err)
	case s.closed:
		return newError(CategoryAlreadyClosed, "the consumer closed during the acknowledgment", a.err)
	default:
		return newError(CategoryNotConnected,
			fmt.Sprintf("the consumer of segment %d was lost during the acknowledgment", a.sc.seg.id), a.err)
	}
}

// ackLocked returns what acknowledges the messages of sc up to the position pos, in txn unless txn
// is nil, and records them as acknowledged and the acknowledgment as in flight. On a shared segment,
// sequence, if not 0, is the sequence of the acknowledged message, and the messages acknowledged
// are those put into the queue up to it; otherwise they are those at or below pos. On a segment
// owned alone, the position is recorded in sc.acked for a plain acknowledgment, and in sc.txnAcked
// for one in a transaction, which skips the positions at or below sc.txnAcked only if txn, or a
// transaction that has committed, acknowledged them. It reports false if there is nothing to send:
// sc is nil, or everything up to pos is already acknowledged.
func (s *StreamConsumer[T]) ackLocked(sc *streamSegment, pos pulsar.MessageID, sequence uint64,
	txn pulsar.Transaction) (streamAck, bool) {
	if sc == nil || pos == nil {
		return streamAck{}, false
	}
	a := streamAck{sc: sc, recv: sc.recv, txn: txn}
	if sc.seg.shared() {
		// Redeliveries arrive out of order, so positions do not tell what was received before the
		// acknowledged message: its sequence does.
		var acked []unackedMessage
		for key, m := range sc.unacked {
			if sequence != 0 && m.sequence <= sequence || sequence == 0 && compareV4(m.id, pos) <= 0 {
				acked = append(acked, m)
				delete(sc.unacked, key)
			}
		}
		if len(acked) == 0 {
			return streamAck{}, false
		}
		slices.SortFunc(acked, func(x, y unackedMessage) int { return cmp.Compare(x.sequence, y.sequence) })
		a.msgs = acked
	} else if txn != nil {
		// A position at or below the mark is skipped only if the transaction that set the mark is txn,
		// or has committed: the broker has the position. After one that ended without committing, the
		// acknowledgment is sent again; in one still in progress, the broker answers it. A nil
		// txnAcked sorts before every position, so txnAckedBy is set where it is read. GetState only
		// loads the state of the v4 transaction.
		if compareV4(pos, sc.txnAcked) <= 0 &&
			(sc.txnAckedBy == txn || sc.txnAckedBy.GetState() == pulsar.TxnCommitted) {
			return streamAck{}, false
		}
		a.prevTxnAcked, a.prevTxnAckedBy = sc.txnAcked, sc.txnAckedBy
		sc.txnAcked, sc.txnAckedBy, a.upTo = pos, txn, pos
	} else {
		if compareV4(pos, sc.acked) <= 0 { // a nil acked sorts before every position
			return streamAck{}, false
		}
		sc.acked, a.upTo = pos, pos
	}
	sc.inflightAcks++
	return a, true
}

// send issues the v4 acknowledgments of a, in a.txn unless it is nil, and records the first failure
// in a.err. It is called without the StreamConsumer's lock.
func (a *streamAck) send() {
	if a.upTo != nil {
		id := batchIndexAckID(segmentAckID(a.upTo))
		if a.txn != nil {
			a.err = a.recv.AckIDCumulativeWithTxn(id, a.txn)
		} else {
			a.err = a.recv.AckIDCumulative(id)
		}
		return
	}
	for _, m := range a.msgs {
		id := batchIndexAckID(segmentAckID(m.id))
		var err error
		if a.txn != nil {
			if err = a.recv.AckIDWithTxn(id, a.txn); err != nil {
				a.failed = append(a.failed, m)
			}
		} else {
			err = a.recv.AckID(id)
		}
		if err != nil && a.err == nil {
			a.err = err
		}
	}
}

// undoFailedLocked undoes what ackLocked recorded for the acknowledgments in a transaction that
// failed, so that a later AckCumulativeWithTxn sends them again; a failed plain acknowledgment
// stays recorded. On a segment owned alone, the mark of a.sc goes back to what it was, unless
// another call has moved it meanwhile. On a shared segment, the messages whose acknowledgment
// failed go back among the unacknowledged messages of a.sc: they entered no transaction, so the
// broker would not redeliver them when it aborts. A message that the broker has delivered again
// meanwhile keeps the entry of its latest delivery. The caller holds the StreamConsumer's mu, and
// a.sc is still attached or draining.
func (a *streamAck) undoFailedLocked() {
	if a.txn == nil {
		return
	}
	if a.upTo != nil {
		if a.sc.txnAckedBy == a.txn && compareV4(a.sc.txnAcked, a.upTo) == 0 {
			a.sc.txnAcked, a.sc.txnAckedBy = a.prevTxnAcked, a.prevTxnAckedBy
		}
		return
	}
	for _, m := range a.failed {
		key := positionOf(m.id)
		if _, ok := a.sc.unacked[key]; !ok {
			a.sc.unacked[key] = m
		}
	}
}

// segmentLocked returns the attached segment with id whose consumer works, or nil if there is
// none: the segment is not attached, its subscribe has not succeeded, or its consumer was lost.
func (s *StreamConsumer[T]) segmentLocked(id int64) *streamSegment {
	if sc := s.segs[id]; sc != nil && sc.recv != nil && !sc.failed {
		return sc
	}
	return nil
}

// ackTargetLocked returns the incarnation of segment id that acknowledges a position of the
// segment, or nil if there is none. When the incarnation that delivered the position is known, it
// is that one, if it is still attached or draining; otherwise it is the draining incarnation, else
// the attached one. A drained segment acknowledges nothing more: its consumer is about to close.
func (s *StreamConsumer[T]) ackTargetLocked(id int64, incarnation uint64, known bool) *streamSegment {
	for _, sc := range [...]*streamSegment{s.draining[id], s.segmentLocked(id)} {
		if sc == nil || isDone(sc.drained) {
			continue
		}
		if !known || sc.incarnation == incarnation {
			return sc
		}
	}
	return nil
}

// holdsLocked reports whether sc is still attached or draining, with its consumer open.
func (s *StreamConsumer[T]) holdsLocked(sc *streamSegment) bool {
	return !s.closed && (s.segmentLocked(sc.seg.id) == sc || s.draining[sc.seg.id] == sc)
}

// isDone reports whether ch is closed.
func isDone(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Topic returns the canonical name of the topic, as resolved by the broker, or, with
// StreamConsumerOptions.Namespace, "namespace://" followed by the name of the namespace.
func (s *StreamConsumer[T]) Topic() string { return s.topic }

// Subscription returns the name of the subscription.
func (s *StreamConsumer[T]) Subscription() string { return s.opts.Subscription }

// Name returns the consumer name: the one from the options, or the generated one if none was set.
func (s *StreamConsumer[T]) Name() string { return s.opts.Name }

// Close stops receiving, ends the drains of segments without waiting for their acknowledgments,
// closes the consumers of the segments, which send the pending acknowledgments first, and then
// leaves the topic's controller, which assigns the segments to the other consumers of the
// subscription at once: Close waits for the controller's reply, up to the client's operation
// timeout, but does not fail without it. Close never acknowledges anything on the application's
// behalf: the messages received but not acknowledged are redelivered. Close waits for the
// subscribes in flight: that of a segment, as when an assignment has just added the segment, which
// can take up to the subscribe's own timeout, and the consumer's registration with the controller,
// as after the connection to the controller was lost, which can take up to the operation timeout.
// Afterwards Receive fails with ErrAlreadyClosed. Close is idempotent.
//
// With StreamConsumerOptions.Namespace, Close stops watching the namespace and drops the messages
// in the queue, then closes the consumer of each topic as above, concurrently, and cancels the
// subscribes of topics in flight, which it waits for. A subscribe checks the cancellation only
// between its steps (see SubscribeStream), so when the broker does not answer, Close may wait for
// the subscribes in flight up to about two operation timeouts, for all the topics concurrently.
func (s *StreamConsumer[T]) Close() error {
	s.closeOnce.Do(func() {
		if s.ns != nil {
			s.ns.close()
			return
		}
		s.mu.Lock()
		// The segments stay in segs and draining: closed keeps anything from acting on them.
		s.closed = true
		recvs := make([]streamReceiver, 0, len(s.segs))
		for _, sc := range s.segs {
			sc.cancel() // stops the delivery from the segment and releases its receive loop
			if sc.recv != nil && !sc.failed {
				recvs = append(recvs, sc.recv)
			}
		}
		s.mu.Unlock()
		close(s.closing) // ends the drains, each of which closes the consumer of its segment
		if s.child == nil {
			// Releases the receive loops waiting in pushWith, and the callers of Receive. Those loops
			// of a child, which leaves the namespace consumer's queue open, end through their
			// segments' contexts, cancelled above or once their segments stopped delivering.
			s.queue.close()
		}
		if s.running.Load() {
			<-s.done
		}
		// A subscribe in flight closes the consumer it gets.
		s.tasks.Wait()
		var wg sync.WaitGroup
		for _, r := range recvs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r.Close()
			}()
		}
		wg.Wait()
		if s.session != nil {
			s.session.close()
		}
		if s.child == nil {
			s.client.removeChild(s)
		}
	})
	return nil
}

func (s *StreamConsumer[T]) closeByClient() { _ = s.Close() }
