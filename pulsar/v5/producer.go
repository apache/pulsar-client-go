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
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// ProducerAccessMode is the kind of access to a topic that a producer requires.
type ProducerAccessMode int

const (
	// ProducerAccessModeShared lets several producers publish on the topic. It is the default.
	ProducerAccessModeShared ProducerAccessMode = iota
	// ProducerAccessModeExclusive requires exclusive access: creating the producer fails if
	// another producer is connected.
	ProducerAccessModeExclusive
	// ProducerAccessModeExclusiveWithFencing requires exclusive access and fences out the
	// producer that holds it. A producer that is fenced, in any exclusive access mode, stays
	// fenced: its sends fail with ErrProducerBusy, and a new producer must be created to publish
	// again.
	//
	// Known limitation: topic epochs are per segment, so a fenced producer that has not noticed it
	// yet, because it had nothing to send, can still fence the newer producer on the segments that
	// a later split creates.
	ProducerAccessModeExclusiveWithFencing
	// ProducerAccessModeWaitForExclusive waits until the producer gets exclusive access.
	// NewProducer waits for it until its ctx ends. The producer acquires the segments one at a
	// time, in ascending segment id, as every producer of the topic does, and does not keep waiting
	// for a segment while it holds one with a larger id, so that two producers do not each hold a
	// segment that the other waits for. That holds when NewProducer creates the producers of the
	// segments, when the producer creates those of new segments, and when the producer of a segment
	// reconnects: a reconnection that the broker queues for exclusive access, as when another
	// producer was granted the segment meanwhile, is withdrawn as soon as the broker reports it, and
	// the producer releases that segment and those with larger ids, and acquires them again in
	// ascending order. The sends to those segments wait meanwhile, for at most SendTimeout. The
	// broker also queues a reconnection behind the producer's own registration from a connection
	// that it has not yet seen die (a half-open connection). The producer cannot tell that from
	// another producer holding the segment, so it releases its segments from that one up until the
	// broker drops the stale connection. If acquiring a released segment again fails for a
	// transient reason, the next send to the segment tries again, as for the segments of a split.
	// If the ctx of NewProducer ends while it waits, NewProducer releases the segments it acquired,
	// withdraws its wait for the next one, and returns the ctx error. The broker keeps a withdrawn
	// producer in its queue for that segment, and closes it as soon as the segment is free.
	//
	// Known limitations: a creation that waits for exclusive access to a segment is not withdrawn
	// when a split or merge removes the segment from the layout: it ends once the broker answers or
	// the producer closes, and the creations of the new segments wait behind it. And when v4
	// closes the producer of a segment on its own, as when it is fenced, the producer checks the
	// segment with a plain Exclusive producer, which does not wait: if another producer holds the
	// segment, the producer is fenced; otherwise that Exclusive producer serves the segment, and a
	// reconnection of it that finds the segment taken fences the producer instead of waiting.
	ProducerAccessModeWaitForExclusive
)

// CompressionType is the codec that compresses message payloads.
type CompressionType = pulsar.CompressionType

// CompressionLevel is the compression level of the codec.
type CompressionLevel = pulsar.CompressionLevel

// The compression codecs, re-exported so that applications need only this package.
const (
	NoCompression CompressionType = pulsar.NoCompression
	LZ4           CompressionType = pulsar.LZ4
	ZLib          CompressionType = pulsar.ZLib
	ZSTD          CompressionType = pulsar.ZSTD
	SNAPPY        CompressionType = pulsar.SNAPPY
)

// The compression levels, re-exported so that applications need only this package.
const (
	Default CompressionLevel = pulsar.Default
	Faster  CompressionLevel = pulsar.Faster
	Better  CompressionLevel = pulsar.Better
)

// ProducerEncryptionInfo configures end-to-end encryption of message payloads.
type ProducerEncryptionInfo = pulsar.ProducerEncryptionInfo

// The property that marks the producer of a legacy segment as V5-managed, which the broker's
// migration pre-check (PIP-475) looks for. It matches Java's ScalableTopicConstants.
const (
	v5ManagedPropertyKey   = "__pulsar.v5.managed"
	v5ManagedPropertyValue = "true"
)

var errProducerClosed = newError(CategoryAlreadyClosed, "the producer is closed", nil)

// ProducerOptions configures a Producer.
type ProducerOptions struct {
	// Topic is the topic to publish to. It is required.
	Topic string
	// Name is the producer name. When it is set, the producer of each segment is named
	// <Name>-seg-<segment id>.
	Name string
	// AccessMode is the kind of access to the topic the producer requires. The default is Shared.
	// With an exclusive access mode, the producers of the segments are created one at a time, in
	// ascending segment id, with a round trip to the broker each, so NewProducer and the creations
	// after a split take longer as the topic has more segments. A send that needs the producer of
	// its segment to be created waits while the producer of a segment with a smaller id cannot be
	// created and, with WaitForExclusive, while the creation of another segment's producer waits
	// for exclusive access, or while its segment is released to be acquired again in order (see
	// ProducerAccessModeWaitForExclusive).
	AccessMode ProducerAccessMode
	// SendTimeout bounds the time from a send until the broker acknowledges it, including the time
	// the send waits for a new layout when its segment is gone, and for the producer of its segment
	// to be created when the broker cannot take it yet. 0 means the default of 30 seconds; a
	// negative value disables the timeout.
	SendTimeout time.Duration
	// DisableBlockIfQueueFull makes a send fail instead of blocking when the producer cannot
	// accept more messages.
	DisableBlockIfQueueFull bool
	// DisableBatching turns off batching. Batching is always off when Encryption is set.
	DisableBatching bool
	// BatchingMaxPublishDelay is the longest time a message waits in a batch (default 10 ms).
	BatchingMaxPublishDelay time.Duration
	// BatchingMaxMessages is the largest number of messages in a batch (default 1000).
	BatchingMaxMessages uint
	// BatchingMaxSize is the largest size of a batch in bytes (default 128 KB).
	BatchingMaxSize uint
	// CompressionType is the codec that compresses payloads. By default they are not compressed.
	CompressionType CompressionType
	// CompressionLevel is the level of the codec.
	CompressionLevel CompressionLevel
	// EnableChunking splits messages larger than the broker's maximum message size into chunks.
	// It requires DisableBatching.
	EnableChunking bool
	// ChunkMaxMessageSize is the largest chunk payload, when it is smaller than the broker's
	// maximum message size.
	ChunkMaxMessageSize uint
	// Encryption, when set, encrypts the payloads.
	Encryption *ProducerEncryptionInfo
	// InitialSequenceID, when set, is the sequence id that precedes the first message of each
	// segment. It applies to the first producer of a segment only: when the producer creates the
	// producer of a segment again, as after a reconnection, the new one continues from the last
	// sequence id that the broker reports, so that with deduplication none of its messages is
	// dropped as a duplicate.
	InitialSequenceID *int64
	// Properties are attached to the producer and shown in the topic stats.
	Properties map[string]string
}

// ProducerMessage is a message to publish. Send and SendAsync take what they need from the message
// before they return, and copy it, including a []byte Value, so the caller may modify or reuse the
// message as soon as the call returns, even while the send is still pending.
type ProducerMessage[T any] struct {
	// Value is encoded with the producer's schema.
	Value T
	// Key routes the message: messages with the same key go to the same segment, in order. An
	// empty key means the message has no key; such messages are spread over the segments.
	Key string
	// Properties are application-defined properties.
	Properties map[string]string
	// EventTime, when set, is the time the event happened.
	EventTime time.Time
	// SequenceID, when set, is the message's sequence id instead of the next generated one.
	SequenceID *int64
	// DeliverAfter delays delivery by the given duration.
	DeliverAfter time.Duration
	// DeliverAt delays delivery until the given time.
	DeliverAt time.Time
	// Transaction, when set, makes the send part of the transaction: consumers receive the
	// message only once the transaction commits, and never if it aborts. Commit does not wait for
	// a send that the producer still holds, and fails on its own only for a send that failed after
	// the transaction recorded it, so wait until the sends of the transaction have completed (Send
	// returns, the SendAsync callback runs, or Flush returns), and commit only if they all
	// succeeded; otherwise, abort. A Transaction that Client.NewTransaction did not make fails the
	// send with ErrInvalidConfiguration.
	Transaction *Transaction
	// ReplicationClusters, when set, restricts the clusters the message is replicated to.
	ReplicationClusters []string

	// keyBase64Encoded marks Key as the base64 text of a binary key. Only the dead-letter
	// forwarding sets it, so the binary key of the original message is kept.
	keyBase64Encoded bool
}

// Producer publishes messages of type T to a scalable topic. A message with a key goes to the
// active segment whose hash range covers the key; messages without a key are spread round-robin
// over the active segments. The messages of a key are published in call order, also when the
// layout of the topic changes: when a segment is sealed, its pending messages are sent again to
// its successors, before the newer ones. A producer with an exclusive access mode that another
// producer fences out stays fenced: all its sends fail with ErrProducerBusy. Otherwise, when the
// topic of a segment is deleted, or another producer holds a segment exclusively, the sends routed
// to that segment fail with ErrNotFound or ErrProducerBusy. A Producer is safe for concurrent use.
type Producer[T any] struct {
	client            *Client
	schema            *Schema[T]
	opts              ProducerOptions
	initialSequenceID int64 // -1 when unset
	topic             string
	watch             *dagWatch
	router            segmentRouter
	dispatch          *dispatcher
	log               log.Logger

	closed    atomic.Bool // set when Close starts
	closeOnce sync.Once
	closeErr  error // written by the first Close
}

// NewProducer creates a producer for o.Topic and creates the topic if it does not exist. It
// returns once the topic is resolved; the producer of each segment is created on the first send
// to the segment. ctx bounds the call; when it has no deadline, the client's operation timeout
// applies. With an exclusive access mode it also creates the producers of all active segments,
// one at a time in ascending segment id, before returning. If ctx ends while it waits for
// exclusive access (WaitForExclusive), it closes the producers of the segments it acquired,
// withdraws its wait, and returns the ctx error.
func NewProducer[T any](ctx context.Context, c *Client, s *Schema[T], o ProducerOptions) (*Producer[T], error) {
	switch {
	case c == nil:
		return nil, newError(CategoryInvalidConfiguration, "a client is required", nil)
	case o.Topic == "":
		return nil, newError(CategoryInvalidConfiguration, "a topic is required", nil)
	case s == nil:
		return nil, newError(CategoryInvalidConfiguration, "a schema is required", nil)
	case s.consumeOnly:
		return nil, newError(CategoryInvalidConfiguration, "this schema can only be used by consumers", nil)
	case o.EnableChunking && !o.DisableBatching:
		return nil, newError(CategoryInvalidConfiguration, "chunking requires batching to be disabled", nil)
	}

	// Snapshot what the caller may change or share: every segment, including those created after
	// a split, is built from the snapshot.
	o.Properties = maps.Clone(o.Properties)
	if o.Encryption != nil {
		enc := *o.Encryption
		o.Encryption = &enc
	}
	if o.InitialSequenceID != nil {
		seq := *o.InitialSequenceID
		o.InitialSequenceID = &seq
	}

	p := &Producer[T]{
		client:            c,
		schema:            s,
		opts:              o,
		initialSequenceID: -1,
		log:               c.internals.Logger.SubLogger(log.Fields{"topic": o.Topic}),
	}
	if o.InitialSequenceID != nil {
		p.initialSequenceID = *o.InitialSequenceID
	}
	p.dispatch = newDispatcher(&p.router, p.newSegmentSender,
		producerDispatcherConfig(o, c.internals.OperationTimeout, p.log))
	// The dispatcher exists before the watch starts: the watch passes it each layout after the
	// initial one, possibly before start returns. The dispatcher ignores a layout that is not
	// newer than its own, so the initial layout cannot replace a newer one.
	p.watch = newDagWatch(depsFrom(c), o.Topic, true, p.dispatch.applyLayout)
	l, err := startWatch(ctx, p.watch, c.internals.OperationTimeout)
	if err != nil {
		p.dispatch.close()
		return nil, err
	}
	p.topic = l.topic
	p.dispatch.applyLayout(l)
	if err := c.addChild(p); err != nil {
		p.dispatch.close()
		p.watch.close()
		return nil, err
	}
	if p.exclusive() {
		// Attach to every active segment now, so that a conflict fails NewProducer. A wait for
		// exclusive access ends only with ctx; Close then closes the producers of the segments
		// acquired and cancels the creation that waits.
		if err := p.dispatch.attach(ctx); err != nil {
			_ = p.Close()
			return nil, err
		}
	}
	return p, nil
}

// exclusive reports whether the producer requires exclusive access, in which case it attaches to
// its segments at once instead of on the first send: the topic's other producers then learn at
// once that they are blocked or fenced.
func (p *Producer[T]) exclusive() bool { return p.opts.AccessMode != ProducerAccessModeShared }

// producerDispatcherConfig returns the dispatcher settings of a producer with options o, on a
// client whose operation timeout is operationTimeout.
func producerDispatcherConfig(o ProducerOptions, operationTimeout time.Duration, l log.Logger) dispatcherConfig {
	return dispatcherConfig{
		maxAttempts: sendRetryMaxAttempts,
		retryDelay:  retryDelay,
		sendTimeout: effectiveSendTimeout(o.SendTimeout),
		// v4 bounds the close request of a producer by the operation timeout.
		closeTimeout: operationTimeout,
		accessMode:   o.AccessMode,
		log:          l,
	}
}

// startWatch starts w and returns the initial layout. ctx bounds the wait and, when ctx has no
// deadline, so does timeout; its expiry is reported as ErrTimeout.
func startWatch(ctx context.Context, w *dagWatch, timeout time.Duration) (*segmentLayout, error) {
	startCtx := ctx
	if _, ok := ctx.Deadline(); !ok && timeout > 0 {
		var cancel context.CancelFunc
		startCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	l, err := w.start(startCtx)
	if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return nil, newError(CategoryTimeout, "timed out resolving topic "+w.topic, err)
	}
	return l, err
}

// Send publishes m and waits until the broker acknowledges it, or until ctx ends. It returns the
// id of the published message. If ctx ends first, Send returns ctx's error, and the send goes on:
// the message may still be published. The send has its own copy of m, so the caller may reuse m,
// including a []byte Value, once Send returns.
func (p *Producer[T]) Send(ctx context.Context, m *ProducerMessage[T]) (MessageID, error) {
	type result struct {
		id  MessageID
		err error
	}
	done := make(chan result, 1)
	// As in v4, a synchronous send flushes its segment producer at once instead of waiting for
	// the batch.
	p.sendAsync(ctx, m, true, func(id MessageID, _ *ProducerMessage[T], err error) {
		done <- result{id: id, err: err}
	})
	select {
	case r := <-done:
		return r.id, r.err
	case <-ctx.Done():
		return MessageID{}, ctx.Err()
	}
}

// SendAsync publishes m without waiting for the broker's acknowledgement. cb is called exactly
// once, with the id of the published message or with the error that failed the send. cb may run
// on the calling goroutine before SendAsync returns, when the send fails at once, and runs on a
// client goroutine otherwise, so it must not block. In particular cb must not call Flush or Close
// on the producer: both wait until the callbacks of the sends issued before them have returned,
// cb included, so Flush would block until its ctx ends and Close for the operation timeout. The
// send has its own copy of m, so the caller may reuse m, including a []byte Value, once SendAsync
// returns; cb gets m back. ctx bounds only the call itself, which blocks while the client's memory
// buffer is full, unless DisableBlockIfQueueFull is set; once SendAsync returns, the send's
// lifetime is bounded by SendTimeout.
func (p *Producer[T]) SendAsync(ctx context.Context, m *ProducerMessage[T],
	cb func(MessageID, *ProducerMessage[T], error)) {
	p.sendAsync(ctx, m, false, cb)
}

// sendAsync is SendAsync; flush makes the segment producer flush once it has the message.
func (p *Producer[T]) sendAsync(ctx context.Context, m *ProducerMessage[T], flush bool,
	cb func(MessageID, *ProducerMessage[T], error)) {
	if cb == nil {
		cb = func(MessageID, *ProducerMessage[T], error) {}
	}
	if p.closed.Load() {
		cb(MessageID{}, m, errProducerClosed)
		return
	}
	if m == nil {
		cb(MessageID{}, nil, newError(CategoryInvalidConfiguration, "the message is nil", nil))
		return
	}
	msg, err := toV4Message(p.schema, m)
	if err != nil {
		cb(MessageID{}, m, err)
		return
	}
	mem, err := admitSend(ctx, p.client.internals.MemLimit, len(msg.Payload), !p.opts.DisableBlockIfQueueFull)
	if err != nil {
		cb(MessageID{}, m, err)
		return
	}
	p.dispatch.submit(ctx, &pendingSend{
		key:   m.Key,
		msg:   msg,
		mem:   mem,
		flush: flush,
		done: func(id pulsar.MessageID, segmentID int64, err error) {
			if err != nil {
				cb(MessageID{}, m, err)
				return
			}
			cb(newMessageID(segmentID, id), m, nil)
		},
	})
}

// newSegmentSender creates the producer of seg as o says, for the dispatcher (see createFunc).
func (p *Producer[T]) newSegmentSender(ctx context.Context, seg segment, o createOptions) (segmentSender, error) {
	producer, err := p.newSegmentProducer(ctx, seg, o)
	if err != nil {
		return nil, err
	}
	return producer, nil
}

// newSegmentProducer creates the v4 producer of seg as o says. It blocks until the broker accepts
// the producer, or until ctx ends while the broker has not answered, as while the producer waits
// for exclusive access: the creation then fails, and the broker is told to drop the producer.
func (p *Producer[T]) newSegmentProducer(ctx context.Context, seg segment, o createOptions) (pulsar.Producer, error) {
	opts, segOpts := p.segmentOptionsFor(seg, o)
	segOpts.CreateCtx = ctx
	v, err := v5bridge.CreateSegmentProducer(p.client.v4, opts, segOpts)
	if err != nil {
		return nil, fromV4Error(err)
	}
	producer, ok := v.(pulsar.Producer)
	if !ok {
		return nil, newError(CategoryUnknown, fmt.Sprintf("unexpected segment producer type %T", v), nil)
	}
	return producer, nil
}

// segmentOptionsFor returns the v4 options of the producer of seg, created as co says: with the
// access mode of co instead of the producer's own, as a probe asks for plain exclusive access, and
// with the lost function of co. Only the first producer of a segment takes InitialSequenceID: a
// recreated one, which follows a producer that may have published messages, leaves it unset, so
// that v4 continues from the last sequence id that the broker reports. With deduplication, the
// broker knows the last sequence id it persisted, and drops none of the new messages as duplicates;
// without it, the broker reports -1, and the sequence starts again, which is harmless.
func (p *Producer[T]) segmentOptionsFor(seg segment,
	co createOptions) (pulsar.ProducerOptions, v5bridge.SegmentProducerOptions) {
	o := p.opts
	o.AccessMode = co.mode
	if co.recreated {
		o.InitialSequenceID = nil
	}
	v, segOpts := segmentProducerOptions(o, p.schema.v4Schema(), seg)
	segOpts.ExclusiveAccessLost = co.lost
	return v, segOpts
}

// segmentProducerOptions returns the v4 options of the producer of seg, derived from the user's
// options o and the v4 schema s.
func segmentProducerOptions(o ProducerOptions, s pulsar.Schema,
	seg segment) (pulsar.ProducerOptions, v5bridge.SegmentProducerOptions) {
	v := pulsar.ProducerOptions{
		Topic:      seg.attachTopic,
		Properties: segmentProperties(o.Properties, seg.legacy),
		// The V5 producer times sends out itself, across retries on other segments.
		SendTimeout:             -1,
		DisableBlockIfQueueFull: o.DisableBlockIfQueueFull,
		CompressionType:         o.CompressionType,
		CompressionLevel:        o.CompressionLevel,
		// An encrypted batch cannot be re-split when its sends are routed to another layout, so
		// encryption turns batching off, as in Java's applyEntryBucketing.
		DisableBatching:         o.DisableBatching || o.Encryption != nil,
		BatchingMaxPublishDelay: o.BatchingMaxPublishDelay,
		BatchingMaxMessages:     o.BatchingMaxMessages,
		BatchingMaxSize:         o.BatchingMaxSize,
		Schema:                  s,
		EnableChunking:          o.EnableChunking,
		ChunkMaxMessageSize:     o.ChunkMaxMessageSize,
	}
	if o.Name != "" {
		v.Name = fmt.Sprintf("%s-seg-%d", o.Name, seg.id)
	}
	if o.Encryption != nil {
		// v4 writes the MessageCrypto it creates through this pointer: give each segment its own
		// copy, so that concurrent creations do not race and the user's settings stay unchanged.
		enc := *o.Encryption
		v.Encryption = &enc
	}
	segOpts := v5bridge.SegmentProducerOptions{
		AccessMode: accessModeToProto(o.AccessMode),
		// The V5 producer admits the memory of each send and holds it until the send completes, so
		// a segment producer neither reserves nor releases memory.
		MemoryAdmittedUpstream: true,
	}
	if o.InitialSequenceID != nil {
		seq := *o.InitialSequenceID
		segOpts.InitialSequenceID = &seq
	}
	if !v.DisableBatching {
		segOpts.EntryBucketSplits = seg.bucketSplits
	}
	return v, segOpts
}

func accessModeToProto(m ProducerAccessMode) pb.ProducerAccessMode {
	switch m {
	case ProducerAccessModeExclusive:
		return pb.ProducerAccessMode_Exclusive
	case ProducerAccessModeExclusiveWithFencing:
		return pb.ProducerAccessMode_ExclusiveWithFencing
	case ProducerAccessModeWaitForExclusive:
		return pb.ProducerAccessMode_WaitForExclusive
	default:
		return pb.ProducerAccessMode_Shared
	}
}

// segmentProperties returns a copy of the user's producer properties, which marks the producer
// as V5-managed for a legacy segment.
func segmentProperties(user map[string]string, legacy bool) map[string]string {
	props := maps.Clone(user)
	if legacy {
		if props == nil {
			props = make(map[string]string, 1)
		}
		props[v5ManagedPropertyKey] = v5ManagedPropertyValue
	}
	return props
}

// toV4Message encodes the value of m with s and returns m as a v4 message. v4 reads the message
// on its own goroutine after SendAsync returns, so the message shares nothing that the caller may
// reuse: every schema encodes the value into a new payload (BytesSchema copies it), and the message
// copies the properties, the sequence id and the replication clusters; nil stays nil.
func toV4Message[T any](s *Schema[T], m *ProducerMessage[T]) (*pulsar.ProducerMessage, error) {
	if m.Transaction != nil {
		// A Transaction that NewTransaction did not make would send the message as a plain one.
		if err := checkTransaction(m.Transaction); err != nil {
			return nil, err
		}
	}
	payload, err := s.encode(m.Value)
	if err != nil {
		return nil, newError(CategoryInvalidConfiguration,
			"the message value cannot be encoded with the producer's schema", err)
	}
	v := &pulsar.ProducerMessage{
		Payload:             payload,
		Key:                 m.Key,
		Properties:          maps.Clone(m.Properties),
		EventTime:           m.EventTime,
		DeliverAfter:        m.DeliverAfter,
		DeliverAt:           m.DeliverAt,
		ReplicationClusters: slices.Clone(m.ReplicationClusters),
	}
	if m.keyBase64Encoded {
		v5bridge.SetKeyBase64Encoded(v)
	}
	if m.Transaction != nil {
		v.Transaction = m.Transaction.v4
	}
	if m.SequenceID != nil {
		seq := *m.SequenceID
		v.SequenceID = &seq
	}
	return v, nil
}

// Flush sends the batched messages of every segment and waits until every send issued before the
// call has completed, and its SendAsync callback has returned, or until ctx ends. It returns the
// joined errors of flushing the segments, and ctx's error if ctx ended first, also when the only
// sends left are sends that timed out but that the producer of a segment still holds. The outcome
// of each send is reported to the send itself.
func (p *Producer[T]) Flush(ctx context.Context) error {
	if p.closed.Load() {
		return errProducerClosed
	}
	return p.dispatch.flush(ctx)
}

// LastSequenceID returns the largest sequence id that the producer of a segment recorded as
// acknowledged, over the producers of all the segments the producer has published to, including
// those closed since, as when a split or a merge sealed their segment, or InitialSequenceID (-1
// when unset) if that is larger. It never decreases while the producer assigns the sequence ids;
// when ProducerMessage.SequenceID sets them and they go back, it can go back with them. With
// batching, the producer of a segment records a batch that the broker acknowledges with the
// sequence id of its last message.
func (p *Producer[T]) LastSequenceID() int64 {
	return p.dispatch.lastSequenceID(p.initialSequenceID)
}

// Topic returns the canonical name of the topic, as resolved by the broker.
func (p *Producer[T]) Topic() string { return p.topic }

// Name returns the producer name from the options, which is empty when none was set.
func (p *Producer[T]) Name() string { return p.opts.Name }

// Close completes the pending sends, for at most the client's operation timeout, then closes the
// producers of the segments, for at most another operation timeout, and stops following the
// topic's layout; it can therefore take up to twice the operation timeout. A send that has not
// completed by then fails with ErrAlreadyClosed. Close returns the joined errors of flushing the
// segments, which ErrTimeout wraps when the operation timeout expired. Afterwards Send, SendAsync
// and Flush fail with ErrAlreadyClosed. Close is idempotent. It must not be called from a
// SendAsync callback, since it waits for the callbacks of the pending sends to return.
func (p *Producer[T]) Close() error {
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		// v4's Close drops the messages that are still batched without calling their
		// callbacks, so complete the pending sends first.
		ctx, cancel := context.WithTimeout(context.Background(), p.client.internals.OperationTimeout)
		err := p.dispatch.flush(ctx)
		cancel()
		if errors.Is(err, context.DeadlineExceeded) {
			err = newError(CategoryTimeout, "timed out completing the pending sends", err)
		}
		p.closeErr = err
		p.dispatch.close()
		p.watch.close()
		p.client.removeChild(p)
	})
	return p.closeErr
}

// closeWithoutFlush closes the producer at once, without completing the pending sends: they fail
// with ErrAlreadyClosed. It is for a producer whose pending sends were abandoned. Like Close, it
// is idempotent, and the first of the two to run decides how the producer closes.
func (p *Producer[T]) closeWithoutFlush() {
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		p.dispatch.close()
		p.watch.close()
		p.client.removeChild(p)
	})
}

func (p *Producer[T]) closeByClient() { _ = p.Close() }
