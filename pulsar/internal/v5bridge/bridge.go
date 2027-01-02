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

// Package v5bridge lets the V5 client package reuse v4 internals without
// adding anything to the v4 public API. It must not import package pulsar,
// so the v4 types are passed as `any` and registered by package pulsar.
package v5bridge

import (
	"context"
	"errors"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// ClientInternals exposes the internals of a v4 client.
type ClientInternals struct {
	CnxPool          internal.ConnectionPool
	RPCClient        internal.RPCClient
	LookupService    internal.LookupService
	MemLimit         internal.MemoryLimitController
	Logger           log.Logger
	OperationTimeout time.Duration
	// TLSEnabled reports whether the client connects with TLS.
	TLSEnabled bool
}

// SegmentProducerOptions customizes a v4 producer that publishes to one segment. When such a
// producer is closed while it reconnects and waits for the broker to accept it, as while it waits
// for exclusive access again, its PRODUCER request fails, the broker is told to close the
// producer, and the reconnection ends.
type SegmentProducerOptions struct {
	// AccessMode overrides ProducerOptions.ProducerAccessMode.
	AccessMode pb.ProducerAccessMode
	// InitialSequenceID, when set, makes the first message use InitialSequenceID+1.
	InitialSequenceID *int64
	// EntryBucketSplits are the bucket boundaries when batching; nil means one bucket.
	EntryBucketSplits []uint32
	// MemoryAdmittedUpstream means the caller admitted the memory of each message and holds it
	// until the send completes, so the segment producer neither reserves nor releases client
	// memory, and never blocks on it. The caller must also release the memory of a send that the
	// producer never calls back, as when the producer closes itself and drops its batched
	// messages. The pending-message semaphore still applies, so callers must not call SendAsync
	// from a send callback or connection goroutine.
	MemoryAdmittedUpstream bool
	// CreateCtx, when set, bounds the wait for the broker to accept the producer when it is created,
	// as while a WaitForExclusive producer waits for exclusive access. Once it ends, the PRODUCER
	// request fails with an error that wraps its cause, the broker is told to close the producer,
	// and the creation fails. It does not apply to the reconnections of the producer, which end
	// when the producer is closed.
	CreateCtx context.Context
	// ExclusiveAccessLost, when set, is called when the producer, once created, reconnects and the
	// broker answers that it must wait for exclusive access again (a ProducerSuccess that is not
	// ready), as when another WaitForExclusive producer was granted the segment while it was
	// disconnected, including after it dropped a stale topic epoch. The broker answers so as well
	// when it still holds the producer's own registration from a connection that it has not yet
	// seen die (a half-open connection): the producer cannot tell the two apart. It runs on the
	// producer's reconnection goroutine, which then waits until the broker grants the access or the
	// producer is closed, so it must not block, nor close the producer itself.
	ExclusiveAccessLost func()
}

// SegmentConsumerOptions customizes a v4 consumer that subscribes to one segment.
type SegmentConsumerOptions struct {
	// EntryBucketDispatch makes the consumer subscribe with KeySharedMeta.entryBucketDispatch, so
	// the broker routes whole entries by their entry_hash_min/max stamp. It is meaningful only
	// with a Key_Shared STICKY policy whose HashRanges are the segment's bucket boundary list.
	EntryBucketDispatch bool
}

// TxnCoordinator is the coordinator of a transaction made by NewTransaction.
type TxnCoordinator interface {
	AddPublishPartitionToTxn(mostSigBits, leastSigBits uint64, partitions []string) error
	AddSubscriptionToTxn(mostSigBits, leastSigBits uint64, topic, subscription string) error
	EndTxn(ctx context.Context, mostSigBits, leastSigBits uint64, action pb.TxnAction) error
}

// TxnServerError is a coordinator's ServerError answer. Error() is "<Code>: <Message>".
type TxnServerError struct {
	Code    pb.ServerError
	Message string
}

func (e *TxnServerError) Error() string {
	return e.Code.String() + ": " + e.Message
}

// ErrReaderClosed is wrapped by the failure of HasNextOrErr on a reader that is closed.
var ErrReaderClosed = errors.New("the reader is closed")

// Hooks registered by package pulsar.
var (
	ClientInternalsOf func(client any) (*ClientInternals, bool)
	// CreateSegmentProducer takes a pulsar.ProducerOptions and returns a pulsar.Producer.
	CreateSegmentProducer func(client any, options any, seg SegmentProducerOptions) (any, error)
	SubscribeSegment      func(client any, options any, seg SegmentConsumerOptions) (any, error)
	// CreateSegmentReader takes a pulsar.ReaderOptions and returns a pulsar.Reader of one segment.
	CreateSegmentReader func(client any, options any, seg SegmentConsumerOptions) (any, error)
	// ReachedEndOfTopic reports whether the broker told the reader, made by CreateSegmentReader, that
	// it has read every message of its terminated topic; false for anything else.
	ReachedEndOfTopic func(reader any) bool
	// HasNextOrErr is the HasNext of a reader made by CreateSegmentReader, except that it fails
	// when it cannot tell, instead of reporting false: when the lookup of the last message id of
	// the segment fails, as when the broker cannot be reached within the client's operation
	// timeout, and, wrapping ErrReaderClosed, once the reader is closed, as when v4 closed it on
	// its own after it gave up reconnecting. It fails for anything else, which has no single
	// partition consumer to probe.
	HasNextOrErr      func(reader any) (bool, error)
	MessageSequenceID func(msg any) (int64, bool)
	// IncompleteChunkID takes a pulsar.Message that a consumer received, and returns the
	// pulsar.MessageID of the earliest first chunk among the chunked messages that were incomplete
	// when it arrived: a reader that starts after that chunk cannot deliver them. It reports false if
	// there was none, and for anything else.
	IncompleteChunkID func(msg any) (any, bool)
	// KeyBase64Encoded reports whether msg, a pulsar.Message that a consumer received, has a key
	// that is the base64 text of a binary key (partition_key_b64_encoded); false for anything else.
	KeyBase64Encoded func(msg any) bool
	// SetKeyBase64Encoded marks the Key of msg, a *pulsar.ProducerMessage, as the base64 text of a
	// binary key, so the producer sends the key with partition_key_b64_encoded.
	SetKeyBase64Encoded func(msg any)
	// MessageKeyBytes returns the key of a pulsar.Message that a v4 consumer received, as bytes. It
	// reports false for anything else. The key is nil when the message has none. When the message
	// carries the partition_key_b64_encoded flag, as a Java SEPARATED key/value message does, the
	// key is the standard base64 decoding of the key, or the key as it is when that fails; a flagged
	// empty key is an empty, non-nil slice.
	MessageKeyBytes func(msg any) (key []byte, ok bool)
	// BatchIndexAckID takes a pulsar.MessageID that names one message of a batch, with a batch
	// index of 0 or more in a batch of more than one message, and that has no batch tracker, as an
	// id restored from its bytes. It returns a pulsar.MessageID for the same message with a fresh
	// batch tracker of the id's batch size, so that a consumer with batch-index acknowledgment
	// acknowledges only that message instead of the whole batch. It reports false for any other
	// id, which needs no change.
	BatchIndexAckID func(id any) (any, bool)
	// NewTransaction returns a pulsar.Transaction with id (mostSigBits, leastSigBits) that runs on coordinator.
	NewTransaction func(client any, coordinator TxnCoordinator, mostSigBits, leastSigBits uint64,
		timeout time.Duration) (any, error)
	// AckIDWithTxn acknowledges id in txn, a transaction made by NewTransaction, on consumer, a consumer
	// made by SubscribeSegment. With cumulative, the ack covers every message up to id. The ack of a
	// message of a batch covers that message alone, or the batch up to it, and carries the batch size,
	// whatever the other messages of the batch were acknowledged in.
	AckIDWithTxn func(consumer any, id any, txn any, cumulative bool) error
)
