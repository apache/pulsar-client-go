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

package internal

import (
	"sort"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal/compression"
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"google.golang.org/protobuf/proto"
)

// entryBucketBatchContainer groups messages into one batch per hash bucket of
// a scalable-topic segment, and stamps each flushed entry with the smallest and
// largest bucket hash it contains. It implements BatchBuilder as a multiple
// batches container.
type entryBucketBatchContainer struct {
	batchContainer
	splits          []uint32
	compressionType pb.CompressionType
	level           compression.Level

	// per-bucket state, indexed by bucket
	containers []*batchContainer
	hashMin    []uint16
	hashMax    []uint16
}

// NewEntryBucketBatcherBuilderProvider returns a BatcherBuilderProvider that
// batches messages by the bucket (defined by splits) of their key hash.
func NewEntryBucketBatcherBuilderProvider(splits []uint32) BatcherBuilderProvider {
	splits = append([]uint32(nil), splits...)
	return func(
		maxMessages uint, maxBatchSize uint, maxMessageSize uint32, producerName string, producerID uint64,
		compressionType pb.CompressionType, level compression.Level,
		bufferPool BuffersPool, metrics *Metrics, logger log.Logger, encryptor crypto.Encryptor,
	) (BatchBuilder, error) {
		n := len(splits) + 1
		bb := &entryBucketBatchContainer{
			batchContainer: newBatchContainer(
				maxMessages, maxBatchSize, maxMessageSize, producerName, producerID,
				compressionType, level, bufferPool, metrics, logger, encryptor,
			),
			splits:          splits,
			compressionType: compressionType,
			level:           level,
			containers:      make([]*batchContainer, n),
			hashMin:         make([]uint16, n),
			hashMax:         make([]uint16, n),
		}
		if compressionType != pb.CompressionType_NONE {
			bb.msgMetadata.Compression = &compressionType
		}
		return bb, nil
	}
}

// IsFull checks if the size in the current batch meets or exceeds the maximum size allowed by the batch
func (bc *entryBucketBatchContainer) IsFull() bool {
	return bc.numMessages >= bc.maxMessages || bc.buffer.ReadableBytes() >= uint32(bc.maxBatchSize)
}

func (bc *entryBucketBatchContainer) IsMultiBatches() bool {
	return true
}

func (bc *entryBucketBatchContainer) hasSpace(payload []byte) bool {
	if bc.numMessages == 0 {
		// allow to add at least one message
		return true
	}
	msgSize := uint32(len(payload))
	return bc.numMessages+1 <= bc.maxMessages && bc.buffer.ReadableBytes()+msgSize <= uint32(bc.maxBatchSize)
}

// Add adds a single message to the batch of the bucket its key hashes to.
func (bc *entryBucketBatchContainer) Add(
	metadata *pb.SingleMessageMetadata, sequenceIDGenerator *uint64,
	payload []byte,
	callback interface{}, replicateTo []string, deliverAt time.Time,
	schemaVersion []byte, multiSchemaEnabled bool,
	useTxn bool,
	mostSigBits uint64,
	leastSigBits uint64,
) bool {
	if replicateTo != nil && bc.numMessages != 0 {
		// force the current batch to flush and send the message individually
		return false
	} else if bc.msgMetadata.ReplicateTo != nil {
		// a message with a replication cluster list is already pending; flush first
		return false
	} else if !bc.hasSpace(payload) {
		return false
	}

	var bucketHash uint16
	if k := metadata.GetOrderingKey(); k != nil {
		_, bucketHash = ScalableKeyHashes(string(k))
	} else if k := metadata.GetPartitionKey(); k != "" {
		_, bucketHash = ScalableKeyHashes(k)
	}
	bucket := BucketOf(bc.splits, bucketHash)

	part := bc.containers[bucket]
	if part == nil {
		t := newBatchContainer(
			bc.maxMessages, bc.maxBatchSize, bc.maxMessageSize, bc.producerName, bc.producerID,
			bc.compressionType, bc.level, bc.buffersPool, bc.metrics, bc.log, bc.encryptor,
		)
		part = &t
		bc.containers[bucket] = part
	}

	empty := part.numMessages == 0
	if !part.Add(
		metadata, sequenceIDGenerator, payload, callback, replicateTo,
		deliverAt,
		schemaVersion, multiSchemaEnabled, useTxn, mostSigBits, leastSigBits,
	) {
		return false
	}
	if empty {
		bc.hashMin[bucket], bc.hashMax[bucket] = bucketHash, bucketHash
	} else {
		bc.hashMin[bucket] = min(bc.hashMin[bucket], bucketHash)
		bc.hashMax[bucket] = max(bc.hashMax[bucket], bucketHash)
	}
	addSingleMessageToBatch(bc.buffer, metadata, payload)

	bc.numMessages++
	bc.callbacks = append(bc.callbacks, callback)
	return true
}

func (bc *entryBucketBatchContainer) reset() {
	for _, container := range bc.containers {
		if container != nil {
			container.reset()
		}
	}
	bc.numMessages = 0
	bc.buffer.Clear()
	bc.callbacks = []interface{}{}
	bc.msgMetadata.ReplicateTo = nil
	bc.msgMetadata.DeliverAtTime = nil
}

// Discard empties every bucket's batch without encoding it, and returns the callbacks of the discarded
// messages. The embedded batchContainer's Discard would leave the bucket batches in place.
func (bc *entryBucketBatchContainer) Discard() []interface{} {
	callbacks := bc.callbacks
	bc.reset()
	return callbacks
}

// FlushBatches flushes the non-empty bucket batches. As in Java's EntryBucketBatchContainer, each
// batch takes the sequence id of its last message, in the SEND command and in the message
// metadata, without highest_sequence_id, and the batches are ordered by that id. The buckets
// interleave sequence ids, as A(0, 2) and B(1): with the first id and the last one as
// highest_sequence_id, the broker's deduplication would drop B, written after A, as a duplicate;
// with the first id alone, it would not learn that A carries 2, and would accept 2 again from a
// recreated producer. Written B(1), then A(2), neither is a duplicate, and a replay of 1 or 2 is.
// Per-key order holds, since a key always maps to one bucket; the order across buckets follows
// these ids.
func (bc *entryBucketBatchContainer) FlushBatches() []*FlushBatch {
	if bc.numMessages == 0 {
		return nil
	}

	flushBatches := make([]*FlushBatch, 0, len(bc.containers))
	for i, container := range bc.containers {
		if container == nil || container.numMessages == 0 {
			continue
		}
		container.msgMetadata.EntryHashMin = proto.Uint32(uint32(bc.hashMin[i]))
		container.msgMetadata.EntryHashMax = proto.Uint32(uint32(bc.hashMax[i]))
		container.msgMetadata.SequenceId = proto.Uint64(container.highestSequenceID)
		container.cmdSend.Send.SequenceId = proto.Uint64(container.highestSequenceID)
		if batch := container.Flush(); batch != nil {
			flushBatches = append(flushBatches, batch)
		}
	}

	bc.reset()
	sort.SliceStable(flushBatches, func(i, j int) bool {
		return flushBatches[i].SequenceID < flushBatches[j].SequenceID
	})
	return flushBatches
}

func (bc *entryBucketBatchContainer) Flush() *FlushBatch {
	panic("multi batches container not support Flush(), please use FlushBatches() instead")
}

// Close closes the compression provider of every bucket batch that was created, in bucket order,
// and then the outer one, and returns the first error.
func (bc *entryBucketBatchContainer) Close() error {
	var first error
	for _, container := range bc.containers {
		if container == nil {
			continue
		}
		if err := container.Close(); err != nil && first == nil {
			first = err
		}
	}
	if err := bc.compressionProvider.Close(); err != nil && first == nil {
		first = err
	}
	return first
}
