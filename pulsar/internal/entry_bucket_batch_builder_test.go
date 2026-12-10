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
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal/compression"
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestMurmur3_32RawMatchesJava(t *testing.T) {
	cases := map[string]uint32{
		"a":        1009084850,
		"hello":    613153351,
		"key-1":    2561742240,
		"order-42": 1259446670,
		"测试":       4269123640,
		"":         0,
	}
	for k, want := range cases {
		assert.Equal(t, want, Murmur3_32Raw(k), "key %q", k)
	}
	assert.Equal(t, uint32(414258592), Murmur3_32Hash("key-1"))
}

func TestScalableKeyHashes(t *testing.T) {
	seg, bucket := ScalableKeyHashes("key-1")
	assert.Equal(t, uint16(39089), seg)
	assert.Equal(t, uint16(5536), bucket)
	seg, bucket = ScalableKeyHashes("测试")
	assert.Equal(t, uint16(65141), seg)
	assert.Equal(t, uint16(43064), bucket)
	seg, bucket = ScalableKeyHashes("")
	assert.Equal(t, uint16(0), seg)
	assert.Equal(t, uint16(0), bucket)
}

func TestBucketOf(t *testing.T) {
	assert.Equal(t, 0, BucketOf(nil, 0))
	assert.Equal(t, 0, BucketOf(nil, 0xFFFF))
	splits := []uint32{0x4000, 0x8000, 0xC000}
	cases := map[uint16]int{0x0000: 0, 0x3FFF: 0, 0x4000: 1, 0xBFFF: 2, 0xC000: 3, 0xFFFF: 3}
	for h, want := range cases {
		assert.Equal(t, want, BucketOf(splits, h), "hash %#x", h)
	}
}

func newTestEntryBucketBatcher(t *testing.T, splits []uint32) BatchBuilder {
	b, err := NewEntryBucketBatcherBuilderProvider(splits)(
		1000, 1000000, 1000000, "test", 1,
		pb.CompressionType_NONE, compression.Level(0),
		&bufferPoolImpl{},
		NewMetricsProvider(2, map[string]string{}, prometheus.DefaultRegisterer),
		log.NewLoggerWithLogrus(logrus.StandardLogger()),
		crypto.NewNoopEncryptor(), // keeps the payload, which readBatchSequenceIDs reads
	)
	require.NoError(t, err)
	return b
}

// addKeyed adds a message with key to b, with the next sequence id of seq, which the producer sets
// on every message of a batch.
func addKeyed(t *testing.T, b BatchBuilder, seq *uint64, key string) {
	addKeyedWithSequenceID(t, b, seq, key, GetAndAdd(seq, 1))
}

// addKeyedWithSequenceID adds a message with key and sequence id id to b.
func addKeyedWithSequenceID(t *testing.T, b BatchBuilder, seq *uint64, key string, id uint64) {
	md := &pb.SingleMessageMetadata{PayloadSize: proto.Int32(int32(len("test"))), SequenceId: proto.Uint64(id)}
	if key != "" {
		md.PartitionKey = proto.String(key)
	}
	require.True(t, b.Add(md, seq, []byte("test"), nil, nil, time.Now(), nil, false, false, 0, 0))
}

// readFlushedSend parses the SEND command out of a serialized frame: totalSize, cmdSize, cmd.
func readFlushedSend(t *testing.T, b *FlushBatch) *pb.CommandSend {
	data := b.BatchData.ReadableSlice()
	cmdSize := int(binary.BigEndian.Uint32(data[4:]))
	cmd := &pb.BaseCommand{}
	require.NoError(t, proto.Unmarshal(data[8:8+cmdSize], cmd))
	require.Equal(t, pb.BaseCommand_SEND, cmd.GetType())
	return cmd.GetSend()
}

// readBatchSequenceIDs returns the sequence ids of the messages of a flushed batch, in order.
func readBatchSequenceIDs(t *testing.T, b *FlushBatch) []uint64 {
	data := b.BatchData.ReadableSlice()
	off := 4
	cmdSize := int(binary.BigEndian.Uint32(data[off:]))
	off += 4 + cmdSize + 2 + 4
	mdSize := int(binary.BigEndian.Uint32(data[off:]))
	off += 4
	md := &pb.MessageMetadata{}
	require.NoError(t, proto.Unmarshal(data[off:off+mdSize], md))
	off += mdSize
	ids := make([]uint64, 0, md.GetNumMessagesInBatch())
	for range md.GetNumMessagesInBatch() {
		smmSize := int(binary.BigEndian.Uint32(data[off:]))
		off += 4
		smm := &pb.SingleMessageMetadata{}
		require.NoError(t, proto.Unmarshal(data[off:off+smmSize], smm))
		off += smmSize + int(smm.GetPayloadSize())
		ids = append(ids, smm.GetSequenceId())
	}
	return ids
}

// assertBatchSequenceID checks that the flushed batch b has sequence id want in the SEND command,
// in the message metadata and for the pending item, without highest_sequence_id.
func assertBatchSequenceID(t *testing.T, b *FlushBatch, want uint64) {
	t.Helper()
	assert.Equal(t, want, b.SequenceID, "the sequence id that the receipt is matched with")
	send, md := readFlushedSend(t, b), readFlushedMetadata(t, b)
	assert.Equal(t, want, send.GetSequenceId(), "the sequence id of the SEND command")
	assert.Equal(t, want, md.GetSequenceId(), "the sequence id of the message metadata")
	assert.Nil(t, send.HighestSequenceId, "the SEND command has no highest_sequence_id")
	assert.Nil(t, md.HighestSequenceId, "the message metadata has no highest_sequence_id")
}

// readFlushedMetadata parses the message metadata out of a serialized frame:
// totalSize, cmdSize, cmd, magic, checksum, metadataSize, metadata.
func readFlushedMetadata(t *testing.T, b *FlushBatch) *pb.MessageMetadata {
	data := b.BatchData.ReadableSlice()
	off := 4
	cmdSize := int(binary.BigEndian.Uint32(data[off:]))
	off += 4 + cmdSize
	require.Equal(t, uint16(0x0e01), binary.BigEndian.Uint16(data[off:]))
	off += 2 + 4
	mdSize := int(binary.BigEndian.Uint32(data[off:]))
	off += 4
	md := &pb.MessageMetadata{}
	require.NoError(t, proto.Unmarshal(data[off:off+mdSize], md))
	return md
}

func TestEntryBucketBatcherGroupsByBucketAndStamps(t *testing.T) {
	b := newTestEntryBucketBatcher(t, []uint32{0x8000})
	assert.True(t, b.IsMultiBatches())
	seq := uint64(0)
	addKeyed(t, b, &seq, "key-1") // 5536, sequence id 0
	addKeyed(t, b, &seq, "hello") // 64071, sequence id 1
	addKeyed(t, b, &seq, "a")     // 27058, sequence id 2

	// Each batch takes the sequence id of its last message, and the batches are ordered by it: the
	// batch of bucket 1 (1) comes before the batch of bucket 0 (0 and 2).
	batches := b.FlushBatches()
	require.Len(t, batches, 2)
	md0 := readFlushedMetadata(t, batches[0])
	assert.Equal(t, int32(1), md0.GetNumMessagesInBatch())
	assert.Equal(t, uint32(64071), md0.GetEntryHashMin())
	assert.Equal(t, uint32(64071), md0.GetEntryHashMax())
	assertBatchSequenceID(t, batches[0], 1)
	md1 := readFlushedMetadata(t, batches[1])
	assert.Equal(t, int32(2), md1.GetNumMessagesInBatch())
	assert.Equal(t, uint32(5536), md1.GetEntryHashMin())
	assert.Equal(t, uint32(27058), md1.GetEntryHashMax())
	assertBatchSequenceID(t, batches[1], 2)
}

// The buckets interleave sequence ids, as A(0, 2) and B(1). As in Java's EntryBucketBatchContainer,
// each bucket batch takes the sequence id of its last message, without highest_sequence_id, and the
// batches are written in the order of these ids: B(1), then A(2). With deduplication, the broker
// then takes neither for a duplicate, and knows every id each batch carries, so a producer that
// sends one of them again is deduplicated. The messages keep their own sequence ids.
func TestEntryBucketBatcherInterleavedBucketsTakeTheirLastSequenceID(t *testing.T) {
	b := newTestEntryBucketBatcher(t, []uint32{0x4000, 0x8000, 0xC000})
	seq := uint64(100)
	addKeyedWithSequenceID(t, b, &seq, "key-1", 0) // bucket 0 (5536): A
	addKeyedWithSequenceID(t, b, &seq, "a", 1)     // bucket 1 (27058): B
	addKeyedWithSequenceID(t, b, &seq, "key-1", 2) // A

	batches := b.FlushBatches()
	require.Len(t, batches, 2)
	assertBatchSequenceID(t, batches[0], 1)
	assert.Equal(t, []uint64{1}, readBatchSequenceIDs(t, batches[0]), "B is written first")
	assertBatchSequenceID(t, batches[1], 2)
	assert.Equal(t, []uint64{0, 2}, readBatchSequenceIDs(t, batches[1]), "then A")

	// Three buckets: A(3, 6), B(4), C(5, 7) are written B(4), A(6), C(7).
	addKeyedWithSequenceID(t, b, &seq, "key-1", 3) // A
	addKeyedWithSequenceID(t, b, &seq, "a", 4)     // B
	addKeyedWithSequenceID(t, b, &seq, "hello", 5) // bucket 3 (64071): C
	addKeyedWithSequenceID(t, b, &seq, "key-1", 6) // A
	addKeyedWithSequenceID(t, b, &seq, "hello", 7) // C
	batches = b.FlushBatches()
	require.Len(t, batches, 3)
	assertBatchSequenceID(t, batches[0], 4)
	assert.Equal(t, []uint64{4}, readBatchSequenceIDs(t, batches[0]))
	assertBatchSequenceID(t, batches[1], 6)
	assert.Equal(t, []uint64{3, 6}, readBatchSequenceIDs(t, batches[1]))
	assertBatchSequenceID(t, batches[2], 7)
	assert.Equal(t, []uint64{5, 7}, readBatchSequenceIDs(t, batches[2]))
}

// Discard is how a producer that closes itself takes back the messages of its open batch, to fail
// them: every bucket's batch must be emptied, so nothing discarded is flushed later.
func TestEntryBucketBatcherDiscardEmptiesEveryBucket(t *testing.T) {
	b := newTestEntryBucketBatcher(t, []uint32{0x8000})
	seq := uint64(0)
	for _, key := range []string{"key-1", "hello", "a"} { // buckets 0, 1, 0
		md := &pb.SingleMessageMetadata{PayloadSize: proto.Int32(0), PartitionKey: proto.String(key)}
		require.True(t, b.Add(md, &seq, []byte("test"), "cb-"+key, nil, time.Now(), nil, false, false, 0, 0))
	}

	assert.ElementsMatch(t, []interface{}{"cb-key-1", "cb-hello", "cb-a"}, b.Discard())
	assert.Nil(t, b.FlushBatches())

	addKeyed(t, b, &seq, "key-1")
	batches := b.FlushBatches()
	require.Len(t, batches, 1, "a discarded message must not be flushed with the next batch")
	assert.Equal(t, int32(1), readFlushedMetadata(t, batches[0]).GetNumMessagesInBatch())
}

func TestEntryBucketBatcherSingleBucketStillStamps(t *testing.T) {
	b := newTestEntryBucketBatcher(t, nil)
	seq := uint64(0)
	addKeyed(t, b, &seq, "hello")
	batches := b.FlushBatches()
	require.Len(t, batches, 1)
	md := readFlushedMetadata(t, batches[0])
	require.NotNil(t, md.EntryHashMin)
	assert.Equal(t, uint32(64071), md.GetEntryHashMin())
	assert.Equal(t, uint32(64071), md.GetEntryHashMax())

	addKeyed(t, b, &seq, "")
	batches = b.FlushBatches()
	require.Len(t, batches, 1)
	md = readFlushedMetadata(t, batches[0])
	require.NotNil(t, md.EntryHashMin)
	assert.Equal(t, uint32(0), md.GetEntryHashMin())
	assert.Equal(t, uint32(0), md.GetEntryHashMax())
}

// closeCountingProvider is a compression provider that counts its Close calls and returns err
// from each of them.
type closeCountingProvider struct {
	compression.Provider
	closes int
	err    error
}

func (p *closeCountingProvider) Close() error {
	p.closes++
	return p.err
}

// Each bucket batch has a compression provider of its own, which Close must close too: the
// pure-Go Zstd provider releases its encoder and decoder in Close.
func TestEntryBucketBatcherCloseClosesEveryBucketProvider(t *testing.T) {
	newBatcher := func(t *testing.T) (*entryBucketBatchContainer, *closeCountingProvider, []*closeCountingProvider) {
		b := newTestEntryBucketBatcher(t, []uint32{0x4000, 0x8000, 0xC000}).(*entryBucketBatchContainer)
		seq := uint64(0)
		addKeyed(t, b, &seq, "key-1") // bucket 0
		addKeyed(t, b, &seq, "hello") // bucket 3
		b.FlushBatches()
		require.Nil(t, b.containers[1], "bucket 1 got no message")
		require.Nil(t, b.containers[2], "bucket 2 got no message")
		outer := &closeCountingProvider{Provider: b.compressionProvider}
		b.compressionProvider = outer
		var buckets []*closeCountingProvider
		for _, c := range b.containers {
			if c != nil {
				p := &closeCountingProvider{Provider: c.compressionProvider}
				c.compressionProvider = p
				buckets = append(buckets, p)
			}
		}
		require.Len(t, buckets, 2)
		return b, outer, buckets
	}

	t.Run("closes every provider", func(t *testing.T) {
		b, outer, buckets := newBatcher(t)
		require.NoError(t, b.Close())
		assert.Equal(t, 1, outer.closes, "the outer provider")
		for i, p := range buckets {
			assert.Equal(t, 1, p.closes, "the provider of bucket batch %d", i)
		}
	})

	t.Run("returns the first error", func(t *testing.T) {
		b, outer, buckets := newBatcher(t)
		first, second := errors.New("first"), errors.New("second")
		buckets[0].err, buckets[1].err, outer.err = first, second, errors.New("outer")
		assert.Same(t, first, b.Close())
		assert.Equal(t, 1, outer.closes, "a failure does not stop the others from closing")
		assert.Equal(t, 1, buckets[1].closes, "a failure does not stop the others from closing")
	})
}
