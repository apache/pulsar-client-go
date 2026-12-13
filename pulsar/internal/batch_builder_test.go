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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal/compression"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// parseSendFrame decodes the CommandSend and the MessageMetadata of a serialized
// batch frame: [TOTAL_SIZE][CMD_SIZE][CMD][MAGIC][CHECKSUM][METADATA_SIZE][METADATA][PAYLOAD].
func parseSendFrame(t *testing.T, frame []byte) (*pb.CommandSend, *pb.MessageMetadata) {
	t.Helper()
	require.GreaterOrEqual(t, len(frame), 8)
	cmdSize := binary.BigEndian.Uint32(frame[4:8])
	var cmd pb.BaseCommand
	require.NoError(t, proto.Unmarshal(frame[8:8+cmdSize], &cmd))
	meta, err := NewMessageReaderFromArray(frame[8+cmdSize:]).ReadMessageMetadata()
	require.NoError(t, err)
	return cmd.GetSend(), meta
}

func newTestBatchBuilder(t *testing.T, batchingKeyed bool) BatchBuilder {
	t.Helper()
	metrics := NewMetricsProvider(2, map[string]string{}, prometheus.NewRegistry())
	logger := log.NewLoggerWithLogrus(logrus.StandardLogger())
	if batchingKeyed {
		b, err := NewKeyBasedBatchBuilder(1000, 1000, 1000, "test", 1, pb.CompressionType_NONE,
			compression.Level(0), &bufferPoolImpl{}, metrics, logger, &mockEncryptor{})
		require.NoError(t, err)
		return b
	}
	b, err := NewBatchBuilder(1000, 1000, 1000, "test", 1, pb.CompressionType_NONE,
		compression.Level(0), &bufferPoolImpl{}, metrics, logger, &mockEncryptor{})
	require.NoError(t, err)
	return b
}

func addWithSequenceID(b BatchBuilder, seq uint64, key string) {
	smm := &pb.SingleMessageMetadata{
		SequenceId:  proto.Uint64(seq),
		PayloadSize: proto.Int32(4),
	}
	if key != "" {
		smm.OrderingKey = []byte(key)
	}
	gen := uint64(0)
	b.Add(smm, &gen, []byte("test"), nil, nil, time.Now(), nil, false, false, 0, 0)
}

// A batch carries the sequence id of its first message in sequence_id and the
// sequence id of its last message in highest_sequence_id, both on CommandSend and
// on the message metadata.
func TestBatchBuilderFlushSetsHighestSequenceID(t *testing.T) {
	b := newTestBatchBuilder(t, false)
	defer b.Close()

	addWithSequenceID(b, 5, "")
	addWithSequenceID(b, 6, "")
	addWithSequenceID(b, 7, "")

	flushed := b.Flush()
	require.NotNil(t, flushed)
	require.NoError(t, flushed.Error)
	require.Equal(t, uint64(5), flushed.SequenceID)

	send, meta := parseSendFrame(t, flushed.BatchData.ReadableSlice())
	require.Equal(t, uint64(5), send.GetSequenceId())
	require.Equal(t, uint64(7), send.GetHighestSequenceId())
	require.Equal(t, uint64(5), meta.GetSequenceId())
	require.Equal(t, uint64(7), meta.GetHighestSequenceId())
}

// The batch metadata takes the partition key of its first message together with its
// partition_key_b64_encoded flag, so a binary key is not read as plain text.
func TestBatchBuilderKeepsBase64EncodedPartitionKey(t *testing.T) {
	b := newTestBatchBuilder(t, false)
	defer b.Close()

	gen := uint64(0)
	b.Add(&pb.SingleMessageMetadata{
		PayloadSize:            proto.Int32(4),
		PartitionKey:           proto.String("AQID"),
		PartitionKeyB64Encoded: proto.Bool(true),
	}, &gen, []byte("test"), nil, nil, time.Now(), nil, false, false, 0, 0)

	flushed := b.Flush()
	require.NotNil(t, flushed)
	require.NoError(t, flushed.Error)
	_, meta := parseSendFrame(t, flushed.BatchData.ReadableSlice())
	require.Equal(t, "AQID", meta.GetPartitionKey())
	require.True(t, meta.GetPartitionKeyB64Encoded())

	// The next batch starts with a plain key, so the flag must not carry over.
	b.Add(&pb.SingleMessageMetadata{
		PayloadSize:  proto.Int32(4),
		PartitionKey: proto.String("plain"),
	}, &gen, []byte("test"), nil, nil, time.Now(), nil, false, false, 0, 0)

	flushed = b.Flush()
	require.NotNil(t, flushed)
	require.NoError(t, flushed.Error)
	_, meta = parseSendFrame(t, flushed.BatchData.ReadableSlice())
	require.Equal(t, "plain", meta.GetPartitionKey())
	require.False(t, meta.GetPartitionKeyB64Encoded())
}

// Key-based sub-batches can interleave sequence ids (a: 1,3; b: 2,4), so advertising a
// sub-batch's last id as highest_sequence_id could make the broker drop a later-sent
// sub-batch with lower ids as a duplicate. They must not set highest_sequence_id.
func TestKeyBasedBatchFlushDoesNotSetHighestSequenceID(t *testing.T) {
	b := newTestBatchBuilder(t, true)
	defer b.Close()

	addWithSequenceID(b, 1, "a")
	addWithSequenceID(b, 2, "b")
	addWithSequenceID(b, 3, "a")
	addWithSequenceID(b, 4, "b")

	batches := b.FlushBatches()
	require.Len(t, batches, 2)
	for i, fb := range batches {
		first := uint64(i + 1)
		require.NoError(t, fb.Error)
		require.Equal(t, first, fb.SequenceID)
		send, meta := parseSendFrame(t, fb.BatchData.ReadableSlice())
		require.Equal(t, first, send.GetSequenceId())
		require.Nil(t, send.HighestSequenceId)
		require.Equal(t, first, meta.GetSequenceId())
		require.Nil(t, meta.HighestSequenceId)
	}
}

type txnTestID struct {
	use         bool
	most, least uint64
}

var (
	txnPlain = txnTestID{}
	txnA     = txnTestID{use: true, most: 7, least: 1 << 40}
	txnB     = txnTestID{use: true, most: 7, least: 1<<40 + 1}
)

// forEachTxnTestBuilder runs fn over the default, key-based and single-bucket entry-bucket builders.
func forEachTxnTestBuilder(t *testing.T, fn func(t *testing.T, b BatchBuilder)) {
	builders := map[string]func(t *testing.T) BatchBuilder{
		"default":      func(t *testing.T) BatchBuilder { return newTestBatchBuilder(t, false) },
		"key-based":    func(t *testing.T) BatchBuilder { return newTestBatchBuilder(t, true) },
		"entry-bucket": func(t *testing.T) BatchBuilder { return newTestEntryBucketBatcher(t, nil) },
	}
	for name, newBuilder := range builders {
		t.Run(name, func(t *testing.T) {
			b := newBuilder(t)
			defer b.Close()
			fn(t, b)
		})
	}
}

func addTxnMessage(b BatchBuilder, seq *uint64, txn txnTestID) bool {
	smm := &pb.SingleMessageMetadata{PartitionKey: proto.String("key"), PayloadSize: proto.Int32(4)}
	return b.Add(smm, seq, []byte("test"), nil, nil, time.Now(), nil, false, txn.use, txn.most, txn.least)
}

// flushTxnTestBatches flushes b, whichever kind of builder it is.
func flushTxnTestBatches(b BatchBuilder) []*FlushBatch {
	if b.IsMultiBatches() {
		return b.FlushBatches()
	}
	if fb := b.Flush(); fb != nil {
		return []*FlushBatch{fb}
	}
	return nil
}

// A batch carries the id of its transaction on the SEND command and in the message metadata, and
// a batch that follows it without a transaction carries none.
func TestBatchBuildersStampTransactionID(t *testing.T) {
	forEachTxnTestBuilder(t, func(t *testing.T, b BatchBuilder) {
		seq := uint64(0)
		require.True(t, addTxnMessage(b, &seq, txnA))
		require.True(t, addTxnMessage(b, &seq, txnA))
		batches := flushTxnTestBatches(b)
		require.Len(t, batches, 1)
		require.NoError(t, batches[0].Error)
		send, meta := parseSendFrame(t, batches[0].BatchData.ReadableSlice())
		require.Equal(t, int32(2), send.GetNumMessages())
		require.Equal(t, txnA.most, send.GetTxnidMostBits())
		require.Equal(t, txnA.least, send.GetTxnidLeastBits())
		require.Equal(t, txnA.most, meta.GetTxnidMostBits())
		require.Equal(t, txnA.least, meta.GetTxnidLeastBits())

		require.True(t, addTxnMessage(b, &seq, txnPlain))
		batches = flushTxnTestBatches(b)
		require.Len(t, batches, 1)
		send, meta = parseSendFrame(t, batches[0].BatchData.ReadableSlice())
		require.Nil(t, send.TxnidMostBits)
		require.Nil(t, send.TxnidLeastBits)
		require.Nil(t, meta.TxnidMostBits)
		require.Nil(t, meta.TxnidLeastBits)
	})
}

// A batch holds the messages of one transaction, or none.
func TestBatchBuildersRefuseAnotherTransaction(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second txnTestID
		accepted      bool
	}{
		{"A then B", txnA, txnB, false},
		{"A then plain", txnA, txnPlain, false},
		{"plain then A", txnPlain, txnA, false},
		{"A then A", txnA, txnA, true},
		{"plain then plain", txnPlain, txnPlain, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forEachTxnTestBuilder(t, func(t *testing.T, b BatchBuilder) {
				seq := uint64(0)
				require.True(t, addTxnMessage(b, &seq, tc.first))
				require.Equal(t, tc.accepted, addTxnMessage(b, &seq, tc.second))
			})
		})
	}
}
