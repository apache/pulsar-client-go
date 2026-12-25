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
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// parseSendFrame decodes the CommandSend and the MessageMetadata of a serialized
// batch frame: [TOTAL_SIZE][CMD_SIZE][CMD][MAGIC][CHECKSUM][METADATA_SIZE][METADATA][PAYLOAD].
func parseSendFrame(t *testing.T, frame []byte) (*pb.CommandSend, *pb.MessageMetadata) {
	t.Helper()
	send, meta, _ := parseSendFrameWithMessages(t, frame)
	return send, meta
}

func parseSendFrameWithMessages(t *testing.T, frame []byte) (
	*pb.CommandSend, *pb.MessageMetadata, []*pb.SingleMessageMetadata,
) {
	t.Helper()
	require.GreaterOrEqual(t, len(frame), 8)
	cmdSize := binary.BigEndian.Uint32(frame[4:8])
	var cmd pb.BaseCommand
	require.NoError(t, proto.Unmarshal(frame[8:8+cmdSize], &cmd))
	reader := NewMessageReaderFromArray(frame[8+cmdSize:])
	meta, err := reader.ReadMessageMetadata()
	require.NoError(t, err)
	numMsgs := int(meta.GetNumMessagesInBatch())
	singles := make([]*pb.SingleMessageMetadata, 0, numMsgs)
	for i := 0; i < numMsgs; i++ {
		smm, _, err := reader.ReadMessage()
		require.NoError(t, err)
		singles = append(singles, smm)
	}
	return cmd.GetSend(), meta, singles
}

func newTestBatchBuilder(t *testing.T, batchingKeyed bool) BatchBuilder {
	t.Helper()
	metrics := NewMetricsProvider(2, map[string]string{}, prometheus.NewRegistry())
	logger := log.NewLoggerWithLogrus(logrus.StandardLogger())
	if batchingKeyed {
		b, err := NewKeyBasedBatchBuilder(1000, 1000, 1000, "test", 1, pb.CompressionType_NONE,
			compression.Level(0), &bufferPoolImpl{}, metrics, logger, crypto.NewNoopEncryptor())
		require.NoError(t, err)
		return b
	}
	b, err := NewBatchBuilder(1000, 1000, 1000, "test", 1, pb.CompressionType_NONE,
		compression.Level(0), &bufferPoolImpl{}, metrics, logger, crypto.NewNoopEncryptor())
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

// Regression for issue 1619 (matching Java BatchMessageKeyBasedContainer.createOpSendMsgs and
// BatchMessageContainerImpl.createOpSendMsg): each key-based sub-batch uses its last message's
// sequence id as both sequence_id and highest_sequence_id on CommandSend and MessageMetadata,
// reports that same id on FlushBatch.SequenceID, and is sorted in increasing order of that id
// while keeping each inner message's own sequence id intact. Unlike Java's 1-message shortcut
// (which omits highest_sequence_id), Go always serializes sub-batches as batch frames and sets
// highest_sequence_id on 1-message sub-batches as well.
func TestKeyBasedBatchFlushUsesHighestSequenceIDAndOrder(t *testing.T) {
	type inputMsg struct {
		key string
		seq uint64
	}
	type expectedBatch struct {
		key       string
		outerSeq  uint64
		innerSeqs []uint64
	}

	cases := []struct {
		name     string
		inputs   []inputMsg
		expected []expectedBatch
	}{
		{
			name: "interleaved single and multi (issue 1619)",
			inputs: []inputMsg{
				{key: "A", seq: 0},
				{key: "B", seq: 1},
				{key: "A", seq: 2},
			},
			expected: []expectedBatch{
				{key: "B", outerSeq: 1, innerSeqs: []uint64{1}},
				{key: "A", outerSeq: 2, innerSeqs: []uint64{0, 2}},
			},
		},
		{
			name: "interleaved multi-message sub-batches",
			inputs: []inputMsg{
				{key: "A", seq: 0},
				{key: "B", seq: 1},
				{key: "B", seq: 2},
				{key: "A", seq: 3},
				{key: "A", seq: 4},
			},
			expected: []expectedBatch{
				{key: "B", outerSeq: 2, innerSeqs: []uint64{1, 2}},
				{key: "A", outerSeq: 4, innerSeqs: []uint64{0, 3, 4}},
			},
		},
		{
			name: "distant sequence ids above int32 max",
			inputs: []inputMsg{
				{key: "A", seq: 0},
				{key: "B", seq: 1},
				{key: "B", seq: (1 << 31) + 1},
				{key: "A", seq: (1 << 32) + 5},
			},
			expected: []expectedBatch{
				{key: "B", outerSeq: (1 << 31) + 1, innerSeqs: []uint64{1, (1 << 31) + 1}},
				{key: "A", outerSeq: (1 << 32) + 5, innerSeqs: []uint64{0, (1 << 32) + 5}},
			},
		},
	}

	b := newTestBatchBuilder(t, true)
	defer b.Close()

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, msg := range tc.inputs {
				addWithSequenceID(b, msg.seq, msg.key)
			}

			batches := b.FlushBatches()
			require.Len(t, batches, len(tc.expected))
			for i, want := range tc.expected {
				fb := batches[i]
				require.NoError(t, fb.Error)
				require.Equal(t, want.outerSeq, fb.SequenceID)

				send, meta, singles := parseSendFrameWithMessages(t, fb.BatchData.ReadableSlice())
				require.Equal(t, want.outerSeq, send.GetSequenceId())
				require.NotNil(t, send.HighestSequenceId)
				require.Equal(t, want.outerSeq, send.GetHighestSequenceId())
				require.Equal(t, int32(len(want.innerSeqs)), send.GetNumMessages())

				require.Equal(t, want.outerSeq, meta.GetSequenceId())
				require.NotNil(t, meta.HighestSequenceId)
				require.Equal(t, want.outerSeq, meta.GetHighestSequenceId())
				require.Equal(t, int32(len(want.innerSeqs)), meta.GetNumMessagesInBatch())

				require.Len(t, singles, len(want.innerSeqs))
				for j, wantSeq := range want.innerSeqs {
					require.Equal(t, []byte(want.key), singles[j].GetOrderingKey())
					require.Equal(t, wantSeq, singles[j].GetSequenceId())
				}
			}
		})
	}
}
