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

package pulsar

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// chunkReceiver feeds entries to a partition consumer without a broker. The entries are numbered
// from 0 in ledger 1.
type chunkReceiver struct {
	t    *testing.T
	pc   *partitionConsumer
	next uint64
}

func newChunkReceiver(t *testing.T) *chunkReceiver {
	pc := &partitionConsumer{
		queueCh:  make(chan []*message, 10),
		eventsCh: make(chan interface{}, 10),
		options: &partitionConsumerOpts{
			maxPendingChunkedMessage: 10, expireTimeOfIncompleteChunk: time.Minute,
		},
		maxQueueSize:       1000, // the permits returned stay below the threshold of a flow command
		permitsInitialized: true,
		metrics:            newTestMetrics(),
		decryptor:          crypto.NewNoopDecryptor(),
		log:                log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: pc}
	pc.chunkedMsgCtxMap = newChunkedMsgCtxMap(pc.options.maxPendingChunkedMessage, pc)
	pc.unAckChunksTracker = newUnAckChunksTracker(pc)
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)
	return &chunkReceiver{t: t, pc: pc}
}

// receive delivers the next entry: the given chunk of the message uuid, or a message that is not
// chunked if chunks is 0. It returns the message that the entry made available, nil if none.
func (r *chunkReceiver) receive(uuid string, chunk, chunks int32) *message {
	r.t.Helper()
	meta := &pb.MessageMetadata{ProducerName: proto.String(uuid), SequenceId: proto.Uint64(0),
		PublishTime: proto.Uint64(1)}
	if chunks > 0 {
		meta.Uuid, meta.ChunkId, meta.NumChunksFromMsg = &uuid, &chunk, &chunks
		meta.TotalChunkMsgSize = proto.Int32(5 * chunks)
	}
	cmd := &pb.CommandMessage{
		MessageId: &pb.MessageIdData{LedgerId: proto.Uint64(1), EntryId: proto.Uint64(r.next)},
	}
	r.next++
	require.NoError(r.t, r.pc.MessageReceived(cmd, internal.NewBufferWrapper(keyFlagFrame(r.t, meta))))
	select {
	case msgs := <-r.pc.queueCh:
		require.Len(r.t, msgs, 1)
		return msgs[0]
	default:
		return nil
	}
}

// The broker spends a permit on each entry. The consumer returns the one of a chunk that is not the
// last one, and the one of a last chunk that it drops, since the application, which returns the
// others, never takes a message for it.
func TestChunkReturnsPermitOnce(t *testing.T) {
	permits := func(r *chunkReceiver) int32 { return r.pc.availablePermits.get() }

	t.Run("complete message", func(t *testing.T) {
		r := newChunkReceiver(t)
		assert.Nil(t, r.receive("a", 0, 3))
		assert.Nil(t, r.receive("a", 1, 3))
		assert.Equal(t, int32(2), permits(r))
		assert.NotNil(t, r.receive("a", 2, 3))
		assert.Equal(t, int32(2), permits(r), "the application returns the permit of the last chunk")
	})
	t.Run("no first chunk", func(t *testing.T) {
		r := newChunkReceiver(t)
		assert.Nil(t, r.receive("a", 1, 3))
		assert.Equal(t, int32(1), permits(r))
		assert.Nil(t, r.receive("a", 2, 3))
		assert.Equal(t, int32(2), permits(r))
	})
	t.Run("gap before the last chunk", func(t *testing.T) {
		r := newChunkReceiver(t)
		assert.Nil(t, r.receive("a", 0, 3))
		assert.Nil(t, r.receive("a", 2, 3))
		assert.Equal(t, int32(2), permits(r))
		assert.NotNil(t, r.receive("b", 0, 0))
	})
}

// A message carries the first chunk of the earliest chunked message that was incomplete when it
// arrived.
func TestIncompleteChunkID(t *testing.T) {
	r := newChunkReceiver(t)
	check := func(want int64, m *message, msg string) {
		t.Helper()
		require.NotNil(t, m, msg)
		id, ok := v5bridge.IncompleteChunkID(m)
		if want < 0 {
			assert.False(t, ok, msg)
			return
		}
		require.True(t, ok, msg)
		assert.Equal(t, int64(1), id.(MessageID).LedgerID(), msg)
		assert.Equal(t, want, id.(MessageID).EntryID(), msg)
	}
	check(-1, r.receive("m", 0, 0), "no chunked message")           // entry 0
	assert.Nil(t, r.receive("a", 0, 2))                             // entry 1
	check(1, r.receive("m", 0, 0), "a is incomplete")               // entry 2
	assert.Nil(t, r.receive("b", 0, 2))                             // entry 3
	check(1, r.receive("m", 0, 0), "a and b are incomplete")        // entry 4
	check(3, r.receive("a", 1, 2), "a completes, b is incomplete")  // entry 5
	check(-1, r.receive("b", 1, 2), "b completes, nothing is left") // entry 6
	check(-1, r.receive("m", 0, 0), "no chunked message is left")   // entry 7

	assert.Nil(t, r.receive("c", 0, 2)) // entry 8
	r.pc.chunkedMsgCtxMap.discardChunkMessage("c", false)
	check(-1, r.receive("m", 0, 0), "c has expired")

	_, ok := v5bridge.IncompleteChunkID("x")
	assert.False(t, ok)
}
