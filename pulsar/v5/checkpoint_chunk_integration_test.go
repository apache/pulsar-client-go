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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/crypto"
)

// chunkGate is a MessageCrypto that encrypts nothing. v4 calls Encrypt once for each chunk, on the
// goroutine of the producer, so it can hold a producer between two chunks of a message.
type chunkGate struct {
	reached     chan struct{} // closed once the first chunk is sent, before the next one is
	release     chan struct{} // the chunks after the first wait until it is closed
	releaseOnce sync.Once
	chunks      int // used only by the goroutine of the producer
}

func newChunkGate() *chunkGate {
	return &chunkGate{reached: make(chan struct{}), release: make(chan struct{})}
}

// unblock lets the producer send the other chunks.
func (g *chunkGate) unblock() { g.releaseOnce.Do(func() { close(g.release) }) }

func (g *chunkGate) AddPublicKeyCipher([]string, crypto.KeyReader) error { return nil }

func (g *chunkGate) RemoveKeyCipher(string) bool { return true }

func (g *chunkGate) Encrypt(_ []string, _ crypto.KeyReader, _ crypto.MessageMetadataSupplier,
	payload []byte) ([]byte, error) {
	g.chunks++
	if g.chunks == 2 {
		close(g.reached)
		<-g.release
	}
	return payload, nil
}

func (g *chunkGate) Decrypt(_ crypto.MessageMetadataSupplier, payload []byte, _ crypto.KeyReader) ([]byte, error) {
	return payload, nil
}

// heldChunkedSend is the send of a message in two chunks, which is held after the first chunk.
type heldChunkedSend struct {
	gate *chunkGate
	done chan error
}

// startChunkedSend sends the first of the two chunks of value to topic.
func startChunkedSend(ctx context.Context, t *testing.T, c *Client, topic, value string) *heldChunkedSend {
	t.Helper()
	h := &heldChunkedSend{gate: newChunkGate(), done: make(chan error, 1)}
	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{
		Topic: topic, DisableBatching: true, EnableChunking: true, ChunkMaxMessageSize: uint(len(value)/2 + 1),
		Encryption: &ProducerEncryptionInfo{MessageCrypto: h.gate},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		h.gate.unblock() // Close waits for the held send, also when the test fails before finish
		_ = p.Close()
	})
	p.SendAsync(ctx, &ProducerMessage[string]{Value: value},
		func(_ MessageID, _ *ProducerMessage[string], err error) { h.done <- err })
	select {
	case <-h.gate.reached:
	case <-ctx.Done():
		require.Fail(t, "the first chunk was not sent")
	}
	return h
}

// finish sends the last chunk.
func (h *heldChunkedSend) finish(t *testing.T) {
	t.Helper()
	h.gate.unblock()
	require.NoError(t, <-h.done)
}

// sendUnbatched sends value to topic in an entry of its own, and returns the number of the entry.
func sendUnbatched(ctx context.Context, t *testing.T, p *Producer[string], value string) int64 {
	t.Helper()
	id, err := p.Send(ctx, &ProducerMessage[string]{Value: value})
	require.NoError(t, err)
	return id.v4ID().EntryID()
}

// startChunkedTopic creates a topic of one segment, whose messages the broker keeps, and returns a
// client, the topic, and a producer that does not batch.
func startChunkedTopic(ctx context.Context, t *testing.T) (*Client, string, *Producer[string]) {
	t.Helper()
	c := newTestClient(t)
	topic := newTopicName(t, "checkpoint-chunk")
	createScalableTopic(t, topic, 1)
	pinSegments(t, c, topic)
	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{Topic: topic, DisableBatching: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return c, topic, p
}

// A message whose chunks are around a message that the application has received is still delivered
// after a restart from the checkpoint of that message.
func TestCheckpointConsumerResumesInsideChunkedMessage(t *testing.T) {
	a := strings.Repeat("a", 30)
	for _, tc := range []struct {
		name string
		// before is published before the first chunk, so that the chunk is not the first entry.
		before []string
		// finishFirst makes the last chunk arrive before the checkpoint is taken: the message is then
		// complete in the consumer, but the application has not received it.
		finishFirst bool
	}{
		{name: "first entry of the segment"},
		{name: "after another message", before: []string{"m0", "m1"}},
		{name: "complete but not received", before: []string{"m0"}, finishFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testContext(t)
			c, topic, p := startChunkedTopic(ctx, t)
			first := newStringCheckpointConsumer(ctx, t, c,
				CheckpointConsumerOptions{Topic: topic, StartPosition: EarliestCheckpoint()})
			for _, v := range tc.before {
				sendUnbatched(ctx, t, p, v)
			}
			n := int64(len(tc.before))
			send := startChunkedSend(ctx, t, c, topic, a)
			require.Equal(t, n+1, sendUnbatched(ctx, t, p, "b"), "b is right after the first chunk")
			if tc.finishFirst {
				send.finish(t)
				require.Eventually(t, func() bool { return queuedCount(first.queue) == len(tc.before)+2 },
					checkpointReceiveTimeout, 10*time.Millisecond)
			}
			got := streamValues(t, receiveCheckpoint(t, first, len(tc.before)+1))
			require.Equal(t, append(append([]string{}, tc.before...), "b"), got)
			cp := restoreCheckpoint(t, first.Checkpoint())
			require.NoError(t, first.Close())

			if !tc.finishFirst {
				send.finish(t)
			}
			require.Equal(t, n+3, sendUnbatched(ctx, t, p, "marker"), "the entries are a[0], b, a[1], marker")

			control := newStringCheckpointConsumer(ctx, t, c,
				CheckpointConsumerOptions{Topic: topic, StartPosition: EarliestCheckpoint()})
			assert.Equal(t, append(append([]string{}, tc.before...), "b", a, "marker"),
				streamValues(t, receiveCheckpoint(t, control, len(tc.before)+3)))

			resumed := newStringCheckpointConsumer(ctx, t, c,
				CheckpointConsumerOptions{Topic: topic, StartPosition: cp})
			assert.Equal(t, []string{"b", a, "marker"}, streamValues(t, receiveCheckpoint(t, resumed, 3)),
				"b is delivered again, and the messages before the chunked one are not")

			// Once the chunked message is received, the checkpoint no longer starts before it.
			last := newStringCheckpointConsumer(ctx, t, c,
				CheckpointConsumerOptions{Topic: topic, StartPosition: restoreCheckpoint(t, resumed.Checkpoint())})
			requireNoCheckpointMessage(t, last, "the checkpoint covers every message")
		})
	}
}

// Chunked messages that overlap one after the other do not hold the checkpoint at the first of them.
func TestCheckpointConsumerResumesInsideOverlappingChunkedMessages(t *testing.T) {
	ctx := testContext(t)
	c, topic, p := startChunkedTopic(ctx, t)
	a, b := strings.Repeat("a", 30), strings.Repeat("b", 30)
	sendUnbatched(ctx, t, p, "m0")
	sendA := startChunkedSend(ctx, t, c, topic, a)
	sendUnbatched(ctx, t, p, "m1")
	sendB := startChunkedSend(ctx, t, c, topic, b)
	sendA.finish(t)
	sendUnbatched(ctx, t, p, "m2")
	sendB.finish(t)
	require.Equal(t, int64(7), sendUnbatched(ctx, t, p, "m3"))

	all := []string{"m0", "m1", a, "m2", b, "m3"}
	cc := newStringCheckpointConsumer(ctx, t, c,
		CheckpointConsumerOptions{Topic: topic, StartPosition: EarliestCheckpoint()})
	for i := range all[:len(all)-1] {
		require.Equal(t, all[i:i+1], streamValues(t, receiveCheckpoint(t, cc, 1)))
		resumed := newStringCheckpointConsumer(ctx, t, c,
			CheckpointConsumerOptions{Topic: topic, StartPosition: restoreCheckpoint(t, cc.Checkpoint())})
		var got []string
		for !slices.Contains(got, "m3") {
			got = append(got, streamValues(t, receiveCheckpoint(t, resumed, 1))...)
		}
		want := all[i+1:]
		if all[i] == "m2" {
			want = append([]string{"m2"}, want...) // it is between the chunks of b
		}
		// m1 is the entry before the first chunk of b, which a reader may receive again.
		assert.Equal(t, without(want, []string{"m1"}), without(got, []string{"m1"}), "after %q", all[i])
		requireNoCheckpointMessage(t, resumed, "nothing else is received")
		require.NoError(t, resumed.Close())
	}
}

// The checkpoint of a chunked message that is not interleaved with another message, and the one of
// the message before it, resume without a message again or a gap.
func TestCheckpointConsumerResumesAroundChunkedMessage(t *testing.T) {
	ctx := testContext(t)
	c, topic, p := startChunkedTopic(ctx, t)
	a := strings.Repeat("a", 30)
	sendUnbatched(ctx, t, p, "before")
	startChunkedSend(ctx, t, c, topic, a).finish(t)
	sendUnbatched(ctx, t, p, "after")

	want := []string{"before", a, "after"}
	cc := newStringCheckpointConsumer(ctx, t, c,
		CheckpointConsumerOptions{Topic: topic, StartPosition: EarliestCheckpoint()})
	for i := range want {
		require.Equal(t, want[i:i+1], streamValues(t, receiveCheckpoint(t, cc, 1)))
		resumed := newStringCheckpointConsumer(ctx, t, c,
			CheckpointConsumerOptions{Topic: topic, StartPosition: restoreCheckpoint(t, cc.Checkpoint())})
		assert.Equal(t, want[i+1:], streamValues(t, receiveCheckpoint(t, resumed, len(want)-i-1)))
		requireNoCheckpointMessage(t, resumed, "nothing else is received")
	}
}

// A reader that starts between the chunks of a message drops the last chunk, and still receives
// what follows: here from a checkpoint that an earlier version of the consumer stored.
func TestCheckpointConsumerReadsOnAfterOrphanedChunk(t *testing.T) {
	ctx := testContext(t)
	c, topic, p := startChunkedTopic(ctx, t)
	send := startChunkedSend(ctx, t, c, topic, strings.Repeat("a", 30))
	id, err := p.Send(ctx, &ProducerMessage[string]{Value: "b"})
	require.NoError(t, err)
	send.finish(t)
	sendUnbatched(ctx, t, p, "marker")

	cc := newStringCheckpointConsumer(ctx, t, c, CheckpointConsumerOptions{
		Topic:         topic,
		StartPosition: newCheckpoint(map[int64]pulsar.MessageID{id.segment(): id.v4ID()}),
	})
	assert.Equal(t, []string{"marker"}, streamValues(t, receiveCheckpoint(t, cc, 1)))
}
