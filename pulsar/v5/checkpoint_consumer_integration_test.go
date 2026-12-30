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
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

// The test keys of end-to-end encryption.
const (
	testPublicKey  = "../crypto/testdata/pub_key_rsa.pem"
	testPrivateKey = "../crypto/testdata/pri_key_rsa.pem"
)

// checkpointReceiveTimeout bounds each receive of the checkpoint consumer tests.
const checkpointReceiveTimeout = 10 * time.Second

// newStringCheckpointConsumer creates a checkpoint consumer of string values that is closed when
// the test ends.
func newStringCheckpointConsumer(ctx context.Context, t *testing.T, c *Client,
	o CheckpointConsumerOptions) *CheckpointConsumer[string] {
	t.Helper()
	cc, err := NewCheckpointConsumer(ctx, c, StringSchema(), o)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

// checkpointMessages returns the messages with the value "<key>-<n>" and the key <key>, for the
// keys key-0 to key-<keys-1> and n from from to to-1: n ascends per key, and the keys are
// interleaved.
func checkpointMessages(keys, from, to int) []*ProducerMessage[string] {
	msgs := make([]*ProducerMessage[string], 0, keys*(to-from))
	for n := from; n < to; n++ {
		for k := range keys {
			key := fmt.Sprintf("key-%d", k)
			msgs = append(msgs, &ProducerMessage[string]{Key: key, Value: fmt.Sprintf("%s-%d", key, n)})
		}
	}
	return msgs
}

// produceCheckpointValues sends the messages of checkpointMessages(keys, from, to) without waiting
// for the broker, then flushes them. It returns the values in send order, and the values published
// to each segment, in the order of the segment. The producer batches the messages by entry bucket,
// so the order of a segment keeps the order of each key, but not the send order across keys.
func produceCheckpointValues(t *testing.T, p *Producer[string], keys, from, to int) ([]string,
	map[int64][]string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	msgs := checkpointMessages(keys, from, to)
	type published struct {
		id    MessageID
		value string
	}
	var (
		mu   sync.Mutex
		errs []error
		pubs []published
	)
	for _, m := range msgs {
		p.SendAsync(ctx, m, func(id MessageID, m *ProducerMessage[string], err error) {
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("sending %q: %w", m.Value, err))
				return
			}
			pubs = append(pubs, published{id, m.Value})
		})
	}
	// Flush returns once the callbacks of the sends issued before it have returned.
	require.NoError(t, p.Flush(ctx))
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, errs, "every send succeeds")
	slices.SortFunc(pubs, func(a, b published) int { return compareV4(a.id.v4ID(), b.id.v4ID()) })
	bySeg := make(map[int64][]string)
	for _, pub := range pubs {
		bySeg[pub.id.segment()] = append(bySeg[pub.id.segment()], pub.value)
	}
	return messageValues(msgs), bySeg
}

// receiveCheckpoint receives n messages from cc, each within checkpointReceiveTimeout, and returns
// them in the order received.
func receiveCheckpoint(t *testing.T, cc *CheckpointConsumer[string], n int) []*Message[string] {
	t.Helper()
	msgs := make([]*Message[string], 0, n)
	for len(msgs) < n {
		ctx, cancel := context.WithTimeout(context.Background(), checkpointReceiveTimeout)
		m, err := cc.Receive(ctx)
		cancel()
		require.NoError(t, err, "received %d of %d messages", len(msgs), n)
		msgs = append(msgs, m)
	}
	return msgs
}

// requireNoCheckpointMessage requires that cc receives no message within 1 s.
func requireNoCheckpointMessage(t *testing.T, cc *CheckpointConsumer[string], msg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	m, err := cc.Receive(ctx)
	if m != nil {
		v, _ := m.Value()
		require.Fail(t, msg, "%q was received", v)
	}
	require.ErrorIs(t, err, context.DeadlineExceeded, msg)
}

// parseCheckpointValue returns the key and the counter of v, a value of checkpointMessages.
func parseCheckpointValue(t *testing.T, v string) (string, int) {
	t.Helper()
	i := strings.LastIndexByte(v, '-')
	require.Positive(t, i, "%q is not <key>-<n>", v)
	n, err := strconv.Atoi(v[i+1:])
	require.NoError(t, err, "%q is not <key>-<n>", v)
	return v[:i], n
}

// requireCheckpointKeyOrder requires that the counters of each key ascend in values, values of
// checkpointMessages in the order received.
func requireCheckpointKeyOrder(t *testing.T, values []string) {
	t.Helper()
	last := make(map[string]int)
	var violations []string
	for _, v := range values {
		key, n := parseCheckpointValue(t, v)
		if prev, ok := last[key]; ok && n <= prev {
			violations = append(violations, fmt.Sprintf("%s after %s-%d", v, key, prev))
		}
		last[key] = n
	}
	require.Empty(t, violations, "the counters of each key ascend")
}

// without returns the values of all that are not in some, in order.
func without(all, some []string) []string {
	drop := make(map[string]bool, len(some))
	for _, v := range some {
		drop[v] = true
	}
	var rest []string
	for _, v := range all {
		if !drop[v] {
			rest = append(rest, v)
		}
	}
	return rest
}

// restoreCheckpoint returns cp after a round trip through its bytes, as through an application's
// store.
func restoreCheckpoint(t *testing.T, cp Checkpoint) Checkpoint {
	t.Helper()
	restored, err := ParseCheckpoint(cp.Bytes())
	require.NoError(t, err)
	return restored
}

// checkpointSegmentIDs returns the ids of the segments of the target that cc applied last, in
// ascending order.
func checkpointSegmentIDs[T any](cc *CheckpointConsumer[T]) []int64 {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return slices.Sorted(maps.Keys(cc.segs))
}

func TestCheckpointConsumerEarliestAndLatest(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "checkpoint-start")
	createScalableTopic(t, topic, 2)
	pinSegments(t, c, topic)
	p := newStringProducer(ctx, t, c, topic)
	first, bySeg := produceCheckpointValues(t, p, 5, 0, 2)
	require.Len(t, bySeg, 2, "the keys cover both segments")

	earliest := newStringCheckpointConsumer(ctx, t, c,
		CheckpointConsumerOptions{Topic: topic, StartPosition: EarliestCheckpoint()})
	assert.Equal(t, topic, earliest.Topic())
	assert.Regexp(t, `^v5-checkpoint-[a-z2-7]{8}$`, earliest.Name(), "the generated name")
	got := streamValues(t, receiveCheckpoint(t, earliest, len(first)))
	assert.ElementsMatch(t, first, got, "the earliest consumer receives every message")
	requireCheckpointKeyOrder(t, got)

	latest := newStringCheckpointConsumer(ctx, t, c, CheckpointConsumerOptions{Topic: topic})
	requireNoCheckpointMessage(t, latest, "the latest consumer receives no message published before it")

	second, _ := produceCheckpointValues(t, p, 5, 2, 4)
	for _, cc := range []*CheckpointConsumer[string]{latest, earliest} {
		got := streamValues(t, receiveCheckpoint(t, cc, len(second)))
		assert.ElementsMatch(t, second, got, "%s receives the new messages", cc.Name())
		requireCheckpointKeyOrder(t, got)
		requireNoCheckpointMessage(t, cc, cc.Name()+" receives nothing else")
	}
}

// TestCheckpointConsumerRestoresUnbatchedJavaPosition resumes from the position of a message that is
// not in a batch, as Java writes it, without a batch index, and as Go does.
func TestCheckpointConsumerRestoresUnbatchedJavaPosition(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "checkpoint-unbatched")
	createScalableTopic(t, topic, 1)
	p := newStringProducer(ctx, t, c, topic)
	for _, v := range []string{"a", "b", "c"} {
		_, err := p.Send(ctx, &ProducerMessage[string]{Key: "key", Value: v})
		require.NoError(t, err)
	}

	first := newStringCheckpointConsumer(ctx, t, c,
		CheckpointConsumerOptions{Topic: topic, StartPosition: EarliestCheckpoint()})
	receiveCheckpoint(t, first, 2)
	positions := first.Checkpoint().positions
	require.Len(t, positions, 1)
	for seg, id := range positions {
		for name, index := range map[string]*int32{"java": nil, "go": proto.Int32(0)} {
			t.Run(name, func(t *testing.T) {
				position, err := proto.Marshal(&pb.MessageIdData{
					LedgerId:   proto.Uint64(uint64(id.LedgerID())),
					EntryId:    proto.Uint64(uint64(id.EntryID())),
					BatchIndex: index,
				})
				require.NoError(t, err)
				b := binary.BigEndian.AppendUint32([]byte{checkpointTypeRegular}, 1)
				b = binary.BigEndian.AppendUint64(b, uint64(seg))
				cp, err := ParseCheckpoint(appendBlock(b, position))
				require.NoError(t, err)

				resumed := newStringCheckpointConsumer(ctx, t, c,
					CheckpointConsumerOptions{Topic: topic, StartPosition: cp})
				got := streamValues(t, receiveCheckpoint(t, resumed, 1))
				assert.Equal(t, []string{"c"}, got, "the message after the checkpoint is received")
			})
		}
	}
}

func TestCheckpointConsumerRestoreAcrossSplit(t *testing.T) {
	testCheckpointRestoreAcross(t, "checkpoint-restore-split", 1, func(topic string, active []int64) {
		splitSegment(t, topic, active[0])
	})
}

func TestCheckpointConsumerRestoreAcrossMerge(t *testing.T) {
	testCheckpointRestoreAcross(t, "checkpoint-restore-merge", 2, func(topic string, active []int64) {
		mergeSegments(t, topic, active[0], active[1])
	})
}

// testCheckpointRestoreAcross restores a checkpoint consumer across a change of the layout of a
// topic of segments segments, which change makes given the active segments, sorted by hash range.
// A consumer reads half of the messages published before the change; one restored from its
// checkpoint reads the other half and those published after the change, with the order of each
// key kept; one restored from the checkpoint of the second reads only what is published after it.
func testCheckpointRestoreAcross(t *testing.T, prefix string, segments int,
	change func(topic string, active []int64)) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, prefix)
	createScalableTopic(t, topic, segments)
	pinSegments(t, c, topic)
	parents := activeSegmentIDs(t, topic)
	require.Len(t, parents, segments)
	p := newStringProducer(ctx, t, c, topic)
	pre, bySeg := produceCheckpointValues(t, p, 4, 0, 5)
	require.Len(t, bySeg, segments, "the keys cover every segment")

	a := newStringCheckpointConsumer(ctx, t, c,
		CheckpointConsumerOptions{Topic: topic, StartPosition: EarliestCheckpoint()})
	gotA := streamValues(t, receiveCheckpoint(t, a, len(pre)/2))
	if segments == 1 {
		require.Equal(t, bySeg[parents[0]][:len(pre)/2], gotA, "a single segment is read in its order")
	}
	cp := a.Checkpoint().Bytes()
	require.NoError(t, a.Close())

	change(topic, parents)
	post, _ := produceCheckpointValues(t, p, 4, 5, 10)

	start, err := ParseCheckpoint(cp)
	require.NoError(t, err)
	b := newStringCheckpointConsumer(ctx, t, c, CheckpointConsumerOptions{Topic: topic, StartPosition: start})
	want := append(without(pre, gotA), post...)
	gotB := streamValues(t, receiveCheckpoint(t, b, len(want)))
	assert.ElementsMatch(t, want, gotB, "the messages after the checkpoint are received, once")
	// The counters published after the change are higher than those published before: ascending
	// counters also put every message published before the change ahead of those of its key
	// published after.
	requireCheckpointKeyOrder(t, gotB)
	requireNoCheckpointMessage(t, b, "nothing else is received")

	restored := restoreCheckpoint(t, b.Checkpoint())
	cc := newStringCheckpointConsumer(ctx, t, c, CheckpointConsumerOptions{Topic: topic, StartPosition: restored})
	requireNoCheckpointMessage(t, cc, "the checkpoint covers every message")
	_, err = p.Send(ctx, &ProducerMessage[string]{Key: "key-0", Value: "key-0-10"})
	require.NoError(t, err)
	m := receiveCheckpoint(t, cc, 1)[0]
	v, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, "key-0-10", v, "the new message is received")
	requireNoCheckpointMessage(t, cc, "only the new message is received")
}

func TestCheckpointConsumerFollowsLiveSplit(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "checkpoint-live-split")
	createScalableTopic(t, topic, 2)
	pinSegments(t, c, topic)
	before := activeSegmentIDs(t, topic)
	// The consumer buffers few messages ahead of the application, which receives only once every
	// message is sent: the split segment still has messages to deliver when its children get their
	// first ones, which must wait for them.
	cc := newStringCheckpointConsumer(ctx, t, c, CheckpointConsumerOptions{Topic: topic, ReceiverQueueSize: 10})
	msgs := checkpointMessages(8, 0, 25)

	// The producer sends one message at a time. Half-way through, it reports the segment that got
	// the most messages, which is split while it goes on sending; it waits for the split before the
	// last quarter, so that the children get messages however long the split takes.
	p := newStringProducer(ctx, t, c, topic)
	busiest := make(chan int64, 1)
	split := make(chan struct{})
	sent := make(chan error, 1)
	go func() {
		counts := make(map[int64]int)
		for n, m := range msgs {
			if n == len(msgs)*3/4 {
				select {
				case <-split:
				case <-ctx.Done():
					sent <- ctx.Err()
					return
				}
			}
			id, err := p.Send(ctx, m)
			if err != nil {
				sent <- fmt.Errorf("sending %q: %w", m.Value, err)
				return
			}
			counts[id.segment()]++
			if n+1 == len(msgs)/2 {
				busiest <- slices.MaxFunc(slices.Collect(maps.Keys(counts)),
					func(a, b int64) int { return counts[a] - counts[b] })
			}
		}
		sent <- nil
	}()
	var parent int64
	select {
	case parent = <-busiest:
	case err := <-sent:
		require.FailNow(t, "the producer stopped before half of the messages", "%v", err)
	case <-ctx.Done():
		require.FailNow(t, "half of the messages were not sent")
	}
	splitSegment(t, topic, parent)
	close(split)
	select {
	case err := <-sent:
		require.NoError(t, err, "no send fails across the split")
	case <-ctx.Done():
		require.FailNow(t, "the messages were not all sent")
	}

	got := make([]string, 0, len(msgs))
	segments := make(map[int64]bool)
	for len(got) < len(msgs) {
		rctx, cancel := context.WithTimeout(context.Background(), checkpointReceiveTimeout)
		batch, err := cc.ReceiveBatch(rctx, len(msgs)-len(got))
		cancel()
		require.NoError(t, err, "received %d of %d messages", len(got), len(msgs))
		got = append(got, streamValues(t, batch)...)
		for _, m := range batch {
			segments[m.ID().segment()] = true
		}
	}
	assert.ElementsMatch(t, messageValues(msgs), got, "every message is received once")
	requireCheckpointKeyOrder(t, got)
	requireNoCheckpointMessage(t, cc, "no message is received twice")
	children := slices.DeleteFunc(activeSegmentIDs(t, topic), func(id int64) bool { return slices.Contains(before, id) })
	require.Len(t, children, 2, "the split created two segments")
	assert.True(t, segments[parent], "messages come from the split segment")
	assert.True(t, segments[children[0]] || segments[children[1]],
		"messages come from the children of the split segment: %v", segments)
}

func TestCheckpointConsumerGroupShares(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "checkpoint-group")
	createScalableTopic(t, topic, 2)
	pinSegments(t, c, topic)
	segs := slices.Sorted(slices.Values(activeSegmentIDs(t, topic)))
	opts := CheckpointConsumerOptions{Topic: topic, ConsumerGroup: "g", StartPosition: EarliestCheckpoint()}
	member1 := newStringCheckpointConsumer(ctx, t, c, opts)
	member2 := newStringCheckpointConsumer(ctx, t, c, opts)
	members := []*CheckpointConsumer[string]{member1, member2}
	// With as many members as segments, the controller gives each member a segment of its own.
	require.Eventually(t, func() bool {
		one, two := checkpointSegmentIDs(member1), checkpointSegmentIDs(member2)
		return len(one) == 1 && len(two) == 1 && slices.Equal(slices.Sorted(slices.Values(append(one, two...))), segs)
	}, 10*time.Second, 10*time.Millisecond, "each member reads one of the segments %v", segs)

	p := newStringProducer(ctx, t, c, topic)
	first, bySeg := produceCheckpointValues(t, p, 10, 0, 4)
	require.Len(t, bySeg, 2, "the keys cover both segments")
	var together []string
	for _, m := range members {
		seg := checkpointSegmentIDs(m)[0]
		msgs := receiveCheckpoint(t, m, len(bySeg[seg]))
		for _, msg := range msgs {
			assert.Equal(t, seg, msg.ID().segment(), "%s receives the messages of its segment only", m.Name())
		}
		got := streamValues(t, msgs)
		assert.ElementsMatch(t, bySeg[seg], got, "%s receives every message of segment %d", m.Name(), seg)
		requireCheckpointKeyOrder(t, got)
		requireNoCheckpointMessage(t, m, m.Name()+" receives nothing else")
		together = append(together, got...)
	}
	assert.ElementsMatch(t, first, together, "the members receive every message once")

	// Closing member 1 unsubscribes it from the controller, which gives its segment to member 2 at
	// once. The group keeps no position: member 2 reads the segment it gained from the earliest
	// message, including those that member 1 received.
	gained := checkpointSegmentIDs(member1)[0]
	require.NoError(t, member1.Close())
	require.Eventually(t, func() bool { return slices.Equal(checkpointSegmentIDs(member2), segs) },
		10*time.Second, 10*time.Millisecond, "member 2 reads both segments once member 1 leaves")
	second, _ := produceCheckpointValues(t, p, 10, 4, 5)
	want := append(slices.Clone(bySeg[gained]), second...)
	got := streamValues(t, receiveCheckpoint(t, member2, len(want)))
	assert.ElementsMatch(t, want, got, "member 2 receives the gained segment from the earliest message, and the new ones")
	requireCheckpointKeyOrder(t, got)
	requireNoCheckpointMessage(t, member2, "member 2 receives nothing else")
}

// TestCheckpointConsumerGroupLatestReadsNewSegments covers a member of a consumer group that starts
// at the latest position: it skips the messages published before it was created, and reads the
// segments that a split creates afterwards from their first message, even once the producer has
// published to them before the member attaches them.
func TestCheckpointConsumerGroupLatestReadsNewSegments(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "checkpoint-group-latest")
	createScalableTopic(t, topic, 1)
	pinSegments(t, c, topic)
	segs := activeSegmentIDs(t, topic)
	require.Len(t, segs, 1)
	parent := segs[0]
	p := newStringProducer(ctx, t, c, topic)
	produceCheckpointValues(t, p, 5, 0, 1)

	member := newStringCheckpointConsumer(ctx, t, c, CheckpointConsumerOptions{Topic: topic, ConsumerGroup: "g"})
	require.Eventually(t, func() bool { return member.Checkpoint().positions[parent] != nil },
		10*time.Second, 10*time.Millisecond, "the member starts reading segment %d", parent)
	onParent, _ := produceCheckpointValues(t, p, 5, 1, 2)
	// The member attaches the children of the split as soon as the controller assigns them, which
	// is usually before the producer publishes to them. Holding its lock, which applying an
	// assignment takes, until the messages are in the children has the assignment reach the member
	// late, as it may when the member is slow.
	var after []string
	var bySeg map[int64][]string
	func() {
		member.mu.Lock()
		defer member.mu.Unlock()
		splitSegment(t, topic, parent)
		after, bySeg = produceCheckpointValues(t, p, 10, 2, 7)
		require.Equal(t, []int64{parent}, slices.Sorted(maps.Keys(member.segs)),
			"the member has not attached the children while its lock is held")
	}()
	children := slices.DeleteFunc(activeSegmentIDs(t, topic), func(id int64) bool { return id == parent })
	require.Len(t, children, 2, "the split created two segments")
	require.Positive(t, len(bySeg[children[0]])+len(bySeg[children[1]]),
		"messages are published to the children of the split segment: %v", bySeg)

	want := append(slices.Clone(onParent), after...)
	got := streamValues(t, receiveCheckpoint(t, member, len(want)))
	assert.ElementsMatch(t, want, got, "the member receives every message published after it was created once")
	requireNoCheckpointMessage(t, member, "the member receives nothing else")
}

func TestCheckpointConsumerDecrypts(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := newTopicName(t, "checkpoint-decrypt")
	createScalableTopic(t, topic, 2)
	pinSegments(t, c, topic)
	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{
		Topic: topic,
		Encryption: &ProducerEncryptionInfo{
			KeyReader: NewFileKeyReader(testPublicKey, ""),
			Keys:      []string{"checkpoint"},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	want, bySeg := produceCheckpointValues(t, p, 5, 0, 2)
	require.Len(t, bySeg, 2, "the keys cover both segments")

	cc := newStringCheckpointConsumer(ctx, t, c, CheckpointConsumerOptions{
		Topic:         topic,
		StartPosition: EarliestCheckpoint(),
		Decryption:    &MessageDecryptionInfo{KeyReader: NewFileKeyReader(testPublicKey, testPrivateKey)},
	})
	got := streamValues(t, receiveCheckpoint(t, cc, len(want)))
	assert.ElementsMatch(t, want, got, "the payloads are decrypted")
	requireCheckpointKeyOrder(t, got)
	requireNoCheckpointMessage(t, cc, "nothing else is received")

	// A consumer without the private key, which consumes what it fails to decrypt, receives the
	// payloads as the producer encrypted them.
	raw := newStringCheckpointConsumer(ctx, t, c, CheckpointConsumerOptions{
		Topic:         topic,
		StartPosition: EarliestCheckpoint(),
		Decryption: &MessageDecryptionInfo{
			KeyReader:                   NewFileKeyReader(testPublicKey, ""),
			ConsumerCryptoFailureAction: ConsumerCryptoFailureActionConsume,
		},
	})
	for _, m := range receiveCheckpoint(t, raw, len(want)) {
		assert.NotContains(t, want, string(m.Payload()), "the payload is encrypted")
		if enc := m.v4.GetEncryptionContext(); assert.NotNil(t, enc, "the message is encrypted") {
			assert.Contains(t, enc.Keys, "checkpoint", "the data key is encrypted with the producer's key")
		}
	}
}

func TestCheckpointConsumerReadsLegacyTopic(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := fmt.Sprintf("persistent://%s/checkpoint-legacy-%d", testNamespace, time.Now().UnixNano())
	createPartitionedTopic(t, topic, 2)
	pinSegments(t, c, topic)
	p := newStringProducer(ctx, t, c, topic)
	first, byPartition := produceCheckpointValues(t, p, 5, 0, 2)
	require.Len(t, byPartition, 2, "the keys cover both partitions")

	a := newStringCheckpointConsumer(ctx, t, c,
		CheckpointConsumerOptions{Topic: topic, StartPosition: EarliestCheckpoint()})
	got := streamValues(t, receiveCheckpoint(t, a, len(first)))
	assert.ElementsMatch(t, first, got, "every message of the partitions is received")
	requireCheckpointKeyOrder(t, got)

	b := newStringCheckpointConsumer(ctx, t, c,
		CheckpointConsumerOptions{Topic: topic, StartPosition: restoreCheckpoint(t, a.Checkpoint())})
	requireNoCheckpointMessage(t, b, "the checkpoint covers every message published before it")
	second, _ := produceCheckpointValues(t, p, 5, 2, 4)
	got = streamValues(t, receiveCheckpoint(t, b, len(second)))
	assert.ElementsMatch(t, second, got, "the messages published after the checkpoint are received")
	requireCheckpointKeyOrder(t, got)
	requireNoCheckpointMessage(t, b, "nothing else is received")
}
