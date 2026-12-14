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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

func TestNewProducerValidatesOptions(t *testing.T) {
	// Nothing listens on this address, so a check made after network I/O fails differently.
	c, err := NewClient(ClientOptions{URL: "pulsar://127.0.0.1:1", Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const topic = "topic://public/default/validate"
	tests := []struct {
		name   string
		schema *Schema[string]
		opts   ProducerOptions
	}{
		{name: "empty topic", schema: StringSchema(), opts: ProducerOptions{}},
		{name: "nil schema", opts: ProducerOptions{Topic: topic}},
		{name: "chunking with batching", schema: StringSchema(), opts: ProducerOptions{Topic: topic, EnableChunking: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := NewProducer(ctx, c, tt.schema, tt.opts)
			assert.Nil(t, p)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
		})
	}
}

func TestSegmentProducerOptionsMapsUserOptions(t *testing.T) {
	schema := StringSchema().v4Schema()
	o := ProducerOptions{
		Topic:                   "topic://public/default/t",
		Name:                    "p",
		SendTimeout:             5 * time.Second,
		DisableBlockIfQueueFull: true,
		BatchingMaxPublishDelay: 7 * time.Millisecond,
		BatchingMaxMessages:     11,
		BatchingMaxSize:         13,
		CompressionType:         pulsar.LZ4,
		CompressionLevel:        pulsar.Better,
		ChunkMaxMessageSize:     17,
	}
	seg := segment{id: 3, attachTopic: "segment://public/default/t/0000-ffff-3"}

	v, _ := segmentProducerOptions(o, schema, seg)
	assert.Equal(t, seg.attachTopic, v.Topic)
	assert.Equal(t, "p-seg-3", v.Name)
	assert.Same(t, schema, v.Schema)
	assert.Equal(t, time.Duration(-1), v.SendTimeout, "V5 times sends out itself")
	assert.True(t, v.DisableBlockIfQueueFull)
	assert.False(t, v.DisableBatching)
	assert.Equal(t, 7*time.Millisecond, v.BatchingMaxPublishDelay)
	assert.Equal(t, uint(11), v.BatchingMaxMessages)
	assert.Equal(t, uint(13), v.BatchingMaxSize)
	assert.Equal(t, pulsar.LZ4, v.CompressionType)
	assert.Equal(t, pulsar.Better, v.CompressionLevel)
	assert.Equal(t, uint(17), v.ChunkMaxMessageSize)
	assert.Nil(t, v.Encryption)
	assert.Nil(t, v.Properties)

	o.Name, o.DisableBatching, o.EnableChunking = "", true, true
	v, _ = segmentProducerOptions(o, schema, seg)
	assert.Empty(t, v.Name, "no name is generated when the user sets none")
	assert.True(t, v.DisableBatching)
	assert.True(t, v.EnableChunking)
}

func TestSegmentProducerOptionsCopiesSharedState(t *testing.T) {
	enc := &ProducerEncryptionInfo{
		Keys:                        []string{"k"},
		ProducerCryptoFailureAction: crypto.ProducerCryptoFailureActionSend,
	}
	props := map[string]string{"app": "x"}
	o := ProducerOptions{Topic: "topic://public/default/t", Encryption: enc, Properties: props}
	regular := segment{id: 1, attachTopic: "segment://public/default/t/0000-7fff-1"}
	legacy := segment{id: 2, attachTopic: "persistent://public/default/t-partition-0", legacy: true}

	a, _ := segmentProducerOptions(o, nil, regular)
	b, _ := segmentProducerOptions(o, nil, legacy)

	// v4 writes the MessageCrypto it creates through the options, so each segment needs its own
	// copy of the encryption settings.
	require.NotNil(t, a.Encryption)
	require.NotNil(t, b.Encryption)
	assert.NotSame(t, enc, a.Encryption)
	assert.NotSame(t, a.Encryption, b.Encryption)
	assert.Equal(t, *enc, *a.Encryption)
	assert.True(t, a.DisableBatching, "encryption turns batching off")
	assert.True(t, b.DisableBatching, "encryption turns batching off")

	// Only legacy segments are marked as V5-managed, and the user's map is never changed.
	assert.Equal(t, map[string]string{"app": "x"}, a.Properties)
	assert.Equal(t, map[string]string{"app": "x", "__pulsar.v5.managed": "true"}, b.Properties)
	assert.Equal(t, map[string]string{"app": "x"}, props)
	a.Properties["app"] = "changed"
	assert.Equal(t, "x", props["app"], "each segment gets its own copy of the properties")

	o.Properties = nil
	c, _ := segmentProducerOptions(o, nil, legacy)
	assert.Equal(t, map[string]string{"__pulsar.v5.managed": "true"}, c.Properties)
}

func TestSegmentProducerOptions(t *testing.T) {
	splits := []uint32{10, 20}
	regular := segment{id: 3, attachTopic: "segment://public/default/t/0000-7fff-3", bucketSplits: splits}
	legacy := segment{id: 0, attachTopic: "persistent://public/default/t-partition-0", legacy: true}
	enc := &ProducerEncryptionInfo{Keys: []string{"k"}}

	tests := []struct {
		name          string
		o             ProducerOptions
		seg           segment
		wantName      string
		wantProps     map[string]string
		wantBatchOff  bool
		wantSplits    []uint32
		wantAccess    pb.ProducerAccessMode
		wantInitialID *int64
	}{
		{name: "legacy segment", seg: legacy,
			wantProps: map[string]string{"__pulsar.v5.managed": "true"}},
		{name: "named", o: ProducerOptions{Name: "p"}, seg: regular, wantName: "p-seg-3", wantSplits: splits},
		{name: "unnamed", seg: regular, wantSplits: splits},
		{name: "encryption", o: ProducerOptions{Encryption: enc}, seg: regular, wantBatchOff: true},
		{name: "batching disabled", o: ProducerOptions{DisableBatching: true}, seg: regular, wantBatchOff: true},
		{name: "fencing", o: ProducerOptions{AccessMode: ProducerAccessModeExclusiveWithFencing}, seg: regular,
			wantSplits: splits, wantAccess: pb.ProducerAccessMode_ExclusiveWithFencing},
		{name: "exclusive", o: ProducerOptions{AccessMode: ProducerAccessModeExclusive}, seg: regular,
			wantSplits: splits, wantAccess: pb.ProducerAccessMode_Exclusive},
		{name: "wait for exclusive", o: ProducerOptions{AccessMode: ProducerAccessModeWaitForExclusive}, seg: regular,
			wantSplits: splits, wantAccess: pb.ProducerAccessMode_WaitForExclusive},
		{name: "initial sequence id", o: ProducerOptions{InitialSequenceID: ptr(int64(100))}, seg: regular,
			wantSplits: splits, wantInitialID: ptr(int64(100))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, segOpts := segmentProducerOptions(tt.o, nil, tt.seg)
			assert.Equal(t, tt.seg.attachTopic, v.Topic)
			assert.Equal(t, tt.wantName, v.Name)
			assert.Equal(t, tt.wantProps, v.Properties)
			assert.Equal(t, tt.wantBatchOff, v.DisableBatching)
			assert.Equal(t, time.Duration(-1), v.SendTimeout)
			assert.Equal(t, tt.wantSplits, segOpts.EntryBucketSplits)
			assert.Equal(t, tt.wantAccess, segOpts.AccessMode)
			assert.Equal(t, tt.wantInitialID, segOpts.InitialSequenceID)
			assert.True(t, segOpts.MemoryAdmittedUpstream)
		})
	}
}

func ptr[T any](v T) *T { return &v }

func TestCompressionConstantsMatchV4(t *testing.T) {
	assert.Equal(t, pulsar.NoCompression, NoCompression)
	assert.Equal(t, pulsar.LZ4, LZ4)
	assert.Equal(t, pulsar.ZLib, ZLib)
	assert.Equal(t, pulsar.ZSTD, ZSTD)
	assert.Equal(t, pulsar.SNAPPY, SNAPPY)
	assert.Equal(t, pulsar.Default, Default)
	assert.Equal(t, pulsar.Faster, Faster)
	assert.Equal(t, pulsar.Better, Better)
}

func TestToV4Message(t *testing.T) {
	seq := int64(42)
	now := time.Now()
	m := &ProducerMessage[string]{
		Value:               "v",
		Key:                 "k",
		Properties:          map[string]string{"a": "b"},
		EventTime:           now,
		SequenceID:          &seq,
		DeliverAfter:        time.Second,
		DeliverAt:           now.Add(time.Minute),
		ReplicationClusters: []string{"c1"},
	}
	v, err := toV4Message(StringSchema(), m)
	require.NoError(t, err)
	assert.Equal(t, &pulsar.ProducerMessage{
		Payload:             []byte("v"),
		Key:                 "k",
		Properties:          map[string]string{"a": "b"},
		EventTime:           now,
		SequenceID:          &seq,
		DeliverAfter:        time.Second,
		DeliverAt:           now.Add(time.Minute),
		ReplicationClusters: []string{"c1"},
	}, v)

	boom := errors.New("boom")
	failing := &Schema[string]{
		v4:    pulsar.NewStringSchema(nil),
		encFn: func(string) ([]byte, error) { return nil, boom },
	}
	_, err = toV4Message(failing, m)
	assert.ErrorIs(t, err, ErrInvalidConfiguration)
	assert.ErrorIs(t, err, boom)
}

func TestToV4MessageKeepsBase64EncodedKeyFlag(t *testing.T) {
	plain, err := toV4Message(StringSchema(), &ProducerMessage[string]{Value: "v", Key: "AQID"})
	require.NoError(t, err)
	flagged, err := toV4Message(StringSchema(),
		&ProducerMessage[string]{Value: "v", Key: "AQID", keyBase64Encoded: true})
	require.NoError(t, err)

	want := &pulsar.ProducerMessage{Payload: []byte("v"), Key: "AQID"}
	assert.Equal(t, want, plain)
	v5bridge.SetKeyBase64Encoded(want)
	assert.Equal(t, want, flagged, "the v4 message carries the flag")
	assert.NotEqual(t, plain, flagged)
}

func TestToV4MessageCopiesCallerState(t *testing.T) {
	seq := int64(42)
	props := map[string]string{"a": "b"}
	clusters := []string{"c1"}
	m := &ProducerMessage[string]{Value: "v", Properties: props, SequenceID: &seq, ReplicationClusters: clusters}
	v, err := toV4Message(StringSchema(), m)
	require.NoError(t, err)

	// v4 reads these fields on its own goroutine after SendAsync returns, so the caller may
	// reuse them for its next message without changing this one.
	props["a"] = "changed"
	props["added"] = "x"
	seq = 7
	clusters[0] = "changed"
	assert.Equal(t, map[string]string{"a": "b"}, v.Properties)
	require.NotNil(t, v.SequenceID)
	assert.Equal(t, int64(42), *v.SequenceID)
	assert.Equal(t, []string{"c1"}, v.ReplicationClusters)

	// Unset stays unset: v4 batches only messages whose ReplicationClusters is nil.
	v, err = toV4Message(StringSchema(), &ProducerMessage[string]{Value: "v"})
	require.NoError(t, err)
	assert.Nil(t, v.Properties)
	assert.Nil(t, v.SequenceID)
	assert.Nil(t, v.ReplicationClusters)
}

// newFakeProducer returns a producer of string values on a one-segment layout, whose segment
// producers are the fakes of fs. Its client and DAG watch are never connected.
func newFakeProducer(t *testing.T, fs *fakeSenders, operationTimeout time.Duration) *Producer[string] {
	t.Helper()
	return newFakeProducerOf(t, fs, StringSchema(), operationTimeout)
}

// newFakeProducerOf is newFakeProducer for values of type T, encoded with s.
func newFakeProducerOf[T any](t *testing.T, fs *fakeSenders, s *Schema[T],
	operationTimeout time.Duration) *Producer[T] {
	t.Helper()
	return newFakeProducerWith(t, fs, s, operationTimeout, ProducerOptions{})
}

// newFakeProducerWith is newFakeProducerOf for a producer with options o.
func newFakeProducerWith[T any](t *testing.T, fs *fakeSenders, s *Schema[T],
	operationTimeout time.Duration, o ProducerOptions) *Producer[T] {
	t.Helper()
	nop := log.DefaultNopLogger()
	c := &Client{
		internals: &v5bridge.ClientInternals{
			MemLimit:         internal.NewMemoryLimitController(1<<30, 0),
			OperationTimeout: operationTimeout,
			Logger:           nop,
		},
		children: make(map[child]struct{}),
	}
	p := &Producer[T]{client: c, schema: s, opts: o, initialSequenceID: -1, log: nop}
	p.dispatch = newDispatcher(&p.router, fs.create, producerDispatcherConfig(p.opts, operationTimeout, nop))
	p.watch = newDagWatch(dagWatchDeps{logger: nop}, "topic://public/default/t", true, p.dispatch.applyLayout)
	p.dispatch.applyLayout(dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	require.NoError(t, c.addChild(p))
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// TestProducerSendCopiesBytesValue covers a []byte value that the caller reuses once Send has
// returned because its ctx ended, while a segment producer still has the message: the message
// keeps the bytes it was sent with.
func TestProducerSendCopiesBytesValue(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true }
	p := newFakeProducerOf(t, fs, BytesSchema(), time.Second)

	buf := []byte("original")
	ctx, cancel := context.WithCancel(context.Background())
	sent := make(chan error, 1)
	go func() {
		_, err := p.Send(ctx, &ProducerMessage[[]byte]{Value: buf})
		sent <- err
	}()
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		5*time.Second, time.Millisecond, "the segment producer has the message")
	cancel()
	require.ErrorIs(t, <-sent, context.Canceled)

	copy(buf, "reused!!") // the caller may reuse the buffer once Send has returned
	assert.Equal(t, []string{"original"}, fs.get(1).heldPayloads(),
		"the message that the segment producer has keeps the bytes it was sent with")
	fs.get(1).completeHeld()
}

func TestProducerSendFlushesItsSegment(t *testing.T) {
	fs := newFakeSenders()
	p := newFakeProducer(t, fs, time.Second)

	_, err := p.Send(context.Background(), &ProducerMessage[string]{Value: "v"})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return fs.get(1).flushCount() == 1 }, 5*time.Second, time.Millisecond,
		"Send flushes the segment producer instead of waiting for the batch")
	assert.Equal(t, int64(0), p.LastSequenceID())
}

// TestProducerLastSequenceIDSurvivesSplit covers LastSequenceID once a split has dropped the only
// segment producer, which published every message so far: it keeps its value, before any send
// reaches a successor, whose producer starts its sequence again, and after.
func TestProducerLastSequenceIDSurvivesSplit(t *testing.T) {
	fs := newFakeSenders()
	p := newFakeProducer(t, fs, time.Second)
	ctx := context.Background()

	for i := range 3 {
		_, err := p.Send(ctx, &ProducerMessage[string]{Key: "k", Value: fmt.Sprintf("v%d", i)})
		require.NoError(t, err)
	}
	require.Equal(t, int64(2), p.LastSequenceID())

	p.dispatch.applyLayout(dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff)))
	assert.Equal(t, int64(2), p.LastSequenceID(), "the split dropped the producer of the old segment")
	require.Eventually(t, func() bool { return fs.get(1).isClosed() }, 5*time.Second, time.Millisecond)
	assert.Equal(t, int64(2), p.LastSequenceID(), "the producer of the old segment is closed")

	_, err := p.Send(ctx, &ProducerMessage[string]{Key: "k", Value: "v3"})
	require.NoError(t, err)
	assert.Equal(t, int64(2), p.LastSequenceID(), "a successor's lower sequence id does not lower it")
}

func TestProducerCloseReturnsFlushErrors(t *testing.T) {
	boom := errors.New("boom")
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.flushErr = boom }
	p := newFakeProducer(t, fs, time.Second)

	_, err := p.Send(context.Background(), &ProducerMessage[string]{Value: "v"})
	require.NoError(t, err)
	assert.ErrorIs(t, p.Close(), boom)
	assert.ErrorIs(t, p.Close(), boom, "a second Close returns the same outcome")
	assert.True(t, fs.get(1).isClosed())
	_, err = p.Send(context.Background(), &ProducerMessage[string]{Value: "v"})
	assert.ErrorIs(t, err, ErrAlreadyClosed)
}

func TestProducerCloseGivesUpOnPendingSends(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true } // never acknowledged
	p := newFakeProducer(t, fs, 20*time.Millisecond)

	done := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage[string]{Value: "v"},
		func(_ MessageID, _ *ProducerMessage[string], err error) { done <- err })
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		5*time.Second, time.Millisecond)

	assert.ErrorIs(t, p.Close(), ErrTimeout, "Close waits for the pending sends for the operation timeout")
	select {
	case err := <-done:
		assert.ErrorIs(t, err, ErrAlreadyClosed)
	default:
		require.FailNow(t, "Close returned before the pending send got its callback")
	}
}

// TestProducerFlushAndCloseReportCtxEndWhileSegmentHoldsTimedOutSend covers a send that timed out
// while the producer of its segment still holds it: Flush, whose ctx ends before that producer
// flushes, returns ctx's error, and Close reports that it timed out.
func TestProducerFlushAndCloseReportCtxEndWhileSegmentHoldsTimedOutSend(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold, f.flushWaitsForHeld = true, true } // never acknowledged
	p := newFakeProducerWith(t, fs, StringSchema(), 50*time.Millisecond,
		ProducerOptions{SendTimeout: 100 * time.Millisecond})

	done := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage[string]{Value: "v"},
		func(_ MessageID, _ *ProducerMessage[string], err error) { done <- err })
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		5*time.Second, time.Millisecond)
	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrTimeout)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the send did not time out")
	}
	require.Equal(t, 1, fs.get(1).heldCount(), "the producer of the segment still holds the send")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	assert.ErrorIs(t, p.Flush(ctx), context.DeadlineExceeded)
	err := p.Close()
	assert.ErrorIs(t, err, ErrTimeout, "Close did not complete within the operation timeout")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestProducerCloseReturnsWhenSegmentCloseHangs(t *testing.T) {
	hang := make(chan struct{})
	defer close(hang)
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold, f.closeGate = true, hang } // never acknowledged nor closed
	p := newFakeProducer(t, fs, 30*time.Millisecond)

	done := make(chan error, 1)
	p.SendAsync(context.Background(), &ProducerMessage[string]{Value: "v"},
		func(_ MessageID, _ *ProducerMessage[string], err error) { done <- err })
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		5*time.Second, time.Millisecond)

	start := time.Now()
	assert.ErrorIs(t, p.Close(), ErrTimeout)
	assert.Less(t, time.Since(start), time.Second, "Close does not wait for a segment producer that does not close")
	select {
	case err := <-done:
		assert.ErrorIs(t, err, ErrAlreadyClosed)
	default:
		require.FailNow(t, "Close returned before the pending send got its callback")
	}
}

func TestProducerSegmentOptionsUseTheGivenAccessMode(t *testing.T) {
	o := ProducerOptions{AccessMode: ProducerAccessModeExclusiveWithFencing}
	p := &Producer[string]{schema: StringSchema(), opts: o}
	seg := segment{id: 1, attachTopic: "segment://public/default/t/0000-ffff-1"}

	_, segOpts := p.segmentOptionsFor(seg, createOptions{mode: ProducerAccessModeExclusive})
	assert.Equal(t, pb.ProducerAccessMode_Exclusive, segOpts.AccessMode, "a probe asks for plain exclusive access")
	_, segOpts = p.segmentOptionsFor(seg, createOptions{mode: ProducerAccessModeExclusiveWithFencing})
	assert.Equal(t, pb.ProducerAccessMode_ExclusiveWithFencing, segOpts.AccessMode)
	assert.Equal(t, ProducerAccessModeExclusiveWithFencing, p.opts.AccessMode, "the producer's options are unchanged")
}

// TestProducerSegmentOptionsOfARecreatedProducer checks that only the first producer of a segment
// takes InitialSequenceID: a recreated one leaves it unset, so that v4 continues from the last
// sequence id that the broker reports. Both get the lost function.
func TestProducerSegmentOptionsOfARecreatedProducer(t *testing.T) {
	o := ProducerOptions{InitialSequenceID: ptr(int64(100))}
	p := &Producer[string]{schema: StringSchema(), opts: o}
	seg := segment{id: 1, attachTopic: "segment://public/default/t/0000-ffff-1"}
	lost := 0
	onLost := func() { lost++ }

	_, segOpts := p.segmentOptionsFor(seg, createOptions{mode: ProducerAccessModeWaitForExclusive, lost: onLost})
	assert.Equal(t, ptr(int64(100)), segOpts.InitialSequenceID, "the first producer of the segment")
	require.NotNil(t, segOpts.ExclusiveAccessLost)
	segOpts.ExclusiveAccessLost()

	_, segOpts = p.segmentOptionsFor(seg,
		createOptions{mode: ProducerAccessModeWaitForExclusive, lost: onLost, recreated: true})
	assert.Nil(t, segOpts.InitialSequenceID, "a recreated producer of the segment")
	require.NotNil(t, segOpts.ExclusiveAccessLost)
	segOpts.ExclusiveAccessLost()
	assert.Equal(t, 2, lost)
	assert.Equal(t, ptr(int64(100)), p.opts.InitialSequenceID, "the producer's options are unchanged")
}

func TestProducerDispatcherConfig(t *testing.T) {
	cfg := producerDispatcherConfig(ProducerOptions{}, 7*time.Second, nil)
	assert.Equal(t, 10, cfg.maxAttempts)
	assert.Equal(t, 100*time.Millisecond, cfg.retryDelay(1))
	assert.Equal(t, 30*time.Second, cfg.sendTimeout)
	assert.Equal(t, 7*time.Second, cfg.closeTimeout, "a segment producer has the operation timeout to close")
	assert.Equal(t, ProducerAccessModeShared, cfg.accessMode)

	o := ProducerOptions{SendTimeout: -1, AccessMode: ProducerAccessModeExclusive}
	cfg = producerDispatcherConfig(o, time.Second, nil)
	assert.Zero(t, cfg.sendTimeout, "a negative SendTimeout disables the timeout")
	assert.Equal(t, ProducerAccessModeExclusive, cfg.accessMode)
	assert.True(t, cfg.exclusive(), "an exclusive producer attaches to new segments at once")
}

func TestStartWatchTimeout(t *testing.T) {
	// The broker never answers the lookup, so start waits until a deadline.
	f := newDagWatchFakes(true)

	w := newDagWatch(f.deps(), dagWatchTestTopic, true, nil)
	_, err := startWatch(context.Background(), w, 20*time.Millisecond)
	assert.ErrorIs(t, err, ErrTimeout, "the operation timeout applies when ctx has no deadline")

	w = newDagWatch(f.deps(), dagWatchTestTopic, true, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = startWatch(ctx, w, time.Hour)
	assert.ErrorIs(t, err, context.DeadlineExceeded, "the caller's deadline applies")
	assert.NotErrorIs(t, err, ErrTimeout, "the caller's context error passes through")
}

// TestProducerPassesTransaction covers the transaction of a message reaching the segment producer
// as the v4 transaction, and a message without one reaching it with none.
func TestProducerPassesTransaction(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true }
	p := newFakeProducer(t, fs, time.Second)
	txn := &Transaction{v4: &fakeV4Transaction{}}

	for _, m := range []*ProducerMessage[string]{
		{Value: "in-txn", Transaction: txn},
		{Value: "plain"},
	} {
		go func() { _, _ = p.Send(context.Background(), m) }()
	}
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 2 },
		5*time.Second, time.Millisecond, "the segment producer has both messages")

	got := make(map[string]pulsar.Transaction)
	f := fs.get(1)
	f.mu.Lock()
	for _, h := range f.held {
		got[string(h.msg.Payload)] = h.msg.Transaction
	}
	f.mu.Unlock()
	assert.Same(t, txn.v4, got["in-txn"])
	assert.Nil(t, got["plain"])
	f.completeHeld()
}

// TestProducerRejectsTransactionNotMadeByClient sends a message whose Transaction Client.NewTransaction
// did not make: the send fails with ErrInvalidConfiguration instead of going out as a plain message.
func TestProducerRejectsTransactionNotMadeByClient(t *testing.T) {
	_, err := toV4Message(StringSchema(), &ProducerMessage[string]{Value: "v", Transaction: new(Transaction)})
	assert.ErrorIs(t, err, ErrInvalidConfiguration)

	fs := newFakeSenders()
	p := newFakeProducer(t, fs, time.Second)
	_, err = p.Send(testContext(t), &ProducerMessage[string]{Value: "v", Transaction: new(Transaction)})
	assert.ErrorIs(t, err, ErrInvalidConfiguration)
	if f := fs.get(1); f != nil {
		f.mu.Lock()
		defer f.mu.Unlock()
		assert.Empty(t, f.sent, "nothing reached the segment producer")
	}
}

// fakeV4Transaction stands in for a v4 transaction: the producer and the consumers only pass it
// on, except that the stream consumer asks for its state, which is TxnOpen until setState changes
// it.
type fakeV4Transaction struct {
	pulsar.Transaction
	state atomic.Int32 // a pulsar.TxnState, 0 standing for TxnOpen
}

func (f *fakeV4Transaction) GetState() pulsar.TxnState {
	if s := pulsar.TxnState(f.state.Load()); s != 0 {
		return s
	}
	return pulsar.TxnOpen
}

func (f *fakeV4Transaction) setState(s pulsar.TxnState) { f.state.Store(int32(s)) }
