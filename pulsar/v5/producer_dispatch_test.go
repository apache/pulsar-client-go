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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
)

// fakeSender is a segmentSender whose sends succeed at once, fail at once with failErr, or, with
// hold, wait until the test completes them or the sender is closed.
type fakeSender struct {
	seg segment

	mu        sync.Mutex
	failErr   error         // when set, every send fails with it
	hold      bool          // when set, sends wait for completeHeld or Close
	closeErr  error         // the error Close fails the held sends with; ErrProducerClosed if nil
	closeGate chan struct{} // when set, Close waits until it is closed before failing the held sends
	dropHeld  bool          // Close drops the held sends without calling back, as v4 drops batched messages
	// lateClose makes Close return at once and keep the held sends for deliverLate, as v4's Close
	// does when the producer is already closing itself.
	lateClose bool
	late      []fakeSend
	flushErr  error         // returned by FlushWithCtx
	held      []fakeSend    // the sends waiting for an outcome, in handoff order
	sent      []string      // the payloads handed to the sender, in order
	flushes   int           // FlushWithCtx calls
	closed    bool          // Close was called
	nextID    int64         // the entry id of the next successful send
	sentCh    chan struct{} // receives a value for each send, when set
	// flushWaitsForHeld makes FlushWithCtx wait until no send is held, or until its ctx ends, when
	// it returns the ctx error, as v4's flush waits for the pending requests.
	flushWaitsForHeld bool
}

type fakeSend struct {
	msg *pulsar.ProducerMessage
	cb  func(pulsar.MessageID, *pulsar.ProducerMessage, error)
}

func (f *fakeSender) SendAsync(_ context.Context, m *pulsar.ProducerMessage,
	cb func(pulsar.MessageID, *pulsar.ProducerMessage, error)) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		cb(nil, m, pulsar.ErrProducerClosed)
		return
	}
	f.sent = append(f.sent, string(m.Payload))
	if f.sentCh != nil {
		f.sentCh <- struct{}{}
	}
	switch {
	case f.failErr != nil:
		err := f.failErr
		f.mu.Unlock()
		cb(nil, m, err)
	case f.hold:
		f.held = append(f.held, fakeSend{msg: m, cb: cb})
		f.mu.Unlock()
	default:
		id := f.newIDLocked()
		f.mu.Unlock()
		cb(id, m, nil)
	}
}

func (f *fakeSender) newIDLocked() pulsar.MessageID {
	f.nextID++
	return pulsar.NewMessageID(f.seg.id, f.nextID, -1, 0)
}

func (f *fakeSender) FlushWithCtx(ctx context.Context) error {
	f.mu.Lock()
	f.flushes++
	err, wait := f.flushErr, f.flushWaitsForHeld
	f.mu.Unlock()
	for wait && f.heldCount() > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return err
}

func (f *fakeSender) LastSequenceID() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nextID - 1
}

func (f *fakeSender) Close() {
	f.mu.Lock()
	f.closed = true
	held := f.held
	f.held = nil
	if f.lateClose {
		f.late = append(f.late, held...)
		f.mu.Unlock()
		return
	}
	err := f.closeErr
	drop := f.dropHeld
	gate := f.closeGate
	f.mu.Unlock()
	if gate != nil {
		<-gate
	}
	if err == nil {
		err = pulsar.ErrProducerClosed
	}
	if drop {
		return
	}
	for _, s := range held {
		s.cb(nil, s.msg, err)
	}
}

// completeHeld acknowledges the held sends, in order.
func (f *fakeSender) completeHeld() {
	f.mu.Lock()
	held := f.held
	f.held = nil
	ids := make([]pulsar.MessageID, len(held))
	for i := range held {
		ids[i] = f.newIDLocked()
	}
	f.mu.Unlock()
	for i, s := range held {
		s.cb(ids[i], s.msg, nil)
	}
}

// failOldest fails the oldest held send with err.
func (f *fakeSender) failOldest(err error) {
	f.mu.Lock()
	s := f.held[0]
	f.held = f.held[1:]
	f.mu.Unlock()
	s.cb(nil, s.msg, err)
}

// deliverLate fails the sends that a lateClose Close kept with err, in order.
func (f *fakeSender) deliverLate(err error) {
	f.mu.Lock()
	late := f.late
	f.late = nil
	f.mu.Unlock()
	for _, s := range late {
		s.cb(nil, s.msg, err)
	}
}

func (f *fakeSender) heldCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.held)
}

// heldPayloads returns the payloads of the held sends as they are now, in handoff order.
func (f *fakeSender) heldPayloads() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	payloads := make([]string, len(f.held))
	for i, s := range f.held {
		payloads[i] = string(s.msg.Payload)
	}
	return payloads
}

func (f *fakeSender) sentPayloads() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.sent...)
}

func (f *fakeSender) flushCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.flushes
}

func (f *fakeSender) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

// fakeSenders creates the fake senders of a dispatcher under test and keeps the latest one of
// each segment.
type fakeSenders struct {
	mu        sync.Mutex
	byID      map[int64]*fakeSender
	creations map[int64]int
	modes     map[int64][]ProducerAccessMode // the access mode of each creation of a segment
	failNext  map[int64][]error              // outcomes of the next creations of a segment; nil succeeds
	gate      chan struct{}                  // when set, a creation waits until it is closed
	gateFor   map[int64]chan struct{}
	started   chan int64        // receives the segment id of each creation, when set
	configure func(*fakeSender) // configures each new sender
	// beforeReturn, when set, runs before a creation that succeeds returns, with the lost function
	// it was given, as when the producer reconnects at once.
	beforeReturn func(seg segment, lost func())
	lostOf       map[int64]func() // the lost function of the latest creation of each segment
	recreated    map[int64][]bool // whether each creation of a segment was a recreation
}

func newFakeSenders() *fakeSenders {
	return &fakeSenders{
		byID:      make(map[int64]*fakeSender),
		creations: make(map[int64]int),
		modes:     make(map[int64][]ProducerAccessMode),
		failNext:  make(map[int64][]error),
		lostOf:    make(map[int64]func()),
		recreated: make(map[int64][]bool),
	}
}

func (fs *fakeSenders) create(_ context.Context, seg segment, o createOptions) (segmentSender, error) {
	lost := o.lost
	fs.mu.Lock()
	fs.creations[seg.id]++
	fs.modes[seg.id] = append(fs.modes[seg.id], o.mode)
	fs.recreated[seg.id] = append(fs.recreated[seg.id], o.recreated)
	fs.lostOf[seg.id] = lost
	beforeReturn := fs.beforeReturn
	gate, started := fs.gate, fs.started
	if g, ok := fs.gateFor[seg.id]; ok {
		gate = g
	}
	var err error
	if errs := fs.failNext[seg.id]; len(errs) > 0 {
		err, fs.failNext[seg.id] = errs[0], errs[1:]
	}
	fs.mu.Unlock()
	if started != nil {
		started <- seg.id
	}
	if gate != nil {
		<-gate
	}
	if err != nil {
		return nil, err
	}
	f := &fakeSender{seg: seg}
	if fs.configure != nil {
		fs.configure(f)
	}
	fs.mu.Lock()
	fs.byID[seg.id] = f
	fs.mu.Unlock()
	if beforeReturn != nil {
		beforeReturn(seg, lost)
	}
	return f, nil
}

func (fs *fakeSenders) get(id int64) *fakeSender {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.byID[id]
}

func (fs *fakeSenders) creationCount(id int64) int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.creations[id]
}

// totalCreations returns how many segment producers were created, or tried to be.
func (fs *fakeSenders) totalCreations() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	n := 0
	for _, c := range fs.creations {
		n += c
	}
	return n
}

func (fs *fakeSenders) creationModes(id int64) []ProducerAccessMode {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return slices.Clone(fs.modes[id])
}

// recreations returns whether each creation of the segment id was a recreation, in order.
func (fs *fakeSenders) recreations(id int64) []bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return slices.Clone(fs.recreated[id])
}

// sendResult is the outcome of one send, as its done callback reported it.
type sendResult struct {
	s       *pendingSend
	payload string
	key     string
	id      pulsar.MessageID
	segment int64
	err     error
}

// recorder creates sends and collects their outcomes, failing the test on a second callback.
type recorder struct {
	t   *testing.T
	lim internal.MemoryLimitController
	ch  chan sendResult

	mu    sync.Mutex
	calls map[*pendingSend]int
}

func newRecorder(t *testing.T) *recorder {
	return &recorder{
		t:     t,
		lim:   internal.NewMemoryLimitController(1<<30, 0),
		ch:    make(chan sendResult, 10000),
		calls: make(map[*pendingSend]int),
	}
}

// send returns a send of payload with key, whose memory is admitted from the recorder's limiter.
func (r *recorder) send(key, payload string) *pendingSend {
	mem, err := admitSend(context.Background(), r.lim, len(payload), false)
	require.NoError(r.t, err)
	s := &pendingSend{key: key, msg: &pulsar.ProducerMessage{Key: key, Payload: []byte(payload)}, mem: mem}
	s.done = func(id pulsar.MessageID, segmentID int64, err error) {
		r.mu.Lock()
		r.calls[s]++
		n := r.calls[s]
		r.mu.Unlock()
		assert.Equal(r.t, 1, n, "send %q got %d callbacks", payload, n)
		r.ch <- sendResult{s: s, payload: payload, key: key, id: id, segment: segmentID, err: err}
	}
	return s
}

// wait returns the next n outcomes, in callback order. It fails the test if they do not all arrive
// within 5 seconds.
func (r *recorder) wait(n int) []sendResult {
	r.t.Helper()
	results := make([]sendResult, 0, n)
	timeout := time.After(5 * time.Second)
	for len(results) < n {
		select {
		case res := <-r.ch:
			results = append(results, res)
		case <-timeout:
			require.FailNow(r.t, fmt.Sprintf("got %d of %d send outcomes", len(results), n))
		}
	}
	return results
}

// assertNoMoreResults fails the test if another outcome arrives within 20 milliseconds.
func (r *recorder) assertNoMoreResults() {
	r.t.Helper()
	select {
	case res := <-r.ch:
		assert.Fail(r.t, "unexpected send outcome", "payload %q err %v", res.payload, res.err)
	case <-time.After(20 * time.Millisecond):
	}
}

func testDispatcherConfig() dispatcherConfig {
	return dispatcherConfig{
		maxAttempts:        10,
		retryDelay:         func(int) time.Duration { return time.Millisecond },
		createRetryInitial: time.Millisecond,
		createRetryMax:     5 * time.Millisecond,
	}
}

// neverExpire keeps parked sends parked for the whole test: the retirement checks that would expire
// them never come.
func neverExpire(cfg dispatcherConfig) dispatcherConfig {
	cfg.retryDelay = func(int) time.Duration { return time.Hour }
	return cfg
}

func newTestDispatcher(t *testing.T, fs *fakeSenders, cfg dispatcherConfig, l *segmentLayout) *dispatcher {
	d := newDispatcher(&segmentRouter{}, fs.create, cfg)
	d.applyLayout(l)
	t.Cleanup(d.close)
	return d
}

// dispatchSegment returns the segment with id and the inclusive hash range [start, end].
func dispatchSegment(id int64, start, end uint16) segment {
	return segment{id: id, hashStart: start, hashEnd: end,
		attachTopic: fmt.Sprintf("segment://public/default/t/%04x-%04x-%d", start, end, id)}
}

// dispatchLayout returns a layout with the given epoch and active segments, sorted by hash range.
func dispatchLayout(epoch uint64, segs ...segment) *segmentLayout {
	return &segmentLayout{epoch: epoch, topic: "topic://public/default/t", active: segs}
}

// segmentFor returns the id of the segment of l whose hash range covers key.
func segmentFor(t *testing.T, l *segmentLayout, key string) int64 {
	t.Helper()
	h, _ := internal.ScalableKeyHashes(key)
	for _, s := range l.active {
		if s.hashStart <= h && h <= s.hashEnd {
			return s.id
		}
	}
	require.FailNow(t, "no segment covers key "+key)
	return 0
}

// splitKeys returns 10 keys, which cover both halves of the hash ring.
func splitKeys(t *testing.T) []string {
	t.Helper()
	keys := make([]string, 10)
	low, high := false, false
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
		h, _ := internal.ScalableKeyHashes(keys[i])
		low, high = low || h < 0x8000, high || h >= 0x8000
	}
	require.True(t, low && high, "the keys cover both halves of the ring")
	return keys
}

// payloadIndex returns the number after the last "-" in payload.
func payloadIndex(t *testing.T, payload string) int {
	t.Helper()
	i, err := strconv.Atoi(payload[strings.LastIndex(payload, "-")+1:])
	require.NoError(t, err)
	return i
}

// assertPerKeyOrder fails the test unless, for each key, the payload indexes appear in increasing
// order.
func assertPerKeyOrder(t *testing.T, payloads []string, msg string) {
	t.Helper()
	last := make(map[string]int)
	for _, p := range payloads {
		key := p[:strings.LastIndex(p, "-")]
		i := payloadIndex(t, p)
		if prev, ok := last[key]; ok {
			assert.Less(t, prev, i, "%s: key %s", msg, key)
		}
		last[key] = i
	}
}

func TestDispatcherPreservesCallOrder(t *testing.T) {
	fs := newFakeSenders()
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	want := make([]string, 100)
	for i := range want {
		want[i] = fmt.Sprintf("k-%d", i)
		d.submit(context.Background(), rec.send("k", want[i]))
	}
	got := make([]string, 0, len(want))
	for _, res := range rec.wait(len(want)) {
		require.NoError(t, res.err)
		assert.Equal(t, int64(1), res.segment)
		got = append(got, res.payload)
	}
	assert.Equal(t, want, got, "completion order")
	assert.Equal(t, want, fs.get(1).sentPayloads(), "handoff order")
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
}

// TestDispatcherSendHoldsMemoryUntilComplete covers the memory of a send: since segment producers
// reserve none, the send holds its payload and the overhead until it completes, also while a
// segment producer has it, and then releases them.
func TestDispatcherSendHoldsMemoryUntilComplete(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true }
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("k", "k-1"))
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		5*time.Second, time.Millisecond)
	assert.EqualValues(t, len("k-1")+perMessageOverheadBytes, rec.lim.CurrentUsage(),
		"a send that a segment producer has holds its payload and the overhead")
	fs.get(1).completeHeld()
	require.NoError(t, rec.wait(1)[0].err)
	assert.Zero(t, rec.lim.CurrentUsage(), "the completed send released its memory")
}

func TestDispatcherKeylessRoundRobinIsExact(t *testing.T) {
	fs := newFakeSenders()
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, testDispatcherConfig(), l)
	rec := newRecorder(t)

	for i := range 10 {
		d.submit(context.Background(), rec.send("", fmt.Sprintf("m-%d", i)))
	}
	perSegment := make(map[int64]int)
	for _, res := range rec.wait(10) {
		require.NoError(t, res.err)
		perSegment[res.segment]++
	}
	assert.Equal(t, map[int64]int{1: 5, 2: 5}, perSegment)
}

func TestDispatcherReroutesAfterSplit(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			// seg1 keeps its sends in flight; closing it fails them as terminated, as the
			// broker's seal does.
			f.hold, f.closeErr = true, pulsar.ErrTopicTerminated
		}
	}
	l1 := dispatchLayout(1, dispatchSegment(1, 0, 0xffff))
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, testDispatcherConfig(), l1)
	rec := newRecorder(t)

	keys := splitKeys(t)
	for i := range 50 {
		key := keys[i%len(keys)]
		d.submit(context.Background(), rec.send(key, fmt.Sprintf("%s-%d", key, i)))
	}
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 50 },
		5*time.Second, time.Millisecond, "the 50 sends are in flight on seg1")

	d.applyLayout(l2)
	results := rec.wait(50)
	completed := make([]string, 0, len(results))
	for _, res := range results {
		require.NoError(t, res.err, res.payload)
		assert.Equal(t, segmentFor(t, l2, res.key), res.segment, "key %s", res.key)
		assert.LessOrEqual(t, res.s.attempts, 2, res.payload)
		completed = append(completed, res.payload)
	}
	assertPerKeyOrder(t, completed, "completion")
	assertPerKeyOrder(t, fs.get(2).sentPayloads(), "seg2 handoffs")
	assertPerKeyOrder(t, fs.get(3).sentPayloads(), "seg3 handoffs")
	assert.Equal(t, 50, len(fs.get(2).sentPayloads())+len(fs.get(3).sentPayloads()), "each send succeeded once")
	assert.True(t, fs.get(1).isClosed(), "the sender of the sealed segment is closed")
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
}

func TestDispatcherReclaimsSendsADroppedSenderNeverAnswers(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			// v4 drops the messages still batched when it closes a producer, without calling
			// back.
			f.hold, f.dropHeld = true, true
		}
	}
	l1 := dispatchLayout(1, dispatchSegment(1, 0, 0xffff))
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, testDispatcherConfig(), l1)
	rec := newRecorder(t)

	keys := splitKeys(t)
	for i := range 20 {
		key := keys[i%len(keys)]
		d.submit(context.Background(), rec.send(key, fmt.Sprintf("%s-%d", key, i)))
	}
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 20 },
		5*time.Second, time.Millisecond)

	d.applyLayout(l2)
	completed := make([]string, 0, 20)
	for _, res := range rec.wait(20) {
		require.NoError(t, res.err, res.payload)
		assert.Equal(t, segmentFor(t, l2, res.key), res.segment, "key %s", res.key)
		completed = append(completed, res.payload)
	}
	assertPerKeyOrder(t, completed, "completion")
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
}

// TestDispatcherMergeRestoresCallOrder covers a merge of two segments whose producers had sends in
// flight and drop them when closed, as v4 drops the messages still batched: the dispatcher reclaims
// the sends of both retired segments, in no particular order, and hands them to the merged segment
// back in call order, so that each key keeps its order.
func TestDispatcherMergeRestoresCallOrder(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if f.seg.id != 3 {
			f.hold, f.dropHeld = true, true
		}
	}
	l1 := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	l2 := dispatchLayout(2, dispatchSegment(3, 0, 0xffff))
	d := newTestDispatcher(t, fs, testDispatcherConfig(), l1)
	rec := newRecorder(t)

	const n = 60
	keys := splitKeys(t)
	for i := range n {
		key := keys[i%len(keys)]
		d.submit(context.Background(), rec.send(key, fmt.Sprintf("%s-%d", key, i)))
	}
	require.Eventually(t, func() bool {
		return fs.get(1) != nil && fs.get(2) != nil && fs.get(1).heldCount()+fs.get(2).heldCount() == n
	}, 5*time.Second, time.Millisecond, "the sends are in flight on both parents")
	require.Positive(t, fs.get(1).heldCount(), "segment 1 has sends in flight")
	require.Positive(t, fs.get(2).heldCount(), "segment 2 has sends in flight")

	d.applyLayout(l2)
	completed := make([]string, 0, n)
	for _, res := range rec.wait(n) {
		require.NoError(t, res.err, res.payload)
		assert.Equal(t, int64(3), res.segment, res.payload)
		completed = append(completed, res.payload)
	}
	assertPerKeyOrder(t, completed, "completion")
	assertPerKeyOrder(t, fs.get(3).sentPayloads(), "merged segment handoffs")
	assert.Len(t, fs.get(3).sentPayloads(), n, "each send was handed to the merged segment once")
	assert.True(t, fs.get(1).isClosed() && fs.get(2).isClosed(), "the producers of the parents are closed")
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
}

func TestDispatcherHoldsNewSendsForRetiringKey(t *testing.T) {
	gate := make(chan struct{})
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			// seg1 keeps its sends in flight, and closing it fails them as terminated only once the
			// gate opens: until then they can go nowhere.
			f.hold, f.closeErr, f.closeGate = true, pulsar.ErrTopicTerminated, gate
		}
	}
	l1 := dispatchLayout(1, dispatchSegment(1, 0, 0xffff))
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, testDispatcherConfig(), l1)
	rec := newRecorder(t)

	const key = "K"
	successor := segmentFor(t, l2, key)
	d.submit(context.Background(), rec.send(key, "K-1"))
	d.submit(context.Background(), rec.send(key, "K-2"))
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 2 },
		5*time.Second, time.Millisecond, "both sends are in flight on seg1")

	// seg1 is retiring, and its sends are not resolved yet: K's new send must not overtake them
	// on K's new segment.
	d.applyLayout(l2)
	d.submit(context.Background(), rec.send(key, "K-3"))
	assert.Equal(t, 1, d.waitingCount(), "K's new send is held")
	rec.assertNoMoreResults()
	assert.Nil(t, fs.get(successor), "nothing went to K's new segment")

	close(gate)
	got := make([]string, 0, 3)
	for _, res := range rec.wait(3) {
		require.NoError(t, res.err, res.payload)
		assert.Equal(t, successor, res.segment)
		got = append(got, res.payload)
	}
	assert.Equal(t, []string{"K-1", "K-2", "K-3"}, got)
	assert.Equal(t, []string{"K-1", "K-2", "K-3"}, fs.get(successor).sentPayloads())
}

func TestDispatcherParksNewSendsOfRetiringSegment(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			f.failErr = pulsar.ErrTopicTerminated
		}
	}
	l1 := dispatchLayout(1, dispatchSegment(1, 0, 0xffff))
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, neverExpire(testDispatcherConfig()), l1)
	rec := newRecorder(t)

	const key = "K"
	d.submit(context.Background(), rec.send(key, "K-1"))
	d.submit(context.Background(), rec.send(key, "K-2"))
	require.Eventually(t, func() bool { return d.waitingCount() == 2 }, 5*time.Second, time.Millisecond,
		"both sends failed on seg1 and are parked")

	// The layout still routes K to seg1, which is retiring: K's new send waits with the parked
	// ones instead of failing there.
	d.submit(context.Background(), rec.send(key, "K-3"))
	assert.Equal(t, 3, d.waitingCount())
	rec.assertNoMoreResults()

	d.applyLayout(l2)
	got := make([]string, 0, 3)
	for _, res := range rec.wait(3) {
		require.NoError(t, res.err, res.payload)
		assert.Equal(t, segmentFor(t, l2, key), res.segment)
		got = append(got, res.payload)
	}
	assert.Equal(t, []string{"K-1", "K-2", "K-3"}, got)
	assert.Equal(t, []string{"K-1", "K-2", "K-3"}, fs.get(segmentFor(t, l2, key)).sentPayloads())
}

func TestDispatcherDoesNotHoldOtherKeys(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			f.failErr = pulsar.ErrTopicTerminated
		}
	}
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, neverExpire(testDispatcherConfig()), l)
	rec := newRecorder(t)

	keys := splitKeys(t)
	var low, high string
	for _, k := range keys {
		if segmentFor(t, l, k) == 1 {
			low = k
		} else {
			high = k
		}
	}
	d.submit(context.Background(), rec.send(low, low+"-1"))
	require.Eventually(t, func() bool { return d.waitingCount() == 1 }, 5*time.Second, time.Millisecond)

	// seg1 is retiring, but the keys of seg2 are not held.
	d.submit(context.Background(), rec.send(high, high+"-1"))
	res := rec.wait(1)[0]
	require.NoError(t, res.err)
	assert.Equal(t, int64(2), res.segment)
}

func TestDispatcherFailsAfterMaxAttempts(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.failErr = pulsar.ErrTopicTerminated }
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	// The segment is always terminated and the layout never changes: the send gives up after the
	// retirement checks.
	d.submit(context.Background(), rec.send("k", "k-1"))
	res := rec.wait(1)[0]
	assert.ErrorIs(t, res.err, pulsar.ErrTopicTerminated)
	assert.ErrorIs(t, res.err, ErrTopicTerminated)
	assert.Zero(t, rec.lim.CurrentUsage(), "the send released its memory")
}

func TestDispatcherFailsAfterMaxAttemptsAcrossLayouts(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.failErr = pulsar.ErrTopicTerminated }
	cfg := neverExpire(testDispatcherConfig())
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	// Every layout replaces the segment with one that is terminated too: each attempt fails, until
	// the attempts run out.
	d.submit(context.Background(), rec.send("k", "k-1"))
	for id := int64(1); id < int64(cfg.maxAttempts); id++ {
		require.Eventually(t, func() bool {
			f := fs.get(id)
			return f != nil && len(f.sentPayloads()) == 1 && d.waitingCount() == 1
		}, 5*time.Second, time.Millisecond, "attempt %d failed and the send is parked", id)
		d.applyLayout(dispatchLayout(uint64(id+1), dispatchSegment(id+1, 0, 0xffff)))
	}
	res := rec.wait(1)[0]
	assert.ErrorIs(t, res.err, pulsar.ErrTopicTerminated)
	assert.Equal(t, cfg.maxAttempts, res.s.attempts)
	for id := int64(1); id <= int64(cfg.maxAttempts); id++ {
		assert.Equal(t, []string{"k-1"}, fs.get(id).sentPayloads(), "segment %d", id)
	}
}

func TestDispatcherCloseFailsParkedSends(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.failErr = pulsar.ErrTopicTerminated }
	d := newTestDispatcher(t, fs, neverExpire(testDispatcherConfig()), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("K", "K-1")) // fails on seg1 and is parked
	require.Eventually(t, func() bool { return d.waitingCount() == 1 }, 5*time.Second, time.Millisecond)
	d.submit(context.Background(), rec.send("K", "K-2")) // held behind K-1
	d.submit(context.Background(), rec.send("", "x-1"))  // keyless, parked on the retiring segment
	require.Equal(t, 3, d.waitingCount())

	start := time.Now()
	d.close()
	assert.Less(t, time.Since(start), time.Second, "close returns promptly")
	for _, res := range rec.wait(3) {
		assert.ErrorIs(t, res.err, ErrAlreadyClosed, res.payload)
	}
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")

	d.submit(context.Background(), rec.send("K", "after-close"))
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrAlreadyClosed)
}

func TestDispatcherSendTimeout(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true } // never calls back
	cfg := testDispatcherConfig()
	cfg.sendTimeout = 50 * time.Millisecond
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	start := time.Now()
	d.submit(context.Background(), rec.send("k", "k-1"))
	res := rec.wait(1)[0]
	assert.ErrorIs(t, res.err, ErrTimeout)
	assert.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)

	// A late acknowledgement of the timed-out send is ignored.
	fs.get(1).completeHeld()
	rec.assertNoMoreResults()
	assert.Zero(t, rec.lim.CurrentUsage(), "the send released its memory")
}

// countingLimiter is a memory limiter that counts the calls to ReleaseMemory.
type countingLimiter struct {
	internal.MemoryLimitController
	releases atomic.Int32
}

func (l *countingLimiter) ReleaseMemory(size int64) {
	l.releases.Add(1)
	l.MemoryLimitController.ReleaseMemory(size)
}

// TestDispatcherTimedOutSendHoldsMemoryUntilProducerAnswers covers a send that times out while a
// segment producer has it: the send fails at once, and a flush does not wait for it any more, but
// its memory stays reserved until the producer answers it, since the producer still holds the
// message, and can still publish it, without reserving any memory of its own.
func TestDispatcherTimedOutSendHoldsMemoryUntilProducerAnswers(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true }
	cfg := testDispatcherConfig()
	cfg.sendTimeout = 500 * time.Millisecond
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)
	lim := &countingLimiter{MemoryLimitController: rec.lim}
	rec.lim = lim

	d.submit(context.Background(), rec.send("k", "k-1"))
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		cfg.sendTimeout, time.Millisecond, "the send is handed to the segment producer before it times out")
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrTimeout)
	require.Equal(t, 1, fs.get(1).heldCount(), "the segment producer still has the send")
	assert.EqualValues(t, len("k-1")+perMessageOverheadBytes, lim.CurrentUsage(),
		"the timed-out send keeps its memory while the segment producer has it")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, d.flush(ctx), "a flush waits only for the completion the application sees")

	fs.get(1).completeHeld()
	rec.assertNoMoreResults()
	assert.Zero(t, lim.CurrentUsage(), "the answer of the segment producer released the memory")
	assert.EqualValues(t, 1, lim.releases.Load(), "the memory was released once")
}

// TestDispatcherTimedOutSendReleasesMemoryWhenSenderClosed covers a send that times out while a
// segment producer has it, and that the producer never answers before it is closed: its memory is
// released once the closed producer's sends are reclaimed, and an answer that comes after that
// releases nothing.
func TestDispatcherTimedOutSendReleasesMemoryWhenSenderClosed(t *testing.T) {
	fs := newFakeSenders()
	// Closing the producer returns at once and keeps the send, which the test answers after.
	fs.configure = func(f *fakeSender) { f.hold, f.lateClose = true, true }
	cfg := testDispatcherConfig()
	cfg.sendTimeout = 500 * time.Millisecond
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)
	lim := &countingLimiter{MemoryLimitController: rec.lim}
	rec.lim = lim

	d.submit(context.Background(), rec.send("k", "k-1"))
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		cfg.sendTimeout, time.Millisecond, "the send is handed to the segment producer before it times out")
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrTimeout)
	require.Equal(t, 1, fs.get(1).heldCount(), "the segment producer still has the send")
	assert.EqualValues(t, len("k-1")+perMessageOverheadBytes, lim.CurrentUsage(),
		"the timed-out send keeps its memory while the segment producer has it")

	d.close()
	require.True(t, fs.get(1).isClosed())
	assert.Zero(t, lim.CurrentUsage(), "reclaiming the closed producer's sends released the memory")
	fs.get(1).deliverLate(pulsar.ErrProducerClosed)
	rec.assertNoMoreResults()
	assert.Zero(t, lim.CurrentUsage())
	assert.EqualValues(t, 1, lim.releases.Load(), "the memory was released once")
}

// TestDispatcherFlushReportsCtxEndWhileProducerHoldsTimedOutSend covers a flush whose ctx ends
// while a segment producer still holds a send that timed out: no send is left for the flush to
// wait for, but the flush of the segment producer did not complete, so the flush returns ctx's
// error, once.
func TestDispatcherFlushReportsCtxEndWhileProducerHoldsTimedOutSend(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold, f.flushWaitsForHeld = true, true }
	cfg := testDispatcherConfig()
	cfg.sendTimeout = 200 * time.Millisecond
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, l)
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("", "x-1")) // seg1
	d.submit(context.Background(), rec.send("", "x-2")) // seg2
	require.Eventually(t, func() bool {
		return fs.get(1) != nil && fs.get(1).heldCount() == 1 && fs.get(2) != nil && fs.get(2).heldCount() == 1
	}, cfg.sendTimeout, time.Millisecond, "the sends are handed to the segment producers before they time out")
	for _, res := range rec.wait(2) {
		require.ErrorIs(t, res.err, ErrTimeout)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := d.flush(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the segment producers did not flush before ctx ended")
	assert.Equal(t, context.DeadlineExceeded.Error(), err.Error(), "ctx's error is reported once")

	fs.get(1).completeHeld()
	fs.get(2).completeHeld()
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	assert.NoError(t, d.flush(ctx), "the segment producers flush once they answered their sends")
}

func TestDispatcherSyncSendFlushesAfterHandoff(t *testing.T) {
	fs := newFakeSenders()
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("k", "async"))
	require.NoError(t, rec.wait(1)[0].err)
	assert.Zero(t, fs.get(1).flushCount(), "an async send waits for the batch")

	s := rec.send("k", "sync")
	s.flush = true
	d.submit(context.Background(), s)
	require.NoError(t, rec.wait(1)[0].err)
	require.Eventually(t, func() bool { return fs.get(1).flushCount() == 1 }, 5*time.Second, time.Millisecond,
		"a synchronous send flushes its segment producer after the handoff")
}

func TestDispatcherFlushAwaitsSendsAndJoinsErrors(t *testing.T) {
	boom1, boom2 := errors.New("boom 1"), errors.New("boom 2")
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		f.hold = true
		f.flushErr = boom1
		if f.seg.id == 2 {
			f.flushErr = boom2
		}
	}
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, testDispatcherConfig(), l)
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("", "x-1")) // seg1
	d.submit(context.Background(), rec.send("", "x-2")) // seg2
	require.Eventually(t, func() bool {
		return fs.get(1) != nil && fs.get(1).heldCount() == 1 && fs.get(2) != nil && fs.get(2).heldCount() == 1
	}, 5*time.Second, time.Millisecond)

	flushed := make(chan error, 1)
	go func() { flushed <- d.flush(context.Background()) }()
	select {
	case err := <-flushed:
		require.FailNow(t, "flush returned before the sends completed", "%v", err)
	case <-time.After(20 * time.Millisecond):
	}
	fs.get(1).completeHeld()
	fs.get(2).completeHeld()
	select {
	case err := <-flushed:
		assert.ErrorIs(t, err, boom1, "every segment producer is flushed")
		assert.ErrorIs(t, err, boom2, "every segment producer is flushed")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "flush did not return after the sends completed")
	}
	assert.Equal(t, 1, fs.get(1).flushCount())
	assert.Equal(t, 1, fs.get(2).flushCount())
	rec.wait(2)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	d.submit(context.Background(), rec.send("", "x-3"))
	assert.ErrorIs(t, d.flush(ctx), context.DeadlineExceeded, "flush gives up when ctx ends")
}

// blockedSend returns a send whose done callback closes entered, then returns only once release
// is closed.
func blockedSend(rec *recorder, payload string) (s *pendingSend, entered, release chan struct{}) {
	s = rec.send("", payload)
	record := s.done
	entered, release = make(chan struct{}), make(chan struct{})
	s.done = func(id pulsar.MessageID, segmentID int64, err error) {
		close(entered)
		<-release
		record(id, segmentID, err)
	}
	return s, entered, release
}

// TestDispatcherFlushWaitsForCallbacks covers the callbacks of the sends made before a flush: as
// in v4, the flush returns only once they have returned, whether it started before the sends
// completed or while their callbacks ran, so that its caller sees the outcome of every such send.
func TestDispatcherFlushWaitsForCallbacks(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true }
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)
	flushed := make(chan error, 1)
	awaitClosed := func(ch <-chan struct{}, msg string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			require.FailNow(t, msg)
		}
	}
	assertFlushWaits := func(msg string) {
		t.Helper()
		select {
		case err := <-flushed:
			require.FailNow(t, msg, "flush returned %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	assertFlushReturns := func() {
		t.Helper()
		select {
		case err := <-flushed:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "flush did not return after the callback returned")
		}
	}

	// The flush starts before the send completes.
	s, entered, release := blockedSend(rec, "first")
	d.submit(context.Background(), s)
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 1 },
		5*time.Second, time.Millisecond)
	go func() { flushed <- d.flush(context.Background()) }()
	// The flush flushes the segment producer once it waits for the send.
	require.Eventually(t, func() bool { return fs.get(1).flushCount() == 1 }, 5*time.Second, time.Millisecond)
	go fs.get(1).completeHeld()
	awaitClosed(entered, "the first send did not complete")
	assertFlushWaits("flush returned while the callback of a send it waits for ran")
	close(release)
	assertFlushReturns()
	rec.wait(1)

	// The flush starts while the callback of a send made before it runs.
	s, entered, release = blockedSend(rec, "second")
	d.submit(context.Background(), s)
	require.Eventually(t, func() bool { return fs.get(1).heldCount() == 1 }, 5*time.Second, time.Millisecond)
	go fs.get(1).completeHeld()
	awaitClosed(entered, "the second send did not complete")
	go func() { flushed <- d.flush(context.Background()) }()
	assertFlushWaits("flush returned while the callback of a send made before it ran")
	close(release)
	assertFlushReturns()
	rec.wait(1)
}

func TestDispatcherCreationFinishingAfterClose(t *testing.T) {
	fs := newFakeSenders()
	fs.gate, fs.started = make(chan struct{}), make(chan int64, 1)
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("k", "k-1"))
	select {
	case <-fs.started:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the segment producer is not being created")
	}

	start := time.Now()
	d.close()
	res := rec.wait(1)[0]
	assert.ErrorIs(t, res.err, ErrAlreadyClosed, "the send waiting for the creation fails at once")
	assert.Less(t, time.Since(start), time.Second)

	close(fs.gate) // the creation finishes after close
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).isClosed() },
		5*time.Second, time.Millisecond, "a segment producer created after close is closed at once")
	assert.Empty(t, fs.get(1).sentPayloads())
}

// TestDispatcherRetriesFailedCreation covers creations that fail in ways that can be retried, as
// when the broker of the segment restarts or unloads it: the sends waiting for the producer are
// kept, and the producer is created again after a backoff, until a creation succeeds.
func TestDispatcherRetriesFailedCreation(t *testing.T) {
	notReady := fromV4Error(errors.New("server error: ServiceNotReady: the bundle is being unloaded"))
	fs := newFakeSenders()
	fs.failNext[1] = []error{internal.ErrConnectionClosed, notReady, internal.ErrRequestTimeOut,
		errors.New("connection error")}
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	for i := range 3 {
		d.submit(context.Background(), rec.send("k", fmt.Sprintf("k-%d", i)))
	}
	got := make([]string, 0, 3)
	for _, res := range rec.wait(3) {
		require.NoError(t, res.err, res.payload)
		got = append(got, res.payload)
	}
	assert.Equal(t, []string{"k-0", "k-1", "k-2"}, got, "the waiting sends complete in order")
	assert.Equal(t, got, fs.get(1).sentPayloads())
	assert.Equal(t, 5, fs.creationCount(1), "the producer was created again after each failure")
}

// TestDispatcherFailsSendsOnNonRetriableCreationFailure covers a creation failure that retrying
// cannot fix: the sends waiting for the producer fail with it at once, and the next send creates
// the producer again.
func TestDispatcherFailsSendsOnNonRetriableCreationFailure(t *testing.T) {
	denied := fromV4Error(errors.New("server error: AuthorizationError: not authorized"))
	fs := newFakeSenders()
	fs.failNext[1] = []error{denied}
	fs.gate = make(chan struct{}) // both sends wait for the first creation
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("k", "k-1"))
	d.submit(context.Background(), rec.send("k", "k-2"))
	close(fs.gate)
	for _, res := range rec.wait(2) {
		assert.ErrorIs(t, res.err, ErrAuthorization, res.payload)
	}
	assert.Equal(t, 1, fs.creationCount(1), "the creation is not retried")

	d.submit(context.Background(), rec.send("k", "k-3"))
	res := rec.wait(1)[0]
	require.NoError(t, res.err, "the next send creates the segment producer again")
	assert.Equal(t, 2, fs.creationCount(1))
	assert.Equal(t, []string{"k-3"}, fs.get(1).sentPayloads())
}

// awaitWorkerStopped waits until segment id has no worker and no creation in progress.
func awaitWorkerStopped(t *testing.T, d *dispatcher, id int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		x := d.segs[id]
		return x == nil || (!x.working && x.creation == nil)
	}, 5*time.Second, time.Millisecond, "the worker of segment %d stops", id)
}

// TestDispatcherCreationRetriesEndAtSendTimeout covers a segment producer that cannot be created:
// a waiting send fails with ErrTimeout once its SendTimeout ends, with the last creation failure
// in its message, and the creation is not retried once no send waits for it.
func TestDispatcherCreationRetriesEndAtSendTimeout(t *testing.T) {
	fs := newFakeSenders()
	fs.failNext[1] = slices.Repeat([]error{internal.ErrConnectionClosed}, 100000)
	cfg := testDispatcherConfig()
	cfg.sendTimeout = 100 * time.Millisecond
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("k", "k-1"))
	res := rec.wait(1)[0]
	assert.ErrorIs(t, res.err, ErrTimeout)
	assert.NotErrorIs(t, res.err, ErrNotConnected, "the send fails with a single category")
	assert.Contains(t, res.err.Error(), internal.ErrConnectionClosed.Error(), "the error tells the creation failure")
	assert.Greater(t, fs.creationCount(1), 1, "the creation was retried while the send waited")

	awaitWorkerStopped(t, d, 1)
	n := fs.creationCount(1)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, n, fs.creationCount(1), "the creation is not retried once no send waits")
}

func TestDispatcherCloseStopsCreationRetries(t *testing.T) {
	fs := newFakeSenders()
	fs.failNext[1] = slices.Repeat([]error{internal.ErrConnectionClosed}, 100000)
	d := newDispatcher(&segmentRouter{}, fs.create, testDispatcherConfig())
	d.applyLayout(dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("k", "k-1"))
	require.Eventually(t, func() bool { return fs.creationCount(1) >= 3 }, 5*time.Second, time.Millisecond,
		"the creation is retried while the send waits")
	d.close()
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrAlreadyClosed)

	awaitWorkerStopped(t, d, 1)
	n := fs.creationCount(1)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, n, fs.creationCount(1), "close stops the creation retries")
}

// TestDispatcherLayoutChangeEndsCreationBackoff covers a segment that is split while the creation
// of its producer backs off after a failure: the waiting sends go to the new segments at once,
// without waiting for the backoff.
func TestDispatcherLayoutChangeEndsCreationBackoff(t *testing.T) {
	fs := newFakeSenders()
	fs.failNext[1] = []error{internal.ErrConnectionClosed}
	cfg := testDispatcherConfig()
	cfg.createRetryInitial, cfg.createRetryMax = time.Hour, time.Hour
	l1 := dispatchLayout(1, dispatchSegment(1, 0, 0xffff))
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, l1)
	rec := newRecorder(t)

	keys := splitKeys(t)
	for i, key := range keys {
		d.submit(context.Background(), rec.send(key, fmt.Sprintf("%s-%d", key, i)))
	}
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.segs[1] != nil && d.segs[1].createBackoff != nil
	}, 5*time.Second, time.Millisecond, "the worker backs off after the failed creation")

	d.applyLayout(l2)
	completed := make([]string, 0, len(keys))
	for _, res := range rec.wait(len(keys)) {
		require.NoError(t, res.err, res.payload)
		assert.Equal(t, segmentFor(t, l2, res.key), res.segment, "key %s", res.key)
		completed = append(completed, res.payload)
	}
	assertPerKeyOrder(t, completed, "completion")
	assert.Equal(t, 1, fs.creationCount(1), "the producer of the split segment is not created again")
}

func TestIsRetriableCreationError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"connection closed", internal.ErrConnectionClosed, true},
		{"request timed out", internal.ErrRequestTimeOut, true},
		{"service not ready", fromV4Error(errors.New("server error: ServiceNotReady: x")), true},
		{"too many requests", errors.New("server error: TooManyRequests: x"), true},
		{"untyped transport failure", errors.New("connection error"), true},
		{"authorization", errors.New("server error: AuthorizationError: x"), false},
		{"topic not found", fromV4Error(errors.New("server error: TopicNotFound: x")), false},
		{"producer busy", errors.New("server error: ProducerBusy: x"), false},
		{"incompatible schema", errors.New("server error: IncompatibleSchema: x"), false},
		{"segment gone", errors.Join(pulsar.ErrTopicTerminated, errors.New("x")), false},
		{"producer closed", errProducerClosed, false},
		{"canceled", context.Canceled, false},
		{"nil", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, isRetriableCreationError(tt.err))
		})
	}
}

func TestDispatcherEverySendGetsOneCallbackWhenRacingClose(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 2 {
			f.hold = true // these are still in flight when close closes the sender
		}
	}
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	d := newDispatcher(&segmentRouter{}, fs.create, testDispatcherConfig())
	d.applyLayout(l)
	rec := newRecorder(t)

	const senders, perSender = 8, 50
	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range perSender {
				d.submit(context.Background(), rec.send("", fmt.Sprintf("%d-%d", g, i)))
			}
		}()
	}
	close(start)
	time.Sleep(time.Millisecond)
	d.close()
	wg.Wait()

	results := rec.wait(senders * perSender) // the recorder fails the test on a second callback
	for _, res := range results {
		if res.err != nil {
			assert.ErrorIs(t, res.err, ErrAlreadyClosed, res.payload)
		}
	}
	rec.assertNoMoreResults()
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
}

func TestDispatcherIgnoresStaleLayouts(t *testing.T) {
	fs := newFakeSenders()
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0xffff))
	d := newTestDispatcher(t, fs, testDispatcherConfig(), l2)
	rec := newRecorder(t)

	// The initial layout can reach the dispatcher after a newer one, which must win.
	d.applyLayout(dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	d.submit(context.Background(), rec.send("k", "k-1"))
	res := rec.wait(1)[0]
	require.NoError(t, res.err)
	assert.Equal(t, int64(2), res.segment)
}

// fencedErr is the failure v4 gives the pending sends of a producer it closes because it was fenced.
var fencedErr = errors.Join(pulsar.ErrProducerFenced,
	errors.New("server error: ProducerFenced: fenced by a new producer"))

// firstCheckOnly runs the first retirement check after a millisecond and the others never, so that
// what happens to a parked send happens at the first check.
func firstCheckOnly(check int) time.Duration {
	if check == 1 {
		return time.Millisecond
	}
	return time.Hour
}

func TestDispatcherFailsFencedSegmentAtOnce(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		// v4 closes a fenced producer and fails its pending sends as fenced.
		f.hold, f.closeErr = true, fencedErr
	}
	d := newTestDispatcher(t, fs, neverExpire(testDispatcherConfig()), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("K", "K-1"))
	d.submit(context.Background(), rec.send("K", "K-2"))
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 2 },
		5*time.Second, time.Millisecond)

	// K-1 fails because the producer is closed, which parks it; closing the producer then reports
	// K-2 as fenced: the parked send must not wait for a layout.
	start := time.Now()
	fs.get(1).failOldest(pulsar.ErrProducerClosed)
	for _, res := range rec.wait(2) {
		assert.ErrorIs(t, res.err, ErrProducerBusy, res.payload)
	}
	d.submit(context.Background(), rec.send("K", "K-3"))
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrProducerBusy, "a new send to the fenced segment fails at once")
	assert.Less(t, time.Since(start), time.Second)
	assert.Equal(t, 1, fs.creationCount(1), "the fenced segment is not retried")
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
}

func TestDispatcherFencedReportAfterRetryFailsRetriedSends(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold, f.lateClose = true, true }
	d := newTestDispatcher(t, fs, neverExpire(testDispatcherConfig()), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("K", "K-1"))
	d.submit(context.Background(), rec.send("K", "K-2"))
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 2 },
		5*time.Second, time.Millisecond)

	// K-1 is parked, and closing the producer returns before v4 reports why it closed: K-2, which
	// the producer never answered, is parked too.
	fs.get(1).failOldest(pulsar.ErrProducerClosed)
	require.Eventually(t, func() bool { return d.waitingCount() == 2 }, 5*time.Second, time.Millisecond)
	rec.assertNoMoreResults()

	// v4 reports K-2 as fenced after all: the sends waiting for the segment fail.
	fs.get(1).deliverLate(fencedErr)
	for _, res := range rec.wait(2) {
		assert.ErrorIs(t, res.err, ErrProducerBusy, res.payload)
	}
	assert.Zero(t, d.waitingCount())
}

func TestDispatcherIdleFencedProducerFailsAtFirstCheck(t *testing.T) {
	busy := newError(CategoryProducerBusy, "exclusive access is held by another producer", nil)
	fs := newFakeSenders()
	fs.failNext[1] = []error{nil, busy} // the producer cannot be created again
	fs.configure = func(f *fakeSender) {
		// v4 closed the fenced producer while nothing was pending: a send only learns that it is closed.
		f.failErr = pulsar.ErrProducerClosed
	}
	cfg := testDispatcherConfig()
	cfg.retryDelay = firstCheckOnly
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("K", "K-1"))
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrProducerBusy)
	assert.Equal(t, 2, fs.creationCount(1), "the first retirement check created the producer again")

	d.submit(context.Background(), rec.send("K", "K-2"))
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrProducerBusy, "a new send to the fenced segment fails at once")
	assert.Equal(t, 2, fs.creationCount(1))
	assert.Equal(t, []ProducerAccessMode{ProducerAccessModeShared, ProducerAccessModeShared}, fs.creationModes(1),
		"a Shared producer probes with its own access mode")
}

func TestDispatcherClosedProducerOfSealedSegmentWaitsForLayout(t *testing.T) {
	terminated := fromV4Error(errors.New("server error: TopicTerminatedError: the topic is terminated"))
	fs := newFakeSenders()
	fs.failNext[1] = []error{nil, terminated}
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			f.failErr = pulsar.ErrProducerClosed // v4 closed the producer when the segment was sealed
		}
	}
	cfg := testDispatcherConfig()
	cfg.retryDelay = firstCheckOnly
	l1 := dispatchLayout(1, dispatchSegment(1, 0, 0xffff))
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, l1)
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("K", "K-1"))
	require.Eventually(t, func() bool { return fs.creationCount(1) == 2 }, 5*time.Second, time.Millisecond,
		"the first retirement check created the producer again")
	rec.assertNoMoreResults() // the segment is sealed: the send waits for the new layout
	assert.Equal(t, 1, d.waitingCount())

	d.applyLayout(l2)
	res := rec.wait(1)[0]
	require.NoError(t, res.err)
	assert.Equal(t, segmentFor(t, l2, "K"), res.segment)
}

func TestDispatcherReleasesParkedSendsOntoRecreatedProducer(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if fs.creationCount(1) == 1 {
			f.failErr = pulsar.ErrProducerClosed // only the first producer is closed
		}
	}
	cfg := testDispatcherConfig()
	cfg.retryDelay = firstCheckOnly
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("K", "K-1"))
	d.submit(context.Background(), rec.send("K", "K-2"))
	got := make([]string, 0, 3)
	for _, res := range rec.wait(2) {
		require.NoError(t, res.err, res.payload)
		got = append(got, res.payload)
	}
	d.submit(context.Background(), rec.send("K", "K-3"))
	res := rec.wait(1)[0]
	require.NoError(t, res.err)
	got = append(got, res.payload)

	assert.Equal(t, []string{"K-1", "K-2", "K-3"}, got)
	assert.Equal(t, 2, fs.creationCount(1))
	assert.Equal(t, []string{"K-1", "K-2", "K-3"}, fs.get(1).sentPayloads(), "the new producer got the parked sends")
}

func TestDispatcherRetriesSendsWhenSegmentCloseHangs(t *testing.T) {
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			f.hold, f.closeGate = true, hang // in flight, and closing it never returns
		}
	}
	cfg := testDispatcherConfig()
	cfg.closeTimeout = 50 * time.Millisecond
	l1 := dispatchLayout(1, dispatchSegment(1, 0, 0xffff))
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, l1)
	rec := newRecorder(t)

	keys := splitKeys(t)
	for i, key := range keys {
		d.submit(context.Background(), rec.send(key, fmt.Sprintf("%s-%d", key, i)))
	}
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == len(keys) },
		5*time.Second, time.Millisecond)

	d.applyLayout(l2)
	d.submit(context.Background(), rec.send(keys[0], keys[0]+"-99")) // held behind seg1's sends
	completed := make([]string, 0, len(keys)+1)
	for _, res := range rec.wait(len(keys) + 1) {
		require.NoError(t, res.err, res.payload)
		assert.Equal(t, segmentFor(t, l2, res.key), res.segment, "key %s", res.key)
		completed = append(completed, res.payload)
	}
	assertPerKeyOrder(t, completed, "completion")
}

func TestDispatcherCloseReturnsWhenSegmentCloseHangs(t *testing.T) {
	hang := make(chan struct{})
	defer close(hang)
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold, f.closeGate = true, hang }
	cfg := neverExpire(testDispatcherConfig())
	cfg.closeTimeout = 50 * time.Millisecond
	d := newDispatcher(&segmentRouter{}, fs.create, cfg)
	d.applyLayout(dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	rec := newRecorder(t)

	d.submit(context.Background(), rec.send("K", "K-1"))
	d.submit(context.Background(), rec.send("K", "K-2"))
	require.Eventually(t, func() bool { return fs.get(1) != nil && fs.get(1).heldCount() == 2 },
		5*time.Second, time.Millisecond)
	// K-1 is parked, and closing the producer hangs with K-2 in flight.
	fs.get(1).failOldest(pulsar.ErrTopicTerminated)
	require.Eventually(t, func() bool { return d.waitingCount() == 1 }, 5*time.Second, time.Millisecond)

	start := time.Now()
	d.close()
	assert.Less(t, time.Since(start), time.Second, "close does not wait for a producer that does not close")
	for _, res := range rec.wait(2) {
		assert.ErrorIs(t, res.err, ErrAlreadyClosed, res.payload)
	}
}

func TestDispatcherAttachFollowsLayoutChange(t *testing.T) {
	gate := make(chan struct{})
	fs := newFakeSenders()
	fs.gateFor = map[int64]chan struct{}{1: gate}
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeExclusive // attaches to the segments of a new layout at once
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))

	attached := make(chan error, 1)
	go func() { attached <- d.attach(context.Background()) }()
	require.Eventually(t, func() bool { return fs.creationCount(1) == 1 }, 5*time.Second, time.Millisecond)
	d.applyLayout(l2) // the segment is split while its producer is created
	close(gate)
	select {
	case err := <-attached:
		require.NoError(t, err, "attach moves on to the segments of the new layout")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "attach did not return")
	}
	assert.True(t, fs.get(1).isClosed(), "the producer of the split segment is closed")
	assert.Equal(t, 1, fs.creationCount(2))
	assert.Equal(t, 1, fs.creationCount(3))
}

func TestDispatcherAttachReturnsTypedErrors(t *testing.T) {
	boom := errors.New("boom")
	fs := newFakeSenders()
	fs.failNext[1] = []error{boom}
	d := newTestDispatcher(t, fs, testDispatcherConfig(), dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))

	err := d.attach(context.Background())
	var e *Error
	assert.ErrorAs(t, err, &e)
	assert.ErrorIs(t, err, boom)
}

// lowAndHighKeys returns a key that the first half of the ring owns and one the second half owns.
func lowAndHighKeys(t *testing.T) (low, high string) {
	t.Helper()
	for _, k := range splitKeys(t) {
		if h, _ := internal.ScalableKeyHashes(k); h < 0x8000 {
			low = k
		} else {
			high = k
		}
	}
	return low, high
}

func TestDispatcherFencedExclusiveProducerFailsEverySend(t *testing.T) {
	fs := newFakeSenders()
	fs.configure = func(f *fakeSender) { f.hold = true }
	cfg := neverExpire(testDispatcherConfig())
	cfg.accessMode = ProducerAccessModeExclusiveWithFencing
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, l)
	rec := newRecorder(t)

	low, high := lowAndHighKeys(t)
	d.submit(context.Background(), rec.send(low, low+"-1"))
	d.submit(context.Background(), rec.send(high, high+"-1"))
	d.submit(context.Background(), rec.send(high, high+"-2"))
	require.Eventually(t, func() bool {
		return fs.get(1) != nil && fs.get(1).heldCount() == 1 && fs.get(2) != nil && fs.get(2).heldCount() == 2
	}, 5*time.Second, time.Millisecond)
	// seg2's sends fail because its producer is closed: they are parked, and the new send of its
	// key is held behind them.
	fs.get(2).failOldest(pulsar.ErrProducerClosed)
	require.Eventually(t, func() bool { return d.waitingCount() == 2 }, 5*time.Second, time.Millisecond)
	d.submit(context.Background(), rec.send(high, high+"-3"))
	require.Equal(t, 3, d.waitingCount())
	creations := fs.totalCreations()

	// seg1 reports that the producer was fenced: every send of the producer fails at once, in
	// call order.
	start := time.Now()
	fs.get(1).failOldest(fencedErr)
	got := make([]string, 0, 4)
	for _, res := range rec.wait(4) {
		assert.ErrorIs(t, res.err, ErrProducerBusy, res.payload)
		got = append(got, res.payload)
	}
	assert.Equal(t, []string{low + "-1", high + "-1", high + "-2", high + "-3"}, got)
	assert.Zero(t, d.waitingCount())

	// The fenced producer stays fenced, also on the segments of a new layout, and creates no
	// segment producer any more.
	d.submit(context.Background(), rec.send(low, low+"-2"))
	d.submit(context.Background(), rec.send(high, high+"-4"))
	d.applyLayout(dispatchLayout(2, dispatchSegment(3, 0, 0x3fff), dispatchSegment(4, 0x4000, 0x7fff),
		dispatchSegment(2, 0x8000, 0xffff)))
	d.submit(context.Background(), rec.send(low, low+"-3"))
	d.submit(context.Background(), rec.send("", "keyless"))
	for _, res := range rec.wait(4) {
		assert.ErrorIs(t, res.err, ErrProducerBusy, res.payload)
	}
	assert.Less(t, time.Since(start), time.Second)
	rec.assertNoMoreResults()
	assert.Equal(t, creations, fs.totalCreations(), "a fenced producer creates no segment producer")
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
}

func TestDispatcherProbeOfExclusiveProducerDoesNotFence(t *testing.T) {
	busy := newError(CategoryProducerBusy, "exclusive access is held by another producer", nil)
	fs := newFakeSenders()
	fs.failNext[1] = []error{nil, busy} // another producer holds seg1 now
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			// v4 closed the fenced producer while nothing was pending.
			f.failErr = pulsar.ErrProducerClosed
		}
	}
	cfg := testDispatcherConfig()
	cfg.retryDelay = firstCheckOnly
	cfg.accessMode = ProducerAccessModeExclusiveWithFencing
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, l)
	rec := newRecorder(t)

	low, high := lowAndHighKeys(t)
	d.submit(context.Background(), rec.send(low, low+"-1"))
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrProducerBusy)
	// The probe asks for plain exclusive access: with fencing, it would take the segment back.
	assert.Equal(t, []ProducerAccessMode{ProducerAccessModeExclusiveWithFencing, ProducerAccessModeExclusive},
		fs.creationModes(1))

	d.submit(context.Background(), rec.send(high, high+"-1"))
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrProducerBusy, "the producer is fenced as a whole")
	assert.Zero(t, fs.creationCount(2), "a fenced producer creates no segment producer")
}

func TestDispatcherExclusiveProducerFencedWhenCreationFindsHolder(t *testing.T) {
	busy := newError(CategoryProducerBusy, "exclusive access is held by another producer", nil)
	fs := newFakeSenders()
	fs.failNext[1] = []error{busy}
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeExclusive
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, l)
	rec := newRecorder(t)

	low, high := lowAndHighKeys(t)
	d.submit(context.Background(), rec.send(low, low+"-1"))
	assert.ErrorIs(t, rec.wait(1)[0].err, ErrProducerBusy)
	d.submit(context.Background(), rec.send(high, high+"-1"))
	d.submit(context.Background(), rec.send(low, low+"-2"))
	for _, res := range rec.wait(2) {
		assert.ErrorIs(t, res.err, ErrProducerBusy, res.payload)
	}
	assert.Equal(t, 1, fs.creationCount(1), "a fenced producer does not retry the creation")
	assert.Zero(t, fs.creationCount(2))
}

// exclusiveBroker models how the broker grants exclusive access to segments: a segment has at most
// one producer; a WaitForExclusive creation waits, in arrival order, until the segment is free or
// its ctx ends, and any other creation of a held segment fails with ProducerBusy. disconnect models
// the reconnection of a producer that held a segment.
type exclusiveBroker struct {
	mu      sync.Mutex
	holder  map[int64]string           // the owner of the producer of each segment that has one
	held    map[int64]*exclusiveSender // that producer, unless the test set holder itself
	waiting map[int64][]*exclusiveWaiter
	// configure, when set, configures the fake sender of each producer created
	configure func(owner string, f *fakeSender)
}

// exclusiveWaiter is a producer that waits for a segment: a creation, or a producer that
// reconnects, which takes the segment back once it is granted.
type exclusiveWaiter struct {
	sender  *exclusiveSender
	granted chan struct{} // closed once the waiter holds the segment
}

func newExclusiveBroker() *exclusiveBroker {
	return &exclusiveBroker{holder: make(map[int64]string), held: make(map[int64]*exclusiveSender),
		waiting: make(map[int64][]*exclusiveWaiter)}
}

// creator returns the create function of a dispatcher whose producers belong to owner. gate, when
// set, runs before each creation, with the id of its segment; the creation fails with the error it
// returns, if any.
func (b *exclusiveBroker) creator(owner string, gate func(segmentID int64) error) createFunc {
	return func(ctx context.Context, seg segment, o createOptions) (segmentSender, error) {
		mode, lost := o.mode, o.lost
		if gate != nil {
			if err := gate(seg.id); err != nil {
				return nil, err
			}
		}
		b.mu.Lock()
		s := b.newSenderLocked(owner, seg, lost)
		if _, held := b.holder[seg.id]; !held {
			b.holder[seg.id], b.held[seg.id] = owner, s
			b.mu.Unlock()
			return s, nil
		}
		if mode != ProducerAccessModeWaitForExclusive {
			b.mu.Unlock()
			return nil, newError(CategoryProducerBusy, "the segment is held by another producer", nil)
		}
		w := b.waitLocked(s)
		b.mu.Unlock()
		select {
		case <-w.granted:
			return s, nil
		case <-ctx.Done():
			b.mu.Lock()
			defer b.mu.Unlock()
			select {
			case <-w.granted: // granted meanwhile: give the segment back
				b.releaseLocked(seg.id, owner)
			default:
				b.withdrawLocked(s)
			}
			return nil, ctx.Err()
		}
	}
}

// newSenderLocked returns a producer of seg that owner holds once the broker grants it: it sends at
// once, unless configure says otherwise, and closing it releases the segment or withdraws its wait.
func (b *exclusiveBroker) newSenderLocked(owner string, seg segment, lost func()) *exclusiveSender {
	f := &fakeSender{seg: seg}
	if b.configure != nil {
		b.configure(owner, f)
	}
	return &exclusiveSender{fakeSender: f, b: b, owner: owner, lost: lost}
}

// waitLocked queues s for its segment.
func (b *exclusiveBroker) waitLocked(s *exclusiveSender) *exclusiveWaiter {
	w := &exclusiveWaiter{sender: s, granted: make(chan struct{})}
	s.waiter = w
	b.waiting[s.seg.id] = append(b.waiting[s.seg.id], w)
	return w
}

// withdrawLocked removes s from the queue of its segment, as the broker drops a waiting producer
// that is closed.
func (b *exclusiveBroker) withdrawLocked(s *exclusiveSender) {
	if s.waiter == nil {
		return
	}
	w := s.waiter
	s.waiter = nil
	b.waiting[s.seg.id] = slices.DeleteFunc(b.waiting[s.seg.id], func(o *exclusiveWaiter) bool { return o == w })
}

// releaseLocked frees seg if owner holds it, and grants it to the oldest waiter.
func (b *exclusiveBroker) releaseLocked(seg int64, owner string) {
	if b.holder[seg] != owner {
		return
	}
	delete(b.holder, seg)
	delete(b.held, seg)
	if ws := b.waiting[seg]; len(ws) > 0 {
		w := ws[0]
		b.waiting[seg] = ws[1:]
		w.sender.waiter = nil
		b.holder[seg], b.held[seg] = w.sender.owner, w.sender
		close(w.granted)
	}
}

// disconnect drops the connection of the producer that holds seg: the broker frees seg and grants
// it to the oldest waiter, and the producer reconnects. If seg is still free, the producer takes it
// back at once; otherwise it waits for it, and calls the lost function of its creation. disconnect
// reports whether the producer waits.
func (b *exclusiveBroker) disconnect(seg int64) bool {
	b.mu.Lock()
	s := b.held[seg]
	if s == nil {
		b.mu.Unlock()
		panic(fmt.Sprintf("no producer holds segment %d", seg))
	}
	b.releaseLocked(seg, s.owner)
	if _, taken := b.holder[seg]; !taken {
		b.holder[seg], b.held[seg] = s.owner, s
		b.mu.Unlock()
		return false
	}
	b.waitLocked(s)
	b.mu.Unlock()
	if s.lost != nil {
		s.lost()
	}
	return true
}

// holderOf returns the owner of the producer of seg, or "".
func (b *exclusiveBroker) holderOf(seg int64) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.holder[seg]
}

// senderOf returns the producer that holds seg, or nil.
func (b *exclusiveBroker) senderOf(seg int64) *exclusiveSender {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.held[seg]
}

// waitersOf returns the owners waiting for seg, in arrival order.
func (b *exclusiveBroker) waitersOf(seg int64) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	owners := make([]string, 0, len(b.waiting[seg]))
	for _, w := range b.waiting[seg] {
		owners = append(owners, w.sender.owner)
	}
	return owners
}

// otherWaitsFor starts a WaitForExclusive creation of the producer of seg by the owner "other", and
// returns the channel that receives the producer once the broker grants seg.
func (b *exclusiveBroker) otherWaitsFor(t *testing.T, seg segment) <-chan segmentSender {
	t.Helper()
	ch := make(chan segmentSender, 1)
	go func() {
		s, err := b.creator("other", nil)(context.Background(), seg,
			createOptions{mode: ProducerAccessModeWaitForExclusive})
		assert.NoError(t, err)
		ch <- s
	}()
	return ch
}

type exclusiveSender struct {
	*fakeSender
	b      *exclusiveBroker
	owner  string
	lost   func()
	waiter *exclusiveWaiter // set while it waits for its segment; guarded by b.mu
}

func (s *exclusiveSender) Close() {
	s.fakeSender.Close()
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	if s.b.held[s.seg.id] == s {
		s.b.releaseLocked(s.seg.id, s.owner)
	}
	s.b.withdrawLocked(s)
}

// awaitAttach returns the outcome of an attach that reports on ch, or fails the test with msg after
// 5 seconds.
func awaitAttach(t *testing.T, ch <-chan error, msg string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		require.FailNow(t, msg)
		return nil
	}
}

// TestDispatcherWaitForExclusiveAcquiresSegmentsInOrder covers two WaitForExclusive producers that
// contend for the two segments of a topic, with their creations timed so that each would take a
// different segment first if they created their segment producers at once: then each would wait
// for the segment the other holds, forever. Since every producer acquires the segments one at a
// time, in ascending segment id, one of them takes both, and the other waits for the first one, and
// takes both once the first is closed.
func TestDispatcherWaitForExclusiveAcquiresSegmentsInOrder(t *testing.T) {
	b := newExclusiveBroker()
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeWaitForExclusive
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
	// awaitHolder waits until owner holds seg, or for 300 ms at most.
	awaitHolder := func(seg int64, owner string) {
		for deadline := time.Now().Add(300 * time.Millisecond); time.Now().Before(deadline); {
			if b.holderOf(seg) == owner {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	// p1 creates the producer of segment 2 once p2 holds it, and p2 the producer of segment 1 once
	// p1 holds it.
	d1 := newDispatcher(&segmentRouter{}, b.creator("p1", func(seg int64) error {
		if seg == 2 {
			awaitHolder(2, "p2")
		}
		return nil
	}), cfg)
	d2 := newDispatcher(&segmentRouter{}, b.creator("p2", func(seg int64) error {
		if seg == 1 {
			awaitHolder(1, "p1")
		}
		return nil
	}), cfg)
	d1.applyLayout(l)
	d2.applyLayout(l)
	t.Cleanup(d1.close)
	t.Cleanup(d2.close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	attached1, attached2 := make(chan error, 1), make(chan error, 1)
	go func() { attached1 <- d1.attach(ctx) }()
	require.Eventually(t, func() bool { return b.holderOf(1) == "p1" }, 5*time.Second, time.Millisecond)
	go func() { attached2 <- d2.attach(ctx) }()

	require.NoError(t, awaitAttach(t, attached1, "p1 did not attach"), "p1 takes both segments")
	assert.Equal(t, "p1", b.holderOf(1))
	assert.Equal(t, "p1", b.holderOf(2))
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"p2"}) },
		5*time.Second, time.Millisecond, "p2 waits for the first segment")
	assert.Empty(t, b.waitersOf(2), "p2 waits for no other segment meanwhile")
	select {
	case err := <-attached2:
		require.FailNow(t, "p2 attached while p1 holds the segments", "%v", err)
	case <-time.After(50 * time.Millisecond):
	}

	d1.close()
	require.NoError(t, awaitAttach(t, attached2, "p2 did not attach after p1 closed"),
		"p2 takes both segments once p1 is closed")
	assert.Equal(t, "p2", b.holderOf(1))
	assert.Equal(t, "p2", b.holderOf(2))
}

// TestDispatcherClosingWaiterReleasesSegments covers a WaitForExclusive producer whose attach ends
// with its ctx while it holds the first segment and waits for the second: closing it, as
// NewProducer does, releases the segment it holds and withdraws its wait for the other one.
func TestDispatcherClosingWaiterReleasesSegments(t *testing.T) {
	b := newExclusiveBroker()
	b.holder[2] = "blocker"
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeWaitForExclusive
	d := newDispatcher(&segmentRouter{}, b.creator("p", nil), cfg)
	d.applyLayout(dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff)))
	t.Cleanup(d.close)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	assert.ErrorIs(t, d.attach(ctx), context.DeadlineExceeded)
	assert.Equal(t, "p", b.holderOf(1), "the producer took the first segment")
	assert.Equal(t, []string{"p"}, b.waitersOf(2), "and waits for the second")

	d.close()
	assert.Empty(t, b.holderOf(1), "closing released the segment it held")
	require.Eventually(t, func() bool { return len(b.waitersOf(2)) == 0 }, 5*time.Second, time.Millisecond,
		"closing withdrew the wait for the segment it did not hold")
	b.mu.Lock()
	b.releaseLocked(2, "blocker")
	b.mu.Unlock()
	assert.Empty(t, b.holderOf(2), "nobody takes the segment that the blocker released")
}

// TestDispatcherExclusiveCreationFailureKeepsOrder covers a WaitForExclusive producer whose creation
// of the producer of a new segment fails in a way that can be retried, after a split: it does not
// take the segment with the larger id meanwhile, which would make it hold that segment while it
// waits for the other one, which another producer may take first. A later send to the segment with
// the larger id creates the producer of the other one first.
func TestDispatcherExclusiveCreationFailureKeepsOrder(t *testing.T) {
	b := newExclusiveBroker()
	timeout := newError(CategoryTimeout, "the creation of the producer timed out", nil)
	var failed atomic.Bool
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeWaitForExclusive
	d := newDispatcher(&segmentRouter{}, b.creator("p", func(seg int64) error {
		if seg == 2 && failed.CompareAndSwap(false, true) {
			return timeout
		}
		return nil
	}), cfg)
	d.applyLayout(dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	t.Cleanup(d.close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, d.attach(ctx))

	// Segment 1 splits into 2 and 3: the producers of both are created at once, and the creation
	// of the producer of 2 fails.
	l2 := dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d.applyLayout(l2)
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return failed.Load() && !d.acquiring
	}, 5*time.Second, time.Millisecond, "the creations after the split end")
	require.Empty(t, b.holderOf(3), "the producer does not take segment 3 while it lacks segment 2")

	// Another producer takes both segments.
	d2 := newDispatcher(&segmentRouter{}, b.creator("p2", nil), cfg)
	d2.applyLayout(l2)
	t.Cleanup(d2.close)
	attachCtx, cancelAttach := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelAttach()
	require.NoError(t, d2.attach(attachCtx), "the other producer takes both segments")

	// A send of the first producer to segment 3 waits for segment 2 first, holding no segment.
	rec := newRecorder(t)
	_, high := lowAndHighKeys(t)
	d.submit(context.Background(), rec.send(high, high+"-1"))
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(2), []string{"p"}) },
		5*time.Second, time.Millisecond, "the producer waits for segment 2")
	assert.Empty(t, b.waitersOf(3), "and not for segment 3")

	d2.close()
	res := rec.wait(1)[0]
	require.NoError(t, res.err)
	assert.Equal(t, int64(3), res.segment)
	assert.Equal(t, "p", b.holderOf(2))
	assert.Equal(t, "p", b.holderOf(3))
}

// TestDispatcherExclusiveAttachReportsFirstFailure covers an exclusive producer whose creation of
// the segment with the smallest id fails, when the hash ranges order the segments otherwise: attach
// reports that failure, not the failure of the creation that waited for it.
func TestDispatcherExclusiveAttachReportsFirstFailure(t *testing.T) {
	boom := newError(CategoryTimeout, "boom", nil)
	fs := newFakeSenders()
	fs.failNext[3] = []error{boom}
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeExclusive
	l := dispatchLayout(1, dispatchSegment(5, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff))
	d := newTestDispatcher(t, fs, cfg, l)

	err := d.attach(context.Background())
	assert.ErrorIs(t, err, boom)
	assert.Zero(t, fs.creationCount(5), "segment 5 is not created while segment 3 lacks its producer")
}

// TestDispatcherExclusiveTimeoutNamesTheMissingLowerSegment covers a send that waits behind a
// segment with a smaller id whose producer cannot be created: the producer of its own segment is
// not created meanwhile, and the timeout error of the send names that failure, which the creation
// backoff of its segment also logs.
func TestDispatcherExclusiveTimeoutNamesTheMissingLowerSegment(t *testing.T) {
	denied := newError(CategoryAuthorization, "not authorized to produce on segment 2", nil)
	fs := newFakeSenders()
	fs.failNext[2] = slices.Repeat([]error{denied}, 10000)
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeExclusive
	cfg.sendTimeout = 300 * time.Millisecond
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	require.NoError(t, d.attach(context.Background()))
	// Segment 1 splits into 2 and 3, and the producer of 2 cannot be created.
	d.applyLayout(dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff)))
	rec := newRecorder(t)
	_, high := lowAndHighKeys(t)

	d.submit(context.Background(), rec.send(high, high+"-1"))
	var createErr error
	assert.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		if x := d.segs[3]; x != nil {
			createErr = x.createErr
		}
		return createErr != nil
	}, 5*time.Second, time.Millisecond, "the creation backoff of segment 3 has an error to log")
	assert.ErrorContains(t, createErr, "segment 2")
	assert.ErrorContains(t, createErr, denied.Error())

	err := rec.wait(1)[0].err
	assert.ErrorIs(t, err, ErrTimeout)
	assert.ErrorContains(t, err, "waiting for the producer of segment 2")
	assert.ErrorContains(t, err, denied.Error(), "the timeout names why the producer of segment 2 is missing")
	assert.Zero(t, fs.creationCount(3), "segment 3 is not created while segment 2 lacks its producer")
}

// TestFailQueuedAboveKeepsTheCauseOutOfTheCreationError covers a creation that fails because the
// producer of a segment with a smaller id could not be created, as when that segment was sealed: the
// creation's error stays one that is retried after a backoff, and never looks like a segment that is
// gone, while the segment records the cause for the logs and the timeout of its sends.
func TestFailQueuedAboveKeepsTheCauseOutOfTheCreationError(t *testing.T) {
	d := newDispatcher(&segmentRouter{}, newFakeSenders().create, waitForExclusiveConfig())
	x := &segState{seg: dispatchSegment(3, 0, 0xffff), kick: make(chan struct{}, 1)}
	c := &creation{kind: createForSends, ready: make(chan struct{})}
	x.creation = c
	d.acquireQueue = []queuedCreation{{x: x, c: c}}
	gone := errors.Join(pulsar.ErrTopicTerminated, errors.New("the segment is sealed"))

	d.mu.Lock()
	d.failQueuedAboveLocked(&segState{seg: dispatchSegment(2, 0, 0xffff)}, gone)
	d.mu.Unlock()
	<-c.ready
	assert.True(t, isRetriableCreationError(c.err), "a send that waits for the creation retries it after a backoff")
	assert.False(t, isSegmentGone(c.err))
	assert.ErrorIs(t, x.createErr, pulsar.ErrTopicTerminated, "the segment records the cause")
	assert.Nil(t, x.creation)
	assert.Empty(t, d.acquireQueue)
}

// TestDispatcherProbeIsNotOrderedBehindMissingLowerSegment covers the probe of a retiring segment
// while a segment with a smaller id lacks its producer. A probe asks for plain exclusive access and
// never waits, so it does not create the missing segment first, nor fail because that creation
// fails: it creates the producer of its segment, and the parked send moves to it.
func TestDispatcherProbeIsNotOrderedBehindMissingLowerSegment(t *testing.T) {
	timeout := newError(CategoryTimeout, "the creation of the producer timed out", nil)
	fs := newFakeSenders()
	// Segment 1 is created once, and then never again.
	fs.failNext[1] = append([]error{nil}, slices.Repeat([]error{timeout}, 10000)...)
	created := make(map[int64]int)
	fs.configure = func(f *fakeSender) {
		// The first producer of each segment finds that v4 closed it.
		created[f.seg.id]++
		if created[f.seg.id] == 1 {
			f.failErr = pulsar.ErrProducerClosed
		}
	}
	var expireParked atomic.Bool
	cfg := waitForExclusiveConfig()
	cfg.maxAttempts = 2
	cfg.retryDelay = func(check int) time.Duration {
		if check == 1 || expireParked.Load() {
			return time.Millisecond
		}
		return time.Hour
	}
	d := newTestDispatcher(t, fs, cfg, twoSegmentLayout())
	require.NoError(t, d.attach(context.Background()))
	rec := newRecorder(t)
	low, high := lowAndHighKeys(t)

	// Segment 1 retires, its probe fails, and its parked send fails at the second check: it is left
	// without a producer.
	expireParked.Store(true)
	d.submit(context.Background(), rec.send(low, low+"-1"))
	require.Error(t, rec.wait(1)[0].err)
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.missingLocked(d.segs[1])
	}, 5*time.Second, time.Millisecond, "segment 1 lacks its producer")
	creations1 := fs.creationCount(1)

	// Segment 2 retires: its parked send waits for the probe, which the second check does not end.
	expireParked.Store(false)
	d.submit(context.Background(), rec.send(high, high+"-1"))
	res := rec.wait(1)[0]
	require.NoError(t, res.err, "the parked send moves to the producer that the probe created")
	assert.Equal(t, int64(2), res.segment)
	assert.Equal(t, []ProducerAccessMode{ProducerAccessModeWaitForExclusive, ProducerAccessModeExclusive},
		fs.creationModes(2), "the probe asks for plain exclusive access")
	assert.Equal(t, creations1, fs.creationCount(1), "the probe does not create segment 1 first")
}

// TestDispatcherKicksWaiterWhenLowerSegmentGetsItsProducer covers a send whose segment waits, after
// a creation backoff, for a segment with a smaller id that lacked its producer: once that segment
// gets its producer, the producer of the waiting segment is created at once, instead of after the
// backoff, which can last up to 30 seconds.
func TestDispatcherKicksWaiterWhenLowerSegmentGetsItsProducer(t *testing.T) {
	timeout := newError(CategoryTimeout, "the creation of the producer timed out", nil)
	fs := newFakeSenders()
	fs.failNext[2] = []error{timeout, timeout}
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeExclusive
	cfg.createRetryInitial, cfg.createRetryMax = time.Minute, time.Minute
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	require.NoError(t, d.attach(context.Background()))
	// Segment 1 splits into 2 and 3, and the creation of the producer of 2 fails.
	d.applyLayout(dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff)))
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return fs.creationCount(2) == 1 && !d.acquiring
	}, 5*time.Second, time.Millisecond, "the creations after the split end")
	rec := newRecorder(t)
	low, high := lowAndHighKeys(t)

	// A send to segment 3 waits for segment 2, whose creation fails again: segment 3 backs off.
	d.submit(context.Background(), rec.send(high, high+"-1"))
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return fs.creationCount(2) == 2 && d.segs[3].createBackoff != nil
	}, 5*time.Second, time.Millisecond, "segment 3 backs off")

	// A send to segment 2 creates its producer: segment 3 does not wait out its backoff.
	start := time.Now()
	d.submit(context.Background(), rec.send(low, low+"-1"))
	for _, res := range rec.wait(2) {
		require.NoError(t, res.err, res.payload)
	}
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, 1, fs.creationCount(3))
}

// TestDispatcherWakesSegmentWhoseProducerIsCreatedForAnother covers a segment whose own worker backs
// off after its creation failed, when the creation of a segment with a larger id creates its
// producer first, as it lacks one: the worker of the segment hands its send off at once, instead of
// after its backoff, which can last up to 30 seconds.
func TestDispatcherWakesSegmentWhoseProducerIsCreatedForAnother(t *testing.T) {
	timeout := newError(CategoryTimeout, "the creation of the producer timed out", nil)
	fs := newFakeSenders()
	fs.failNext[2] = []error{timeout, timeout}
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeExclusive
	cfg.createRetryInitial, cfg.createRetryMax = time.Minute, time.Minute
	d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
	require.NoError(t, d.attach(context.Background()))
	// Segment 1 splits into 2 and 3, and the creation of the producer of 2 fails.
	d.applyLayout(dispatchLayout(2, dispatchSegment(2, 0, 0x7fff), dispatchSegment(3, 0x8000, 0xffff)))
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return fs.creationCount(2) == 1 && !d.acquiring
	}, 5*time.Second, time.Millisecond, "the creations after the split end")
	rec := newRecorder(t)
	low, high := lowAndHighKeys(t)

	// A send to segment 2 fails to create its producer again: segment 2 backs off.
	d.submit(context.Background(), rec.send(low, low+"-1"))
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return fs.creationCount(2) == 2 && d.segs[2].createBackoff != nil
	}, 5*time.Second, time.Millisecond, "segment 2 backs off")

	// A send to segment 3 creates the producer of segment 2 first: segment 2 does not wait out its
	// backoff.
	start := time.Now()
	d.submit(context.Background(), rec.send(high, high+"-1"))
	for _, res := range rec.wait(2) {
		require.NoError(t, res.err, res.payload)
	}
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, 3, fs.creationCount(2))
	assert.Equal(t, 1, fs.creationCount(3))
}

// TestDispatcherCloseEndsAttachWaitingForExclusiveAccess covers a producer that is closed, as by
// its client, while NewProducer waits for exclusive access: the wait ends at once, and attach
// reports that the producer is closed.
func TestDispatcherCloseEndsAttachWaitingForExclusiveAccess(t *testing.T) {
	b := newExclusiveBroker()
	b.holder[1] = "blocker"
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeWaitForExclusive
	d := newDispatcher(&segmentRouter{}, b.creator("p", nil), cfg)
	d.applyLayout(dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff)))
	t.Cleanup(d.close)

	attached := make(chan error, 1)
	go func() { attached <- d.attach(context.Background()) }()
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"p"}) },
		5*time.Second, time.Millisecond, "the producer waits for the first segment")
	assert.Empty(t, b.waitersOf(2), "and for no other one meanwhile")
	assert.Empty(t, b.holderOf(2), "nor holds any other one")

	d.close()
	assert.ErrorIs(t, awaitAttach(t, attached, "attach did not return after close"), ErrAlreadyClosed)
	assert.Empty(t, b.waitersOf(1), "closing withdrew the wait")
	assert.Empty(t, b.holderOf(2))
}

func waitForExclusiveConfig() dispatcherConfig {
	cfg := testDispatcherConfig()
	cfg.accessMode = ProducerAccessModeWaitForExclusive
	return cfg
}

func twoSegmentLayout() *segmentLayout {
	return dispatchLayout(1, dispatchSegment(1, 0, 0x7fff), dispatchSegment(2, 0x8000, 0xffff))
}

// attachedDispatcher returns a dispatcher with cfg whose producers belong to owner, attached to
// every segment of l.
func attachedDispatcher(t *testing.T, b *exclusiveBroker, owner string, cfg dispatcherConfig,
	l *segmentLayout) *dispatcher {
	t.Helper()
	d := newDispatcher(&segmentRouter{}, b.creator(owner, nil), cfg)
	d.applyLayout(l)
	t.Cleanup(d.close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, d.attach(ctx))
	return d
}

// awaitGranted returns the producer that ch receives once the broker grants its segment.
func awaitGranted(t *testing.T, ch <-chan segmentSender) segmentSender {
	t.Helper()
	select {
	case s := <-ch:
		return s
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the segment was not granted")
		return nil
	}
}

// holdFirstSenders makes the first producer that owner creates for each segment hold its sends
// until it is closed, and every later one send at once.
func holdFirstSenders(b *exclusiveBroker, owner string) {
	created := make(map[int64]int)
	b.configure = func(o string, f *fakeSender) {
		if o == owner {
			created[f.seg.id]++
			f.hold = created[f.seg.id] == 1
		}
	}
}

// TestDispatcherWaitForExclusiveReconnectReleasesHigherSegments covers the reconnection of the
// producer of a segment, which the ascending order of the creations does not govern. p1 holds
// segments 1 and 2, and p2 waits in NewProducer for segment 1. p1's connection for segment 1 drops:
// the broker grants segment 1 to p2, which then waits for segment 2, and p1's producer of segment 1
// reconnects and must wait for segment 1 again, so that each producer would hold a segment that the
// other waits for. p1 withdraws that wait and releases segment 2 instead: p2 takes both segments,
// and p1 waits for segment 1, and takes both back, in ascending order, once p2 closes.
func TestDispatcherWaitForExclusiveReconnectReleasesHigherSegments(t *testing.T) {
	b := newExclusiveBroker()
	l := twoSegmentLayout()
	attachedDispatcher(t, b, "p1", waitForExclusiveConfig(), l)
	d2 := newDispatcher(&segmentRouter{}, b.creator("p2", nil), waitForExclusiveConfig())
	d2.applyLayout(l)
	t.Cleanup(d2.close)
	attached2 := make(chan error, 1)
	go func() { attached2 <- d2.attach(context.Background()) }()
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"p2"}) },
		5*time.Second, time.Millisecond, "p2 waits for segment 1")

	require.True(t, b.disconnect(1), "p1's producer of segment 1 waits for it again")
	require.NoError(t, awaitAttach(t, attached2,
		"p2 did not attach: each producer holds a segment that the other waits for"))
	assert.Equal(t, "p2", b.holderOf(1))
	assert.Equal(t, "p2", b.holderOf(2))
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"p1"}) },
		5*time.Second, time.Millisecond, "p1 waits for segment 1 again")
	assert.Empty(t, b.waitersOf(2), "and not for segment 2 meanwhile")

	d2.close()
	require.Eventually(t, func() bool { return b.holderOf(1) == "p1" && b.holderOf(2) == "p1" },
		5*time.Second, time.Millisecond, "p1 takes both segments back once p2 closes")
	assert.Empty(t, b.waitersOf(1))
}

// TestDispatcherWaitForExclusiveReconnectKeepsLowerSegments covers a producer that holds segments
// 1, 2 and 3, and loses segment 2 on a reconnection to a producer that waited for it: it releases
// segments 2 and 3, keeps segment 1, and waits for segment 2 only. Once segment 2 is free, it takes
// segments 2 and 3 back.
func TestDispatcherWaitForExclusiveReconnectKeepsLowerSegments(t *testing.T) {
	b := newExclusiveBroker()
	l := dispatchLayout(1, dispatchSegment(1, 0, 0x5554), dispatchSegment(2, 0x5555, 0xaaa9),
		dispatchSegment(3, 0xaaaa, 0xffff))
	attachedDispatcher(t, b, "p", waitForExclusiveConfig(), l)
	first := b.senderOf(1)
	other := b.otherWaitsFor(t, l.active[1])
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(2), []string{"other"}) },
		5*time.Second, time.Millisecond, "the other producer waits for segment 2")

	require.True(t, b.disconnect(2), "p's producer of segment 2 waits for it again")
	require.Eventually(t, func() bool { return b.holderOf(3) == "" }, 5*time.Second, time.Millisecond,
		"p releases segment 3")
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(2), []string{"p"}) },
		5*time.Second, time.Millisecond, "p waits for segment 2 again")
	assert.Equal(t, "other", b.holderOf(2))
	assert.Empty(t, b.waitersOf(3), "p does not wait for segment 3 meanwhile")
	assert.Same(t, first, b.senderOf(1), "p keeps its producer of segment 1")
	assert.False(t, first.isClosed())

	awaitGranted(t, other).Close()
	require.Eventually(t, func() bool { return b.holderOf(2) == "p" && b.holderOf(3) == "p" },
		5*time.Second, time.Millisecond, "p takes segments 2 and 3 back")
	assert.Same(t, first, b.senderOf(1))
}

// TestDispatcherWaitForExclusiveReleasesHigherSegmentsBeforeRecreatingLower covers a producer that
// lacks the producer of a segment while it holds one with a larger id: v4 closed the producer of
// segment 1, and its retirement ended without a new producer, since no send waited for it. When a
// send needs segment 1 again, which another producer holds by then, the producer releases segment 2
// before it waits for segment 1, and takes both back once segment 1 is free.
func TestDispatcherWaitForExclusiveReleasesHigherSegmentsBeforeRecreatingLower(t *testing.T) {
	b := newExclusiveBroker()
	l := twoSegmentLayout()
	cfg := waitForExclusiveConfig()
	cfg.maxAttempts = 1 // a send whose segment is gone fails at once, so nothing waits for segment 1
	d := attachedDispatcher(t, b, "p", cfg, l)
	other := b.otherWaitsFor(t, l.active[0])
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"other"}) },
		5*time.Second, time.Millisecond, "the other producer waits for segment 1")
	rec := newRecorder(t)
	low, _ := lowAndHighKeys(t)

	// A send finds that v4 closed the producer of segment 1: segment 1 retires and closes it, which
	// grants segment 1 to the other producer, and ends its retirement without a producer.
	s1 := b.senderOf(1)
	s1.mu.Lock()
	s1.failErr = pulsar.ErrProducerClosed
	s1.mu.Unlock()
	d.submit(context.Background(), rec.send(low, low+"-1"))
	require.Error(t, rec.wait(1)[0].err)
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		x := d.segs[1]
		return b.holderOf(1) == "other" && !x.retiring && x.sender == nil && x.creation == nil
	}, 5*time.Second, time.Millisecond, "segment 1 retired without a producer")
	assert.Equal(t, "p", b.holderOf(2))

	d.submit(context.Background(), rec.send(low, low+"-2"))
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"p"}) },
		5*time.Second, time.Millisecond, "p waits for segment 1")
	require.Eventually(t, func() bool { return b.holderOf(2) == "" }, 5*time.Second, time.Millisecond,
		"p released segment 2 before it waited for segment 1")

	awaitGranted(t, other).Close()
	res := rec.wait(1)[0]
	require.NoError(t, res.err)
	assert.Equal(t, int64(1), res.segment)
	require.Eventually(t, func() bool { return b.holderOf(1) == "p" && b.holderOf(2) == "p" },
		5*time.Second, time.Millisecond, "p takes both segments back")
}

// TestDispatcherReleasedSegmentsHoldSendsUntilReacquired covers the sends of a producer that loses
// segment 1 on a reconnection: the sends that its producers of segments 1 and 2 had not completed,
// and those made meanwhile, wait until the producer has taken both segments back, and then complete
// there, in order for each key.
func TestDispatcherReleasedSegmentsHoldSendsUntilReacquired(t *testing.T) {
	b := newExclusiveBroker()
	holdFirstSenders(b, "p")
	l := twoSegmentLayout()
	d := attachedDispatcher(t, b, "p", waitForExclusiveConfig(), l)
	first1, first2 := b.senderOf(1), b.senderOf(2)
	other := b.otherWaitsFor(t, l.active[0])
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"other"}) },
		5*time.Second, time.Millisecond, "the other producer waits for segment 1")
	rec := newRecorder(t)
	low, high := lowAndHighKeys(t)
	d.submit(context.Background(), rec.send(low, low+"-1"))
	d.submit(context.Background(), rec.send(high, high+"-1"))
	require.Eventually(t, func() bool { return first1.heldCount() == 1 && first2.heldCount() == 1 },
		5*time.Second, time.Millisecond)

	require.True(t, b.disconnect(1), "p's producer of segment 1 waits for it again")
	require.Eventually(t, func() bool { return first1.isClosed() && first2.isClosed() },
		5*time.Second, time.Millisecond, "p withdraws its wait for segment 1 and releases segment 2")
	d.submit(context.Background(), rec.send(low, low+"-2"))
	d.submit(context.Background(), rec.send(high, high+"-2"))
	rec.assertNoMoreResults()
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"p"}) },
		5*time.Second, time.Millisecond, "p waits for segment 1 again")
	assert.Empty(t, b.holderOf(2))

	awaitGranted(t, other).Close()
	results := rec.wait(4)
	payloads := make([]string, 0, len(results))
	for _, res := range results {
		require.NoError(t, res.err, res.payload)
		wantSegment := int64(1)
		if res.key == high {
			wantSegment = 2
		}
		assert.Equal(t, wantSegment, res.segment, res.payload)
		payloads = append(payloads, res.payload)
	}
	assertPerKeyOrder(t, payloads, "callbacks")
	assert.Equal(t, []string{low + "-1", low + "-2"}, b.senderOf(1).sentPayloads())
	assert.Equal(t, []string{high + "-1", high + "-2"}, b.senderOf(2).sentPayloads())
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
}

// TestDispatcherReleasedSegmentSendsTimeOut covers the same sends when the other producer keeps
// segment 1: they fail with ErrTimeout once their send timeout ends, and release their memory.
func TestDispatcherReleasedSegmentSendsTimeOut(t *testing.T) {
	b := newExclusiveBroker()
	holdFirstSenders(b, "p")
	l := twoSegmentLayout()
	cfg := waitForExclusiveConfig()
	cfg.sendTimeout = 500 * time.Millisecond
	d := attachedDispatcher(t, b, "p", cfg, l)
	first1, first2 := b.senderOf(1), b.senderOf(2)
	b.otherWaitsFor(t, l.active[0])
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"other"}) },
		5*time.Second, time.Millisecond, "the other producer waits for segment 1")
	rec := newRecorder(t)
	low, high := lowAndHighKeys(t)
	d.submit(context.Background(), rec.send(low, low+"-1"))
	d.submit(context.Background(), rec.send(high, high+"-1"))
	require.Eventually(t, func() bool { return first1.heldCount() == 1 && first2.heldCount() == 1 },
		5*time.Second, time.Millisecond)

	require.True(t, b.disconnect(1), "p's producer of segment 1 waits for it again")
	require.Eventually(t, func() bool { return first1.isClosed() && first2.isClosed() },
		5*time.Second, time.Millisecond, "p withdraws its wait for segment 1 and releases segment 2")
	d.submit(context.Background(), rec.send(low, low+"-2"))
	d.submit(context.Background(), rec.send(high, high+"-2"))
	for _, res := range rec.wait(4) {
		assert.ErrorIs(t, res.err, ErrTimeout, res.payload)
		assert.ErrorContains(t, res.err, "waiting for exclusive access to segment 1", res.payload)
	}
	assert.Eventually(t, func() bool { return rec.lim.CurrentUsage() == 0 }, 5*time.Second, time.Millisecond,
		"every send released its memory")
	assert.Equal(t, []string{"p"}, b.waitersOf(1), "p still waits for segment 1")
	assert.Empty(t, b.holderOf(2), "and does not take segment 2 back meanwhile")
}

// TestDispatcherCloseDuringReacquisition covers a producer that is closed while it waits to take
// segment 1 back after a reconnection: close returns, withdraws the wait, fails the sends that
// waited with ErrAlreadyClosed, and leaves no segment held, no memory reserved and no creation
// running.
func TestDispatcherCloseDuringReacquisition(t *testing.T) {
	b := newExclusiveBroker()
	holdFirstSenders(b, "p")
	l := twoSegmentLayout()
	d := attachedDispatcher(t, b, "p", waitForExclusiveConfig(), l)
	first1, first2 := b.senderOf(1), b.senderOf(2)
	other := b.otherWaitsFor(t, l.active[0])
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"other"}) },
		5*time.Second, time.Millisecond, "the other producer waits for segment 1")
	rec := newRecorder(t)
	low, high := lowAndHighKeys(t)
	d.submit(context.Background(), rec.send(low, low+"-1"))
	d.submit(context.Background(), rec.send(high, high+"-1"))
	require.Eventually(t, func() bool { return first1.heldCount() == 1 && first2.heldCount() == 1 },
		5*time.Second, time.Millisecond)
	require.True(t, b.disconnect(1), "p's producer of segment 1 waits for it again")
	require.Eventually(t, func() bool { return first1.isClosed() && first2.isClosed() },
		5*time.Second, time.Millisecond, "p withdraws its wait for segment 1 and releases segment 2")
	require.Eventually(t, func() bool { return slices.Equal(b.waitersOf(1), []string{"p"}) },
		5*time.Second, time.Millisecond, "p waits for segment 1 again")
	d.submit(context.Background(), rec.send(low, low+"-2"))

	closed := make(chan struct{})
	go func() {
		d.close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "close did not return")
	}
	for _, res := range rec.wait(3) {
		assert.ErrorIs(t, res.err, ErrAlreadyClosed, res.payload)
	}
	// close cancels the creation that waits, without waiting for it to end.
	assert.Eventually(t, func() bool { return len(b.waitersOf(1)) == 0 }, 5*time.Second, time.Millisecond,
		"closing withdrew the wait for segment 1")
	assert.Equal(t, "other", b.holderOf(1))
	assert.Empty(t, b.holderOf(2))
	assert.Zero(t, rec.lim.CurrentUsage(), "every send released its memory")
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return !d.acquiring && len(d.acquireQueue) == 0
	}, 5*time.Second, time.Millisecond, "no creation runs or waits")

	awaitGranted(t, other).Close()
	assert.Empty(t, b.holderOf(1), "the closed producer does not take segment 1")
}

// TestDispatcherAccessLostBeforeTheProducerIsInstalled covers a producer of segment 1 that reports
// that it must wait for exclusive access again before its creation returns, as when it reconnects
// at once: the dispatcher closes it once it has it, and creates the producer of segment 1 again,
// before the one of segment 2.
func TestDispatcherAccessLostBeforeTheProducerIsInstalled(t *testing.T) {
	fs := newFakeSenders()
	var mu sync.Mutex
	var seg1 []*fakeSender
	fs.configure = func(f *fakeSender) {
		if f.seg.id == 1 {
			mu.Lock()
			seg1 = append(seg1, f)
			mu.Unlock()
		}
	}
	var once sync.Once
	fs.beforeReturn = func(seg segment, lost func()) {
		if seg.id == 1 && lost != nil {
			once.Do(lost)
		}
	}
	started := make(chan int64, 10)
	fs.started = started
	d := newTestDispatcher(t, fs, waitForExclusiveConfig(), twoSegmentLayout())
	require.NoError(t, d.attach(context.Background()))
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return fs.creationCount(1) == 2 && d.segs[1].sender != nil && d.segs[2].sender != nil
	}, 5*time.Second, time.Millisecond, "the producer of segment 1 is created again")
	assert.Equal(t, []int64{1, 1, 2}, []int64{<-started, <-started, <-started}, "in ascending order")
	// The dispatcher closes the old producer on goroutines of its own, which nothing orders before
	// the creation of its replacement: wait for the close, without holding mu, which configure takes.
	mu.Lock()
	got := slices.Clone(seg1)
	mu.Unlock()
	require.Len(t, got, 2)
	require.Eventually(t, got[0].isClosed, 5*time.Second, time.Millisecond,
		"the producer that lost exclusive access is closed")
	assert.False(t, got[1].isClosed())
	assert.Equal(t, 1, fs.creationCount(2))
}

// TestDispatcherReportsLostAccessOnlyForWaitForExclusive checks that only a creation that may wait
// for exclusive access asks to be told when it must wait again: not a shared or exclusive one, nor
// a probe, which asks for plain exclusive access.
func TestDispatcherReportsLostAccessOnlyForWaitForExclusive(t *testing.T) {
	for _, mode := range []ProducerAccessMode{ProducerAccessModeShared, ProducerAccessModeExclusive,
		ProducerAccessModeExclusiveWithFencing, ProducerAccessModeWaitForExclusive} {
		fs := newFakeSenders()
		cfg := testDispatcherConfig()
		cfg.accessMode = mode
		d := newTestDispatcher(t, fs, cfg, twoSegmentLayout())
		require.NoError(t, d.attach(context.Background()))
		rec := newRecorder(t)
		low, _ := lowAndHighKeys(t)
		d.submit(context.Background(), rec.send(low, low+"-1"))
		require.NoError(t, rec.wait(1)[0].err)
		fs.mu.Lock()
		lost := fs.lostOf[1]
		fs.mu.Unlock()
		assert.Equal(t, mode == ProducerAccessModeWaitForExclusive, lost != nil, "access mode %v", mode)
	}
	assert.Equal(t, ProducerAccessModeExclusive, (&dispatcher{cfg: waitForExclusiveConfig()}).creationMode(createProbe),
		"a probe asks for plain exclusive access, and so is never told")
}

// TestDispatcherOnlyTheFirstProducerOfASegmentTakesInitialSequenceID checks that a producer of a
// segment that the producer creates again, as by a probe or after a reconnection lost exclusive
// access, is a recreation: it does not take InitialSequenceID, and continues from the broker's last
// sequence id, which deduplication then does not drop. The first producer of each segment, including
// the segments of a split, takes it. LastSequenceID does not fall back meanwhile.
func TestDispatcherOnlyTheFirstProducerOfASegmentTakesInitialSequenceID(t *testing.T) {
	t.Run("probe", func(t *testing.T) {
		fs := newFakeSenders()
		cfg := testDispatcherConfig()
		cfg.retryDelay = firstCheckOnly
		d := newTestDispatcher(t, fs, cfg, dispatchLayout(1, dispatchSegment(1, 0, 0xffff)))
		rec := newRecorder(t)
		for i := range 3 {
			d.submit(context.Background(), rec.send("k", fmt.Sprintf("k-%d", i)))
		}
		for _, res := range rec.wait(3) {
			require.NoError(t, res.err, res.payload)
		}
		require.Equal(t, int64(2), d.lastSequenceID(-1))

		// v4 closed the producer: the next send retires the segment, whose probe creates its producer
		// again.
		f := fs.get(1)
		f.mu.Lock()
		f.failErr = pulsar.ErrProducerClosed
		f.mu.Unlock()
		d.submit(context.Background(), rec.send("k", "k-3"))
		require.NoError(t, rec.wait(1)[0].err)
		assert.Equal(t, []bool{false, true}, fs.recreations(1), "only the first producer takes InitialSequenceID")
		assert.Equal(t, []ProducerAccessMode{ProducerAccessModeShared, ProducerAccessModeShared}, fs.creationModes(1))
		assert.Equal(t, int64(2), d.lastSequenceID(-1),
			"the new producer, which starts its sequence again, does not lower LastSequenceID")
	})

	t.Run("reacquisition and split", func(t *testing.T) {
		fs := newFakeSenders()
		d := newTestDispatcher(t, fs, waitForExclusiveConfig(), twoSegmentLayout())
		require.NoError(t, d.attach(context.Background()))
		installed := func(ids ...int64) bool {
			d.mu.Lock()
			defer d.mu.Unlock()
			for _, id := range ids {
				if x := d.segs[id]; x == nil || x.sender == nil {
					return false
				}
			}
			return true
		}

		// The producer of segment 1 must wait for exclusive access again: segments 1 and 2 are
		// released and acquired again.
		fs.mu.Lock()
		lost := fs.lostOf[1]
		fs.mu.Unlock()
		lost()
		require.Eventually(t, func() bool {
			return fs.creationCount(1) == 2 && fs.creationCount(2) == 2 && installed(1, 2)
		}, 5*time.Second, time.Millisecond, "segments 1 and 2 are acquired again")
		assert.Equal(t, []bool{false, true}, fs.recreations(1))
		assert.Equal(t, []bool{false, true}, fs.recreations(2))

		// The segments of a split are new: their first producers take InitialSequenceID.
		d.applyLayout(dispatchLayout(2, dispatchSegment(3, 0, 0x7fff), dispatchSegment(4, 0x8000, 0xffff)))
		require.Eventually(t, func() bool { return installed(3, 4) }, 5*time.Second, time.Millisecond)
		assert.Equal(t, []bool{false}, fs.recreations(3))
		assert.Equal(t, []bool{false}, fs.recreations(4))
	})
}

func TestDispatcherSettings(t *testing.T) {
	assert.Equal(t, 10, sendRetryMaxAttempts)
	for check, want := range map[int]time.Duration{1: 100 * time.Millisecond, 4: 400 * time.Millisecond,
		5: 500 * time.Millisecond, 10: 500 * time.Millisecond} {
		assert.Equal(t, want, retryDelay(check), "check %d", check)
	}
	assert.Equal(t, 30*time.Second, effectiveSendTimeout(0), "0 means the default")
	assert.Equal(t, time.Duration(0), effectiveSendTimeout(-time.Second), "a negative value disables it")
	assert.Equal(t, 5*time.Second, effectiveSendTimeout(5*time.Second))
}

func TestIsSegmentGone(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "joined topic terminated", err: errors.Join(pulsar.ErrTopicTerminated, errors.New("x")), want: true},
		{name: "producer closed", err: pulsar.ErrProducerClosed, want: true},
		{name: "server error text", err: errors.New("server error: TopicTerminatedError: x"), want: true},
		{name: "segment not active", err: errSegmentNotActive, want: true},
		{name: "already terminated text", err: errors.New("topic already terminated"), want: true},
		{name: "already closed text", err: errors.New("AlreadyClosed: producer"), want: true},
		{name: "wrapped", err: fmt.Errorf("send: %w", pulsar.ErrTopicTerminated), want: true},
		{name: "mapped by fromV4Error", err: fromV4Error(errors.Join(pulsar.ErrTopicTerminated, errors.New("x"))),
			want: true},
		{name: "send timeout", err: pulsar.ErrSendTimeout, want: false},
		{name: "producer fenced", err: errors.Join(pulsar.ErrProducerFenced, errors.New("server error: ProducerFenced")),
			want: false},
		{name: "nil", err: nil, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, isSegmentGone(tt.err))
		})
	}
}
