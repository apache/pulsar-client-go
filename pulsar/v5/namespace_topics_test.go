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
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar/log"
)

var errNSAttach = errors.New("attach failed")

// fakeNSChild is the child of a topic, which counts its Close calls.
type fakeNSChild struct{ closes atomic.Int32 }

func (c *fakeNSChild) Close() error {
	c.closes.Add(1)
	return nil
}

// nsAttachCall is one call of the harness's attach, blocked until the test answers it.
type nsAttachCall struct {
	ctx   context.Context
	topic string
	reply chan nsAttachReply
}

type nsAttachReply struct {
	child *fakeNSChild
	err   error
}

// succeed makes the attach return a new child, which it returns.
func (c *nsAttachCall) succeed() *fakeNSChild {
	child := &fakeNSChild{}
	c.reply <- nsAttachReply{child: child}
	return child
}

// fail makes the attach fail with err.
func (c *nsAttachCall) fail(err error) { c.reply <- nsAttachReply{err: err} }

// nsClosed is a call of onClosed, with the number of Close calls the child had seen by then.
type nsClosed struct {
	topic  string
	child  *fakeNSChild
	closes int32
}

// nsTopicsHarness runs a namespaceTopics whose attaches the test answers, one topic at a time.
type nsTopicsHarness struct {
	n     *namespaceTopics[*fakeNSChild]
	abort chan struct{} // closed at cleanup, to fail the attaches the test left unanswered

	mu     sync.Mutex
	calls  map[string]chan *nsAttachCall
	closed []nsClosed
}

func newNSTopicsHarness(t *testing.T) *nsTopicsHarness {
	t.Helper()
	h := &nsTopicsHarness{abort: make(chan struct{}), calls: map[string]chan *nsAttachCall{}}
	h.n = newNamespaceTopics(h.attach, h.onClosed, log.DefaultNopLogger())
	t.Cleanup(func() {
		close(h.abort)
		h.n.close()
	})
	return h
}

func (h *nsTopicsHarness) attach(ctx context.Context, topic string) (*fakeNSChild, error) {
	call := &nsAttachCall{ctx: ctx, topic: topic, reply: make(chan nsAttachReply, 1)}
	h.callsOf(topic) <- call
	select {
	case r := <-call.reply:
		return r.child, r.err
	case <-h.abort:
		return nil, errNSAttach
	}
}

func (h *nsTopicsHarness) onClosed(topic string, child *fakeNSChild) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = append(h.closed, nsClosed{topic: topic, child: child, closes: child.closes.Load()})
}

// callsOf returns the attach calls of topic, oldest first.
func (h *nsTopicsHarness) callsOf(topic string) chan *nsAttachCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	ch, ok := h.calls[topic]
	if !ok {
		ch = make(chan *nsAttachCall, 16)
		h.calls[topic] = ch
	}
	return ch
}

// onClosedCalls returns the calls of onClosed, oldest first.
func (h *nsTopicsHarness) onClosedCalls() []nsClosed {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.closed)
}

// await waits up to within for the next attach call of topic.
func (h *nsTopicsHarness) await(t *testing.T, topic string, within time.Duration) *nsAttachCall {
	t.Helper()
	select {
	case call := <-h.callsOf(topic):
		return call
	case <-time.After(within):
		require.FailNow(t, "no attach of "+topic)
		return nil
	}
}

// assertNoCall checks that topic is not attached within d.
func (h *nsTopicsHarness) assertNoCall(t *testing.T, topic string, d time.Duration) {
	t.Helper()
	select {
	case <-h.callsOf(topic):
		assert.Fail(t, "unexpected attach of "+topic)
	case <-time.After(d):
	}
}

// startAsync calls start on another goroutine, since start waits for the attaches the test
// answers.
func (h *nsTopicsHarness) startAsync(ctx context.Context, initial []string) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- h.n.start(ctx, initial) }()
	return ch
}

// awaitNSStart waits for start to return, and returns its error.
func awaitNSStart(t *testing.T, started <-chan error) error {
	t.Helper()
	select {
	case err := <-started:
		return err
	case <-time.After(dagWatchWait):
		require.FailNow(t, "start did not return")
		return nil
	}
}

// assertAttached checks that the attached child of topic is child.
func (h *nsTopicsHarness) assertAttached(t *testing.T, topic string, child *fakeNSChild) {
	t.Helper()
	got, ok := h.n.attached(topic)
	require.True(t, ok, topic+" is not attached")
	assert.Same(t, child, got)
	assert.True(t, h.n.inSet(topic))
}

// awaitAttached waits for the attached child of topic to be child.
func (h *nsTopicsHarness) awaitAttached(t *testing.T, topic string, child *fakeNSChild) {
	t.Helper()
	require.Eventually(t, func() bool {
		got, ok := h.n.attached(topic)
		return ok && got == child
	}, dagWatchWait, time.Millisecond, topic+" is not attached")
}

// retryPending reports whether a retry of topic's attach is scheduled.
func (h *nsTopicsHarness) retryPending(topic string) bool {
	return h.retryTimer(topic) != nil
}

// retryTimer returns the timer of the scheduled retry of topic's attach, or nil if there is none.
func (h *nsTopicsHarness) retryTimer(topic string) *time.Timer {
	h.n.mu.Lock()
	defer h.n.mu.Unlock()
	if e := h.n.topics[topic]; e != nil {
		return e.retry
	}
	return nil
}

// delayRetries makes a failed attach retry only after an hour, so that the test finds the retry
// still pending however slowly it runs. It is called before start.
func (h *nsTopicsHarness) delayRetries() {
	h.n.newRetryBackoff = func() *backoff { return newBackoff(time.Hour, time.Hour) }
}

func TestNamespaceTopicsAttachesInitialTopics(t *testing.T) {
	h := newNSTopicsHarness(t)
	started := h.startAsync(context.Background(), []string{nsTopicA, nsTopicB})
	childA := h.await(t, nsTopicA, dagWatchWait).succeed()
	callB := h.await(t, nsTopicB, dagWatchWait)
	select {
	case err := <-started:
		require.FailNow(t, "start returned before every attach", "err: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	childB := callB.succeed()
	require.NoError(t, awaitNSStart(t, started))

	h.assertAttached(t, nsTopicA, childA)
	h.assertAttached(t, nsTopicB, childB)
	_, ok := h.n.attached(nsTopicC)
	assert.False(t, ok)
	assert.False(t, h.n.inSet(nsTopicC))
}

func TestNamespaceTopicsRetriesFailedAttach(t *testing.T) {
	h := newNSTopicsHarness(t)
	started := h.startAsync(context.Background(), []string{nsTopicA, nsTopicB})
	childA := h.await(t, nsTopicA, dagWatchWait).succeed()
	h.await(t, nsTopicB, dagWatchWait).fail(errNSAttach)
	require.NoError(t, awaitNSStart(t, started))

	h.assertAttached(t, nsTopicA, childA)
	_, ok := h.n.attached(nsTopicB)
	assert.False(t, ok)
	assert.True(t, h.n.inSet(nsTopicB), "a topic waiting to retry is in the set")

	call := h.await(t, nsTopicB, 2*time.Second)
	require.NoError(t, call.ctx.Err())
	childB := call.succeed()
	h.awaitAttached(t, nsTopicB, childB)
	assert.Equal(t, newBackoff(100*time.Millisecond, 30*time.Minute), h.n.newRetryBackoff(),
		"the backoff of the retries, as Java's")
}

func TestNamespaceTopicsAppliesOffers(t *testing.T) {
	h := newNSTopicsHarness(t)
	started := h.startAsync(context.Background(), []string{nsTopicA, nsTopicB})
	childA := h.await(t, nsTopicA, dagWatchWait).succeed()
	childB := h.await(t, nsTopicB, dagWatchWait).succeed()
	require.NoError(t, awaitNSStart(t, started))

	h.n.offer([]string{nsTopicB, nsTopicC})
	childC := h.await(t, nsTopicC, dagWatchWait).succeed()
	h.awaitAttached(t, nsTopicC, childC)
	require.Eventually(t, func() bool { return len(h.onClosedCalls()) == 1 }, dagWatchWait, time.Millisecond)
	assert.Equal(t, []nsClosed{{topic: nsTopicA, child: childA, closes: 1}}, h.onClosedCalls(),
		"onClosed runs once, after Close")
	assert.False(t, h.n.inSet(nsTopicA))
	_, ok := h.n.attached(nsTopicA)
	assert.False(t, ok)
	h.assertAttached(t, nsTopicB, childB)
	assert.Equal(t, int32(0), childB.closes.Load())

	// A topic that joins again gets a new attach and a new child.
	h.n.offer([]string{nsTopicA, nsTopicB, nsTopicC})
	call := h.await(t, nsTopicA, dagWatchWait)
	require.NoError(t, call.ctx.Err())
	childA2 := call.succeed()
	h.awaitAttached(t, nsTopicA, childA2)
	assert.Equal(t, int32(1), childA.closes.Load())
	assert.Equal(t, int32(0), childA2.closes.Load())
}

func TestNamespaceTopicsDropsTopicRemovedWhileAttaching(t *testing.T) {
	h := newNSTopicsHarness(t)
	require.NoError(t, h.n.start(context.Background(), nil))

	h.n.offer([]string{nsTopicA})
	call := h.await(t, nsTopicA, dagWatchWait)
	require.Eventually(t, func() bool { return h.n.inSet(nsTopicA) }, dagWatchWait, time.Millisecond)
	h.n.offer(nil)
	select {
	case <-call.ctx.Done():
	case <-time.After(dagWatchWait):
		require.FailNow(t, "the attach of a removed topic was not cancelled")
	}
	assert.False(t, h.n.inSet(nsTopicA))

	child := call.succeed()
	require.Eventually(t, func() bool { return child.closes.Load() == 1 }, dagWatchWait, time.Millisecond)
	_, ok := h.n.attached(nsTopicA)
	assert.False(t, ok)
	assert.False(t, h.n.inSet(nsTopicA))

	h.n.close()
	assert.Equal(t, int32(1), child.closes.Load(), "the child is closed exactly once")
	assert.Equal(t, []nsClosed{{topic: nsTopicA, child: child, closes: 1}}, h.onClosedCalls())
}

func TestNamespaceTopicsStopsRetryingRemovedTopic(t *testing.T) {
	t.Run("waiting to retry", func(t *testing.T) {
		h := newNSTopicsHarness(t)
		h.delayRetries()
		started := h.startAsync(context.Background(), []string{nsTopicA})
		h.await(t, nsTopicA, dagWatchWait).fail(errNSAttach)
		require.NoError(t, awaitNSStart(t, started))
		retry := h.retryTimer(nsTopicA)
		require.NotNil(t, retry)

		h.n.offer(nil)
		require.Eventually(t, func() bool { return !h.n.inSet(nsTopicA) }, dagWatchWait, time.Millisecond)
		assert.False(t, retry.Stop(), "the retry is stopped")
		h.assertNoCall(t, nsTopicA, 100*time.Millisecond)
	})

	// With the production backoff, under which a retry would come within 500 ms.
	t.Run("attaching, then the attach fails", func(t *testing.T) {
		h := newNSTopicsHarness(t)
		require.NoError(t, h.n.start(context.Background(), nil))
		h.n.offer([]string{nsTopicA})
		call := h.await(t, nsTopicA, dagWatchWait)
		h.n.offer(nil)
		select {
		case <-call.ctx.Done():
		case <-time.After(dagWatchWait):
			require.FailNow(t, "the attach of a removed topic was not cancelled")
		}
		call.fail(errNSAttach)
		h.assertNoCall(t, nsTopicA, 500*time.Millisecond)
		assert.False(t, h.n.inSet(nsTopicA))
	})
}

func TestNamespaceTopicsOfferDuringStart(t *testing.T) {
	h := newNSTopicsHarness(t)
	started := h.startAsync(context.Background(), []string{nsTopicA, nsTopicB})
	childA := h.await(t, nsTopicA, dagWatchWait).succeed()
	callB := h.await(t, nsTopicB, dagWatchWait)
	h.n.offer([]string{nsTopicA, nsTopicC})
	childB := callB.succeed()
	require.NoError(t, awaitNSStart(t, started))

	childC := h.await(t, nsTopicC, dagWatchWait).succeed()
	h.awaitAttached(t, nsTopicC, childC)
	require.Eventually(t, func() bool { return childB.closes.Load() == 1 }, dagWatchWait, time.Millisecond)
	assert.False(t, h.n.inSet(nsTopicB))
	h.assertAttached(t, nsTopicA, childA)
	assert.Equal(t, int32(0), childA.closes.Load())
}

func TestNamespaceTopicsOfferBeforeStart(t *testing.T) {
	h := newNSTopicsHarness(t)
	h.n.offer([]string{nsTopicB, nsTopicC})
	assert.False(t, h.n.inSet(nsTopicB), "offer before start attaches nothing")

	// start attaches the offered set, not the initial one, and waits for its attaches.
	started := h.startAsync(context.Background(), []string{nsTopicA, nsTopicB})
	childB := h.await(t, nsTopicB, dagWatchWait).succeed()
	childC := h.await(t, nsTopicC, dagWatchWait).succeed()
	require.NoError(t, awaitNSStart(t, started))

	h.assertAttached(t, nsTopicB, childB)
	h.assertAttached(t, nsTopicC, childC)
	assert.False(t, h.n.inSet(nsTopicA))
	assert.Empty(t, h.callsOf(nsTopicA))
}

func TestNamespaceTopicsStartFailsWithContext(t *testing.T) {
	h := newNSTopicsHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	started := h.startAsync(ctx, []string{nsTopicA})
	call := h.await(t, nsTopicA, dagWatchWait)
	cancel()
	select {
	case <-call.ctx.Done():
	case <-time.After(dagWatchWait):
		require.FailNow(t, "start did not close once its ctx ended")
	}
	child := call.succeed()
	require.ErrorIs(t, awaitNSStart(t, started), context.Canceled)
	assert.Equal(t, int32(1), child.closes.Load(), "start closes before it returns")
	assert.False(t, h.n.inSet(nsTopicA))
	h.n.offer([]string{nsTopicB})
	h.assertNoCall(t, nsTopicB, 100*time.Millisecond)
}

func TestNamespaceTopicsClose(t *testing.T) {
	h := newNSTopicsHarness(t)
	h.delayRetries()
	started := h.startAsync(context.Background(), []string{nsTopicA})
	childA := h.await(t, nsTopicA, dagWatchWait).succeed()
	require.NoError(t, awaitNSStart(t, started))

	h.n.offer([]string{nsTopicA, nsTopicB, nsTopicC})
	callB := h.await(t, nsTopicB, dagWatchWait)
	h.await(t, nsTopicC, dagWatchWait).fail(errNSAttach)
	require.Eventually(t, func() bool { return h.retryPending(nsTopicC) }, dagWatchWait, time.Millisecond)
	retryC := h.retryTimer(nsTopicC)

	closed := make(chan struct{})
	go func() {
		h.n.close()
		close(closed)
	}()
	select {
	case <-callB.ctx.Done():
	case <-time.After(2 * time.Second):
		require.FailNow(t, "close did not cancel the attach in flight")
	}
	childB := callB.succeed()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "close did not return")
	}

	assert.Equal(t, int32(1), childA.closes.Load())
	assert.Equal(t, int32(1), childB.closes.Load(), "the child of an attach that returns after close is closed")
	assert.ElementsMatch(t, []nsClosed{
		{topic: nsTopicA, child: childA, closes: 1},
		{topic: nsTopicB, child: childB, closes: 1},
	}, h.onClosedCalls())
	for _, topic := range []string{nsTopicA, nsTopicB, nsTopicC} {
		_, ok := h.n.attached(topic)
		assert.False(t, ok, topic)
		assert.False(t, h.n.inSet(topic), topic)
	}
	assert.False(t, retryC.Stop(), "the retry of c is stopped")
	h.assertNoCall(t, nsTopicC, 100*time.Millisecond)

	h.n.offer([]string{nsTopicD})
	h.assertNoCall(t, nsTopicD, 100*time.Millisecond)
	assert.False(t, h.n.inSet(nsTopicD))
	h.n.close() // idempotent
	assert.Equal(t, int32(1), childA.closes.Load())
}
