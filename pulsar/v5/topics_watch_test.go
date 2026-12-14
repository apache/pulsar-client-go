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
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

var topicsWatchServiceURL = &url.URL{Scheme: "pulsar", Host: "service:6650"}

// The topics of public/default the watch tests use.
const (
	nsTopicA = "topic://public/default/a"
	nsTopicB = "topic://public/default/b"
	nsTopicC = "topic://public/default/c"
	nsTopicD = "topic://public/default/d"
	nsTopicX = "topic://public/default/x"
)

// topicsWatchHarness runs a topicsWatch on fakes and records the sets passed to onTopics.
type topicsWatchHarness struct {
	pool *fakePool
	w    *topicsWatch

	mu   sync.Mutex
	sets [][]string
}

// newTopicsWatchHarness returns a watch of namespace that dials with pool, through serviceURL.
func newTopicsWatchHarness(t *testing.T, pool *fakePool, serviceURL *url.URL, namespace string,
	filters map[string]string) *topicsWatchHarness {
	t.Helper()
	h := &topicsWatchHarness{pool: pool}
	h.w = newTopicsWatch(topicsWatchDeps{
		pool:        pool,
		rpc:         &fakeRPC{},
		serviceHost: func() (*url.URL, error) { return serviceURL, nil },
		logger:      log.DefaultNopLogger(),
	}, namespace, filters, h.onTopics)
	t.Cleanup(h.w.close)
	return h
}

// newScalableTopicsWatchHarness returns an unfiltered watch of public/default on brokers that
// support scalable topics.
func newScalableTopicsWatchHarness(t *testing.T) *topicsWatchHarness {
	t.Helper()
	return newTopicsWatchHarness(t, &fakePool{scalable: true}, topicsWatchServiceURL, "public/default", nil)
}

func (h *topicsWatchHarness) onTopics(topics []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sets = append(h.sets, topics)
}

// calls returns the sets passed to onTopics, oldest first.
func (h *topicsWatchHarness) calls() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.sets)
}

// awaitCall waits for the n-th call of onTopics, from 1, and returns its set.
func (h *topicsWatchHarness) awaitCall(t *testing.T, n int) []string {
	t.Helper()
	require.Eventually(t, func() bool { return len(h.calls()) >= n }, dagWatchWait, time.Millisecond)
	return h.calls()[n-1]
}

type topicsStartResult struct {
	topics []string
	err    error
}

// startAsync calls start on another goroutine, since start blocks until the first snapshot.
func (h *topicsWatchHarness) startAsync(ctx context.Context) <-chan topicsStartResult {
	ch := make(chan topicsStartResult, 1)
	go func() {
		topics, err := h.w.start(ctx, dagWatchWait)
		ch <- topicsStartResult{topics: topics, err: err}
	}()
	return ch
}

// awaitTopicsStart waits up to within for start to return.
func awaitTopicsStart(t *testing.T, ch <-chan topicsStartResult, within time.Duration) topicsStartResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(within):
		require.FailNow(t, "start did not return", "within %v", within)
		return topicsStartResult{}
	}
}

// awaitWatch waits for the WATCH_SCALABLE_TOPICS sent on the connection of the i-th GetConnection
// call, and returns the connection and the command.
func (h *topicsWatchHarness) awaitWatch(t *testing.T, i int) (*fakeConn, *pb.CommandWatchScalableTopics) {
	t.Helper()
	require.Eventually(t, func() bool {
		c := h.pool.connAt(i)
		return c != nil && len(tcCommands(c, pb.BaseCommand_WATCH_SCALABLE_TOPICS)) > 0
	}, dagWatchWait, time.Millisecond)
	c := h.pool.connAt(i)
	cmds := tcCommands(c, pb.BaseCommand_WATCH_SCALABLE_TOPICS)
	return c, cmds[len(cmds)-1].(*pb.CommandWatchScalableTopics)
}

// startedTopicsWatch returns a watch of public/default whose first snapshot, topics, arrived on
// the first connection, with that connection and the watch id.
func startedTopicsWatch(t *testing.T, topics ...string) (*topicsWatchHarness, *fakeConn, uint64) {
	t.Helper()
	h := newScalableTopicsWatchHarness(t)
	res := h.startAsync(context.Background())
	c, cmd := h.awaitWatch(t, 0)
	id := cmd.GetWatchId()
	c.handler(id).HandleScalableCommand(topicsSnapshot(id, topics...))
	r := awaitTopicsStart(t, res, dagWatchWait)
	require.NoError(t, r.err)
	return h, c, id
}

func topicsSnapshot(watchID uint64, topics ...string) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_WATCH_SCALABLE_TOPICS_UPDATE.Enum(),
		WatchScalableTopicsUpdate: &pb.CommandWatchScalableTopicsUpdate{
			WatchId: proto.Uint64(watchID),
			Event: &pb.CommandWatchScalableTopicsUpdate_Snapshot{
				Snapshot: &pb.ScalableTopicsSnapshot{Topics: topics},
			},
		},
	}
}

func topicsDiff(watchID uint64, removed, added []string) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_WATCH_SCALABLE_TOPICS_UPDATE.Enum(),
		WatchScalableTopicsUpdate: &pb.CommandWatchScalableTopicsUpdate{
			WatchId: proto.Uint64(watchID),
			Event: &pb.CommandWatchScalableTopicsUpdate_Diff{
				Diff: &pb.ScalableTopicsDiff{Added: added, Removed: removed},
			},
		},
	}
}

func topicsErrorUpdate(watchID uint64, code pb.ServerError) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_WATCH_SCALABLE_TOPICS_UPDATE.Enum(),
		WatchScalableTopicsUpdate: &pb.CommandWatchScalableTopicsUpdate{
			WatchId: proto.Uint64(watchID),
			Error:   code.Enum(),
			Message: proto.String("boom"),
		},
	}
}

// keyValues returns the (key, value) pairs of kvs, in order.
func keyValues(kvs []*pb.KeyValue) [][2]string {
	out := make([][2]string, 0, len(kvs))
	for _, kv := range kvs {
		out = append(out, [2]string{kv.GetKey(), kv.GetValue()})
	}
	return out
}

func TestTopicsHashMatchesJava(t *testing.T) {
	const pattern = "persistent://my-property/my-ns/pattern-topic-"
	for _, tc := range []struct {
		want   string
		orders [][]string
	}{
		{"00000000", [][]string{nil, {}}},
		{"ad97d07d", [][]string{
			{"topic://public/default/a", "topic://public/default/b"},
			{"topic://public/default/b", "topic://public/default/a"},
		}},
		{"28b0c0e6", [][]string{
			{"topic://t/ns/c", "topic://t/ns/a", "topic://t/ns/b-1"},
			{"topic://t/ns/a", "topic://t/ns/b-1", "topic://t/ns/c"},
			{"topic://t/ns/b-1", "topic://t/ns/c", "topic://t/ns/a"},
		}},
		{"90d4a04a", [][]string{
			{pattern + "3", pattern + "1", pattern + "2"},
			{pattern + "1", pattern + "2", pattern + "3"},
			{pattern + "2", pattern + "3", pattern + "1"},
		}},
	} {
		for _, topics := range tc.orders {
			given := slices.Clone(topics)
			assert.Equal(t, tc.want, topicsHash(topics), "topics %v", topics)
			assert.Equal(t, given, topics, "topicsHash leaves its argument in its order")
		}
	}
}

func TestTopicsWatchStartsWithSnapshot(t *testing.T) {
	h := newTopicsWatchHarness(t, &fakePool{scalable: true}, topicsWatchServiceURL, "public/ns",
		map[string]string{"team": "a", "env": "test"})
	res := h.startAsync(context.Background())

	c, cmd := h.awaitWatch(t, 0)
	assert.Equal(t, [][2]string{{internal.ProxyToAnyBrokerURL.String(), topicsWatchServiceURL.String()}},
		h.pool.getConnectionAddrs(), "one connection to any broker, through the service URL")
	id := cmd.GetWatchId()
	assert.True(t, c.registered(id), "the watch carries the registered session id")
	assert.Equal(t, internal.ScalableSessionTopicsWatch, c.kind(id))
	assert.Len(t, tcCommands(c, pb.BaseCommand_WATCH_SCALABLE_TOPICS), 1)
	assert.Equal(t, "public/ns", cmd.GetNamespace())
	assert.Equal(t, [][2]string{{"env", "test"}, {"team", "a"}}, keyValues(cmd.GetPropertyFilters()))
	assert.Nil(t, cmd.CurrentHash, "no current_hash before a snapshot")

	c.handler(id).HandleScalableCommand(topicsSnapshot(id, "topic://public/ns/b", "topic://public/ns/a"))
	r := awaitTopicsStart(t, res, dagWatchWait)
	require.NoError(t, r.err)
	assert.Equal(t, []string{"topic://public/ns/a", "topic://public/ns/b"}, r.topics)
	h.w.close()
	assert.Empty(t, h.calls(), "the initial set goes to start, not to onTopics")
}

func TestTopicsWatchAppliesDiffs(t *testing.T) {
	h, c, id := startedTopicsWatch(t, nsTopicA, nsTopicB)
	s := c.handler(id)

	s.HandleScalableCommand(topicsDiff(id, []string{nsTopicA}, []string{nsTopicC}))
	assert.Equal(t, []string{nsTopicB, nsTopicC}, h.awaitCall(t, 1))

	// Removing a topic the set lacks, or adding one it has, changes nothing. Updates are handled
	// in arrival order, so the snapshot's call is the second only if neither diff made a call.
	s.HandleScalableCommand(topicsDiff(id, []string{nsTopicX}, nil))
	s.HandleScalableCommand(topicsDiff(id, nil, []string{nsTopicB}))
	s.HandleScalableCommand(topicsSnapshot(id, nsTopicD))
	assert.Equal(t, []string{nsTopicD}, h.awaitCall(t, 2))
	h.w.close()
	assert.Len(t, h.calls(), 2)
}

func TestTopicsWatchFailsBeforeFirstSnapshot(t *testing.T) {
	const within = time.Second
	t.Run("error update", func(t *testing.T) {
		h := newScalableTopicsWatchHarness(t)
		res := h.startAsync(context.Background())
		c, cmd := h.awaitWatch(t, 0)
		id := cmd.GetWatchId()
		c.handler(id).HandleScalableCommand(topicsErrorUpdate(id, pb.ServerError_AuthorizationError))

		r := awaitTopicsStart(t, res, within)
		assert.ErrorIs(t, r.err, ErrAuthorization)
		assert.Nil(t, r.topics)
		assert.True(t, isClosed(h.w.done), "start closed the watch")
		assert.False(t, c.registered(id))
	})
	t.Run("connection closed", func(t *testing.T) {
		h := newScalableTopicsWatchHarness(t)
		res := h.startAsync(context.Background())
		c, cmd := h.awaitWatch(t, 0)
		c.Close() // notifies ScalableSessionClosed

		r := awaitTopicsStart(t, res, within)
		assert.ErrorIs(t, r.err, ErrNotConnected)
		assert.True(t, isClosed(h.w.done), "start closed the watch")
		assert.Equal(t, []uint64{cmd.GetWatchId()}, c.unregisteredIDs())
		assert.Equal(t, 1, h.pool.getConnectionCalls(), "no reconnect before the first snapshot")
	})
	t.Run("broker without scalable topics", func(t *testing.T) {
		h := newTopicsWatchHarness(t, &fakePool{}, topicsWatchServiceURL, "public/default", nil)

		r := awaitTopicsStart(t, h.startAsync(context.Background()), within)
		assert.ErrorIs(t, r.err, ErrNotSupported)
		assert.Contains(t, r.err.Error(), "broker does not support scalable topics")
		assert.True(t, isClosed(h.w.done), "start closed the watch")
		require.Equal(t, 1, h.pool.getConnectionCalls())
		c := h.pool.connAt(0)
		assert.Empty(t, tcCommands(c, pb.BaseCommand_WATCH_SCALABLE_TOPICS))
		assert.Equal(t, 0, c.registrationCount())
	})
	t.Run("http service URL", func(t *testing.T) {
		h := newTopicsWatchHarness(t, &fakePool{scalable: true}, &url.URL{Scheme: "http", Host: "service:8080"},
			"public/default", nil)

		r := awaitTopicsStart(t, h.startAsync(context.Background()), within)
		assert.ErrorIs(t, r.err, ErrInvalidServiceURL)
		assert.Contains(t, r.err.Error(), "namespace subscription requires a pulsar:// or pulsar+ssl:// service URL")
		assert.True(t, isClosed(h.w.done), "start closed the watch")
		assert.Equal(t, 0, h.pool.getConnectionCalls())
	})
}

func TestTopicsWatchReconnectsWithHash(t *testing.T) {
	h, c1, id1 := startedTopicsWatch(t, nsTopicA, nsTopicB)

	c1.Close() // notifies ScalableSessionClosed
	c2, cmd := h.awaitWatch(t, 1)
	addrs := h.pool.getConnectionAddrs()
	require.Len(t, addrs, 2)
	assert.Equal(t, [2]string{internal.ProxyToAnyBrokerURL.String(), topicsWatchServiceURL.String()}, addrs[1])
	id2 := cmd.GetWatchId()
	assert.NotEqual(t, id1, id2, "each attach takes a new watch id")
	assert.True(t, c2.registered(id2))
	assert.Equal(t, "public/default", cmd.GetNamespace())
	require.NotNil(t, cmd.CurrentHash, "a re-attach sends the hash of the current set")
	assert.Equal(t, "ad97d07d", cmd.GetCurrentHash())

	// The hash matched, so no snapshot follows: the set is kept and later diffs apply.
	c2.handler(id2).HandleScalableCommand(topicsDiff(id2, nil, []string{nsTopicC}))
	assert.Equal(t, []string{nsTopicA, nsTopicB, nsTopicC}, h.awaitCall(t, 1))
	h.w.close()
	assert.Len(t, h.calls(), 1)
}

func TestTopicsWatchRetriesAfterFirstSnapshot(t *testing.T) {
	h, c1, _ := startedTopicsWatch(t, nsTopicA, nsTopicB)
	c1.Close()
	c2, cmd2 := h.awaitWatch(t, 1)
	id2 := cmd2.GetWatchId()

	c2.handler(id2).HandleScalableCommand(topicsErrorUpdate(id2, pb.ServerError_ServiceNotReady))
	c3, cmd3 := h.awaitWatch(t, 2)
	assert.False(t, c2.registered(id2), "the failed session is unregistered")
	id3 := cmd3.GetWatchId()
	assert.NotEqual(t, id2, id3)
	assert.True(t, c3.registered(id3))
	assert.Equal(t, "ad97d07d", cmd3.GetCurrentHash())
	h.w.close()
	assert.Empty(t, h.calls())
}

// A broker that rejects every re-attach is retried with a growing delay, not every 100 ms: the
// rejection undoes the backoff reset of a re-attach with a hash.
func TestTopicsWatchBacksOffRejectedReattach(t *testing.T) {
	h, c1, _ := startedTopicsWatch(t, nsTopicA)
	c1.Close()

	// The re-attaches come about 100, 300 and 700 ms after the close; the next one 1.5 s after it.
	stop := time.Now().Add(time.Second)
	for i := 1; time.Now().Before(stop); {
		c := h.pool.connAt(i)
		if c == nil || len(tcCommands(c, pb.BaseCommand_WATCH_SCALABLE_TOPICS)) == 0 {
			time.Sleep(time.Millisecond)
			continue
		}
		id := tcCommands(c, pb.BaseCommand_WATCH_SCALABLE_TOPICS)[0].(*pb.CommandWatchScalableTopics).GetWatchId()
		c.handler(id).HandleScalableCommand(topicsErrorUpdate(id, pb.ServerError_AuthorizationError))
		i++
	}
	n := h.pool.getConnectionCalls()
	assert.GreaterOrEqual(t, n, 3, "a rejected re-attach is retried")
	assert.LessOrEqual(t, n, 5, "a rejected re-attach is retried with a growing delay")
	h.w.close()
	assert.Empty(t, h.calls())
}

func TestTopicsWatchDropsSupersededSession(t *testing.T) {
	h, c1, id1 := startedTopicsWatch(t, nsTopicA, nsTopicB)
	old := c1.handler(id1)
	c1.Close()
	c2, cmd := h.awaitWatch(t, 1)
	id2 := cmd.GetWatchId()

	// A connection can still deliver to a session it no longer holds; those events are dropped.
	old.HandleScalableCommand(topicsDiff(id1, []string{nsTopicA}, []string{nsTopicC}))
	old.HandleScalableCommand(topicsSnapshot(id1, nsTopicX))
	old.ScalableSessionClosed()
	c2.handler(id2).HandleScalableCommand(topicsDiff(id2, nil, []string{nsTopicD}))
	assert.Equal(t, []string{nsTopicA, nsTopicB, nsTopicD}, h.awaitCall(t, 1))
	assert.True(t, c2.registered(id2), "the current session is kept")
	h.w.close()
	assert.Len(t, h.calls(), 1)
	assert.Equal(t, 2, h.pool.getConnectionCalls())
}

func TestTopicsWatchStartBounds(t *testing.T) {
	t.Run("timeout", func(t *testing.T) {
		h := newScalableTopicsWatchHarness(t)
		topics, err := h.w.start(context.Background(), 50*time.Millisecond)
		assert.ErrorIs(t, err, ErrTimeout)
		assert.Nil(t, topics)
		assert.True(t, isClosed(h.w.done), "start closed the watch")
	})
	t.Run("ctx deadline", func(t *testing.T) {
		h := newScalableTopicsWatchHarness(t)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := h.w.start(ctx, dagWatchWait)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.NotErrorIs(t, err, ErrTimeout, "the expiry of the caller's deadline is the caller's error")
	})
	t.Run("cancelled", func(t *testing.T) {
		h := newScalableTopicsWatchHarness(t)
		ctx, cancel := context.WithCancel(context.Background())
		res := h.startAsync(ctx)
		c, cmd := h.awaitWatch(t, 0)
		cancel()

		r := awaitTopicsStart(t, res, dagWatchWait)
		assert.ErrorIs(t, r.err, context.Canceled)
		id := cmd.GetWatchId()
		assert.False(t, c.registered(id), "start closed the watch")
		closes := tcCommands(c, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE)
		require.Len(t, closes, 1)
		assert.Equal(t, id, closes[0].(*pb.CommandWatchScalableTopicsClose).GetWatchId())
	})
}

func TestTopicsWatchCloseSendsClose(t *testing.T) {
	h, c1, _ := startedTopicsWatch(t, nsTopicA)
	c1.Close()
	c2, cmd := h.awaitWatch(t, 1)
	id2 := cmd.GetWatchId()

	h.w.close()
	assert.False(t, c2.registered(id2))
	assert.Equal(t, []uint64{id2}, c2.unregisteredIDs())
	closes := tcCommands(c2, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE)
	require.Len(t, closes, 1)
	assert.Equal(t, id2, closes[0].(*pb.CommandWatchScalableTopicsClose).GetWatchId(), "the current id")
	assert.Empty(t, tcCommands(c1, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE))

	h.w.close()
	assert.Len(t, tcCommands(c2, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE), 1, "close is idempotent")
}

func TestTopicsWatchCloseWaitsForDial(t *testing.T) {
	pool := newHoldPool(&fakePool{scalable: true})
	w := newTopicsWatch(topicsWatchDeps{
		pool:        pool,
		rpc:         &fakeRPC{},
		serviceHost: func() (*url.URL, error) { return topicsWatchServiceURL, nil },
		logger:      log.DefaultNopLogger(),
	}, "public/default", nil, func([]string) {})
	t.Cleanup(w.close)
	res := make(chan topicsStartResult, 1)
	go func() {
		topics, err := w.start(context.Background(), dagWatchWait)
		res <- topicsStartResult{topics: topics, err: err}
	}()

	assertNoConnectionAfterClose(t, pool, w.close)

	// The watch is closed once close has returned: start reports the closed watch.
	r := awaitTopicsStart(t, res, dagWatchWait)
	assert.ErrorIs(t, r.err, ErrAlreadyClosed, "got %v", r.err)
}

func TestTopicsWatchDepsFrom(t *testing.T) {
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	d := topicsWatchDepsFrom(c)
	assert.Equal(t, c.internals.CnxPool, d.pool)
	assert.Equal(t, c.internals.RPCClient, d.rpc)
	host, err := d.serviceHost()
	require.NoError(t, err)
	assert.Equal(t, "pulsar://localhost:6650", host.String())
}
