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
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

const (
	ctrlTestTopic = "topic://public/default/stream"
	ctrlTestSub   = "sub"
	ctrlTestName  = "consumer-a"
)

// ctrlRequest is a request sent with fakeCtrlConn.SendRequest.
type ctrlRequest struct {
	requestID uint64
	cmd       *pb.BaseCommand
	callback  func(*pb.BaseCommand, error)
	// registeredAtSend is whether the consumer of a subscribe had a session registered when
	// the subscribe was sent.
	registeredAtSend bool
	done             bool // the callback was called
}

// fakeCtrlConn is a controller connection. It records its assignment-session registrations and
// the requests sent on it, which the test answers, except for the unsubscribes, which it answers
// with success at once unless holdUnsubscribes is set.
type fakeCtrlConn struct {
	internal.Connection // nil: only the methods below are implemented

	scalable bool
	proxied  bool

	mu               sync.Mutex
	closed           bool
	failSends        bool                                       // SendRequest fails at once
	holdUnsubscribes bool                                       // the test answers the unsubscribes
	sessions         map[uint64]internal.ScalableSessionHandler // registered now
	handlers         map[uint64]internal.ScalableSessionHandler // the last registered under each id
	registrations    int
	unregistered     []uint64
	requests         []*ctrlRequest
}

func newFakeCtrlConn(scalable bool) *fakeCtrlConn {
	return &fakeCtrlConn{
		scalable: scalable,
		sessions: make(map[uint64]internal.ScalableSessionHandler),
		handlers: make(map[uint64]internal.ScalableSessionHandler),
	}
}

func (c *fakeCtrlConn) SupportsScalableTopics() bool { return c.scalable }

func (c *fakeCtrlConn) IsProxied() bool { return c.proxied }

func (c *fakeCtrlConn) RegisterScalableSession(kind internal.ScalableSessionKind, id uint64,
	h internal.ScalableSessionHandler) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case kind != internal.ScalableSessionAssignment:
		return errors.New("unexpected session kind")
	case c.closed:
		return errors.New("connection closed")
	case c.sessions[id] != nil:
		return errors.New("session already registered")
	}
	c.sessions[id] = h
	c.handlers[id] = h
	c.registrations++
	return nil
}

func (c *fakeCtrlConn) UnregisterScalableSession(kind internal.ScalableSessionKind, id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if kind == internal.ScalableSessionAssignment {
		delete(c.sessions, id)
		c.unregistered = append(c.unregistered, id)
	}
}

// SendRequest records the request. On a closed connection, or with failSends set, it fails the
// request at once, as internal.connection does on a closed connection. Otherwise it answers an
// unsubscribe with success at once, unless holdUnsubscribes is set.
func (c *fakeCtrlConn) SendRequest(_ context.Context, requestID uint64, cmd *pb.BaseCommand,
	cb func(*pb.BaseCommand, error)) {
	c.mu.Lock()
	r := &ctrlRequest{requestID: requestID, cmd: cmd, callback: cb}
	if sub := cmd.GetScalableTopicSubscribe(); sub != nil {
		r.registeredAtSend = c.sessions[sub.GetConsumerId()] != nil
	}
	c.requests = append(c.requests, r)
	fail := c.closed || c.failSends
	r.done = fail
	answer := !fail && !c.holdUnsubscribes && cmd.GetScalableTopicUnsubscribe() != nil
	c.mu.Unlock()
	switch {
	case fail:
		cb(cmd, internal.ErrConnectionClosed)
	case answer:
		c.succeed(requestID)
	}
}

// CloseRequest fails the request if it is still pending, as internal.connection does.
func (c *fakeCtrlConn) CloseRequest(requestID uint64, err error) {
	if r := c.take(requestID); r != nil {
		r.callback(nil, err)
	}
}

// Close drops the registered sessions and notifies them, then fails the pending requests, as
// internal.connection does.
func (c *fakeCtrlConn) Close() {
	c.mu.Lock()
	c.closed = true
	sessions := c.sessions
	c.sessions = make(map[uint64]internal.ScalableSessionHandler)
	var pending []*ctrlRequest
	for _, r := range c.requests {
		if !r.done {
			r.done = true
			pending = append(pending, r)
		}
	}
	c.mu.Unlock()
	for _, h := range sessions {
		h.ScalableSessionClosed()
	}
	for _, r := range pending {
		r.callback(nil, internal.ErrConnectionClosed)
	}
}

// take marks the pending request with requestID as answered and returns it, or nil if there is
// none.
func (c *fakeCtrlConn) take(requestID uint64) *ctrlRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.requests {
		if r.requestID == requestID && !r.done {
			r.done = true
			return r
		}
	}
	return nil
}

// answer completes the pending subscribe with requestID with resp, on the calling goroutine,
// and reports whether it was pending.
func (c *fakeCtrlConn) answer(requestID uint64, resp *pb.CommandScalableTopicSubscribeResponse) bool {
	r := c.take(requestID)
	if r == nil {
		return false
	}
	resp.RequestId = proto.Uint64(requestID)
	r.callback(&pb.BaseCommand{
		Type:                           pb.BaseCommand_SCALABLE_TOPIC_SUBSCRIBE_RESPONSE.Enum(),
		ScalableTopicSubscribeResponse: resp,
	}, nil)
	return true
}

// succeed completes the pending request with requestID with CommandSuccess, as the broker
// answers an unsubscribe, on the calling goroutine, and reports whether it was pending.
func (c *fakeCtrlConn) succeed(requestID uint64) bool {
	r := c.take(requestID)
	if r == nil {
		return false
	}
	r.callback(&pb.BaseCommand{
		Type:    pb.BaseCommand_SUCCESS.Enum(),
		Success: &pb.CommandSuccess{RequestId: proto.Uint64(requestID)},
	}, nil)
	return true
}

// pending reports whether the request with requestID was sent and is still pending.
func (c *fakeCtrlConn) pending(requestID uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.requests {
		if r.requestID == requestID {
			return !r.done
		}
	}
	return false
}

// push delivers an assignment update to the session registered under consumerID, on the
// calling goroutine, and reports whether there is one.
func (c *fakeCtrlConn) push(consumerID uint64, a *pb.ScalableConsumerAssignment) bool {
	c.mu.Lock()
	h := c.sessions[consumerID]
	c.mu.Unlock()
	if h == nil {
		return false
	}
	h.HandleScalableCommand(assignmentUpdate(consumerID, a))
	return true
}

func assignmentUpdate(consumerID uint64, a *pb.ScalableConsumerAssignment) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_SCALABLE_TOPIC_ASSIGNMENT_UPDATE.Enum(),
		ScalableTopicAssignmentUpdate: &pb.CommandScalableTopicAssignmentUpdate{
			ConsumerId: proto.Uint64(consumerID),
			Assignment: a,
		},
	}
}

func (c *fakeCtrlConn) setFailSends(fail bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failSends = fail
}

func (c *fakeCtrlConn) setHoldUnsubscribes(hold bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.holdUnsubscribes = hold
}

func (c *fakeCtrlConn) subscribes() []*pb.CommandScalableTopicSubscribe {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*pb.CommandScalableTopicSubscribe
	for _, r := range c.requests {
		if s := r.cmd.GetScalableTopicSubscribe(); s != nil {
			out = append(out, s)
		}
	}
	return out
}

func (c *fakeCtrlConn) unsubscribes() []*pb.CommandScalableTopicUnsubscribe {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*pb.CommandScalableTopicUnsubscribe
	for _, r := range c.requests {
		if u := r.cmd.GetScalableTopicUnsubscribe(); u != nil {
			out = append(out, u)
		}
	}
	return out
}

// sentTypes returns the types of the requests sent, in order.
func (c *fakeCtrlConn) sentTypes() []pb.BaseCommand_Type {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]pb.BaseCommand_Type, 0, len(c.requests))
	for _, r := range c.requests {
		out = append(out, r.cmd.GetType())
	}
	return out
}

func (c *fakeCtrlConn) registeredAtSend(requestID uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.requests {
		if r.requestID == requestID {
			return r.registeredAtSend
		}
	}
	return false
}

func (c *fakeCtrlConn) registered(id uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessions[id] != nil
}

// handler returns the handler last registered under id, even if it was unregistered since.
func (c *fakeCtrlConn) handler(id uint64) internal.ScalableSessionHandler {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.handlers[id]
}

func (c *fakeCtrlConn) registrationCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.registrations
}

// ctrlLocator is a locate function that hands out a new fakeCtrlConn on each call that does not
// fail.
type ctrlLocator struct {
	mu       sync.Mutex
	scalable bool
	failing  bool // every call fails
	calls    []time.Time
	conns    []*fakeCtrlConn
}

func (l *ctrlLocator) locate(context.Context) (controllerTarget, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, time.Now())
	if l.failing {
		return controllerTarget{}, errors.New("controller unreachable")
	}
	c := newFakeCtrlConn(l.scalable)
	l.conns = append(l.conns, c)
	return controllerTarget{topic: ctrlTestTopic, cnx: c}, nil
}

func (l *ctrlLocator) setFailing(failing bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failing = failing
}

func (l *ctrlLocator) callTimes() []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// connAt returns the connection the i-th successful locate call handed out, or nil.
func (l *ctrlLocator) connAt(i int) *fakeCtrlConn {
	l.mu.Lock()
	defer l.mu.Unlock()
	if i < len(l.conns) {
		return l.conns[i]
	}
	return nil
}

// subscribeCount returns the number of subscribes sent on all connections.
func (l *ctrlLocator) subscribeCount() int {
	l.mu.Lock()
	conns := slices.Clone(l.conns)
	l.mu.Unlock()
	n := 0
	for _, c := range conns {
		n += len(c.subscribes())
	}
	return n
}

// assignmentRecorder records the assignments passed to onAssignment.
type assignmentRecorder struct {
	mu  sync.Mutex
	got []*assignment
}

func (r *assignmentRecorder) onAssignment(a *assignment) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, a)
}

func (r *assignmentRecorder) get() []*assignment {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.got)
}

func (r *assignmentRecorder) epochs() []uint64 {
	got := r.get()
	out := make([]uint64, 0, len(got))
	for _, a := range got {
		out = append(out, a.epoch)
	}
	return out
}

// await waits until onAssignment has received n assignments.
func (r *assignmentRecorder) await(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(r.get()) >= n }, dagWatchWait, time.Millisecond)
}

type sessionFakes struct {
	client *Client
	loc    *ctrlLocator
	rec    *assignmentRecorder
}

// newSessionFakes returns the fakes of a session on a client with operationTimeout.
func newSessionFakes(operationTimeout time.Duration) *sessionFakes {
	return &sessionFakes{
		client: &Client{
			internals: &v5bridge.ClientInternals{
				RPCClient:        &fakeRPC{},
				Logger:           log.DefaultNopLogger(),
				OperationTimeout: operationTimeout,
			},
			children: make(map[child]struct{}),
		},
		loc: &ctrlLocator{scalable: true},
		rec: &assignmentRecorder{},
	}
}

// newSession returns a session that locates its controller with f.loc and passes its
// assignments to f.rec. The test closes it.
func (f *sessionFakes) newSession(t *testing.T) *assignmentSession {
	s := newAssignmentSession(f.client, "stream", ctrlTestSub, ctrlTestName, pb.ScalableConsumerType_STREAM,
		f.rec.onAssignment)
	s.locate = f.loc.locate
	t.Cleanup(s.close)
	return s
}

// awaitSubscribe waits for the subscribe sent on the connection of the i-th successful locate
// call.
func (f *sessionFakes) awaitSubscribe(t *testing.T, i int) (*fakeCtrlConn, *pb.CommandScalableTopicSubscribe) {
	t.Helper()
	require.Eventually(t, func() bool {
		c := f.loc.connAt(i)
		return c != nil && len(c.subscribes()) > 0
	}, dagWatchWait, time.Millisecond)
	c := f.loc.connAt(i)
	return c, c.subscribes()[0]
}

// startedSession returns a session whose initial assignment, at epoch 5 with segment 1, arrived
// on the first connection, with that connection and its subscribe.
func (f *sessionFakes) startedSession(t *testing.T) (*assignmentSession, *fakeCtrlConn,
	*pb.CommandScalableTopicSubscribe) {
	t.Helper()
	s := f.newSession(t)
	res := startSessionAsync(s)
	c, sub := f.awaitSubscribe(t, 0)
	require.True(t, c.answer(sub.GetRequestId(), okResponse(5, 1)))
	require.NoError(t, awaitSessionStart(t, res).err)
	return s, c, sub
}

type sessionStartResult struct {
	topic   string
	initial *assignment
	err     error
}

// startSessionAsync calls s.start on another goroutine, since start blocks until the first
// assignment.
func startSessionAsync(s *assignmentSession) <-chan sessionStartResult {
	ch := make(chan sessionStartResult, 1)
	go func() {
		topic, initial, err := s.start(context.Background())
		ch <- sessionStartResult{topic: topic, initial: initial, err: err}
	}()
	return ch
}

func awaitSessionStart(t *testing.T, ch <-chan sessionStartResult) sessionStartResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(dagWatchWait):
		require.FailNow(t, "start did not return")
		return sessionStartResult{}
	}
}

// closeSessionAsync calls s.close on another goroutine and returns a channel that is closed once
// close returns.
func closeSessionAsync(s *assignmentSession) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.close()
	}()
	return done
}

// awaitUnsubscribe waits for the unsubscribe sent on c, and returns it.
func awaitUnsubscribe(t *testing.T, c *fakeCtrlConn) *pb.CommandScalableTopicUnsubscribe {
	t.Helper()
	require.Eventually(t, func() bool { return len(c.unsubscribes()) > 0 }, dagWatchWait, time.Millisecond)
	return c.unsubscribes()[0]
}

func awaitClosed(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(dagWatchWait):
		require.FailNow(t, "close did not return")
	}
}

// ctrlAssignment returns an assignment at epoch of whole segments with ids.
func ctrlAssignment(epoch uint64, ids ...int64) *pb.ScalableConsumerAssignment {
	a := &pb.ScalableConsumerAssignment{LayoutEpoch: proto.Uint64(epoch)}
	for _, id := range ids {
		a.Segments = append(a.Segments, &pb.ScalableAssignedSegment{
			SegmentId:    proto.Uint64(uint64(id)),
			HashStart:    proto.Uint32(0),
			HashEnd:      proto.Uint32(0xffff),
			SegmentTopic: proto.String(fmt.Sprintf("segment://public/default/stream/0000-ffff-%d", id)),
		})
	}
	return a
}

func okResponse(epoch uint64, ids ...int64) *pb.CommandScalableTopicSubscribeResponse {
	return &pb.CommandScalableTopicSubscribeResponse{Assignment: ctrlAssignment(epoch, ids...)}
}

func segmentIDs(a *assignment) []int64 {
	out := make([]int64, 0, len(a.segments))
	for _, s := range a.segments {
		out = append(out, s.id)
	}
	return out
}

func TestAssignmentSessionSubscribes(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	s := f.newSession(t)
	res := startSessionAsync(s)

	c, sub := f.awaitSubscribe(t, 0)
	assert.Equal(t, ctrlTestTopic, sub.GetTopic(), "the topic the locate resolved")
	assert.Equal(t, ctrlTestSub, sub.GetSubscription())
	assert.Equal(t, ctrlTestName, sub.GetConsumerName())
	require.NotNil(t, sub.ConsumerType)
	assert.Equal(t, pb.ScalableConsumerType_STREAM, sub.GetConsumerType())
	assert.Equal(t, uint64(1), sub.GetConsumerId(), "the id from RPCClient.NewConsumerID")
	assert.True(t, c.registeredAtSend(sub.GetRequestId()), "the session was registered before the subscribe")
	assert.True(t, c.registered(sub.GetConsumerId()))
	assert.Equal(t, 1, c.registrationCount())

	require.True(t, c.answer(sub.GetRequestId(), okResponse(3, 1)))
	r := awaitSessionStart(t, res)
	require.NoError(t, r.err)
	assert.Equal(t, ctrlTestTopic, r.topic)
	require.NotNil(t, r.initial)
	assert.Equal(t, uint64(3), r.initial.epoch)
	assert.Equal(t, []int64{1}, segmentIDs(r.initial))
	got := f.rec.get()
	require.Len(t, got, 1, "onAssignment gets the initial assignment too")
	assert.Same(t, r.initial, got[0])
	assert.Same(t, c, s.connection())
}

func TestAssignmentSessionSendsConsumerType(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	s := newAssignmentSession(f.client, "stream", "group-a", ctrlTestName, pb.ScalableConsumerType_CHECKPOINT,
		f.rec.onAssignment)
	s.locate = f.loc.locate
	t.Cleanup(s.close)
	_ = startSessionAsync(s)

	_, sub := f.awaitSubscribe(t, 0)
	assert.Equal(t, pb.ScalableConsumerType_CHECKPOINT, sub.GetConsumerType())
	assert.Equal(t, "group-a", sub.GetSubscription())
}

func TestAssignmentSessionStartFailsOnErrorResponse(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	s := f.newSession(t)
	res := startSessionAsync(s)

	c, sub := f.awaitSubscribe(t, 0)
	require.True(t, c.answer(sub.GetRequestId(), &pb.CommandScalableTopicSubscribeResponse{
		Error:   pb.ServerError_TopicNotFound.Enum(),
		Message: proto.String("x"),
	}))
	r := awaitSessionStart(t, res)
	assert.True(t, errors.Is(r.err, ErrNotFound), "got %v", r.err)
	assert.Nil(t, r.initial)
	assert.False(t, c.registered(sub.GetConsumerId()), "the failed attempt is unregistered")
	assert.Never(t, func() bool { return f.loc.subscribeCount() > 1 }, 300*time.Millisecond, 10*time.Millisecond,
		"a failure before the first assignment is not retried")
	assert.Len(t, f.loc.callTimes(), 1)
	assert.Empty(t, f.rec.get())
	assert.Nil(t, s.connection())
}

func TestAssignmentSessionStartFailsWithoutScalableSupport(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	f.loc.scalable = false
	s := f.newSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), dagWatchWait)
	defer cancel()

	_, _, err := s.start(ctx)
	assert.True(t, errors.Is(err, ErrNotSupported), "got %v", err)
	s.close()
	c := f.loc.connAt(0)
	require.NotNil(t, c)
	assert.Equal(t, 0, c.registrationCount(), "nothing registered")
	assert.Empty(t, c.sentTypes(), "nothing sent")
}

func TestAssignmentSessionStartTimesOut(t *testing.T) {
	const operationTimeout = 200 * time.Millisecond
	f := newSessionFakes(operationTimeout)
	s := f.newSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), dagWatchWait)
	defer cancel()

	begin := time.Now()
	_, _, err := s.start(ctx)
	elapsed := time.Since(begin)
	assert.True(t, errors.Is(err, ErrTimeout), "got %v", err)
	assert.GreaterOrEqual(t, elapsed, operationTimeout)
	c := f.loc.connAt(0)
	require.NotNil(t, c)
	subs := c.subscribes()
	require.Len(t, subs, 1)
	assert.False(t, c.registered(subs[0].GetConsumerId()), "the failed attempt is unregistered")
	assert.Nil(t, s.connection())
}

func TestAssignmentSessionWithoutOperationTimeout(t *testing.T) {
	// An operation timeout of 0 or less leaves the wait for the subscribe's response unbounded, as
	// it leaves locate and the segment subscribes unbounded.
	for _, timeout := range []time.Duration{0, -time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			f := newSessionFakes(timeout)
			s := f.newSession(t)
			res := startSessionAsync(s)

			c, sub := f.awaitSubscribe(t, 0)
			select {
			case r := <-res:
				require.FailNow(t, "start returned before the subscribe's response", "error: %v", r.err)
			case <-time.After(200 * time.Millisecond):
			}
			require.True(t, c.answer(sub.GetRequestId(), okResponse(3, 1)), "the subscribe is still pending")
			r := awaitSessionStart(t, res)
			require.NoError(t, r.err)
			assert.Equal(t, uint64(3), r.initial.epoch)
		})
	}
}

func TestAssignmentSessionAppliesPushesByEpoch(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	_, c, sub := f.startedSession(t)
	id := sub.GetConsumerId()

	require.True(t, c.push(id, ctrlAssignment(4, 1)))
	require.True(t, c.push(id, ctrlAssignment(5, 1, 2)))
	require.True(t, c.push(id, ctrlAssignment(6, 2)))
	f.rec.await(t, 3)
	// Pushes are handled in arrival order: epoch 4 is older than the applied 5, while an equal
	// epoch replaces the assignment, as after a rebalance.
	assert.Equal(t, []uint64{5, 5, 6}, f.rec.epochs())
	got := f.rec.get()
	assert.Equal(t, []int64{1, 2}, segmentIDs(got[1]))
	assert.Equal(t, []int64{2}, segmentIDs(got[2]))
}

func TestAssignmentSessionHandlesResponseAndPushInArrivalOrder(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	_, c1, _ := f.startedSession(t)

	c1.Close()
	c2, sub := f.awaitSubscribe(t, 1)
	// The connection's goroutine completes the subscribe and then delivers a push.
	require.True(t, c2.answer(sub.GetRequestId(), okResponse(8, 1)))
	require.True(t, c2.push(sub.GetConsumerId(), ctrlAssignment(8, 1, 2)))
	f.rec.await(t, 3)
	assert.Equal(t, []uint64{5, 8, 8}, f.rec.epochs())
	got := f.rec.get()
	assert.Equal(t, []int64{1}, segmentIDs(got[1]))
	assert.Equal(t, []int64{1, 2}, segmentIDs(got[2]), "the push received last is applied last")
}

func TestAssignmentSessionReconnects(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	s, c1, sub1 := f.startedSession(t)
	id := sub1.GetConsumerId()
	old := c1.handler(id)

	closedAt := time.Now()
	c1.Close()
	c2, sub2 := f.awaitSubscribe(t, 1)
	calls := f.loc.callTimes()
	require.Len(t, calls, 2)
	delay := calls[1].Sub(closedAt)
	assert.GreaterOrEqual(t, delay, 90*time.Millisecond, "the backoff starts at about 100 ms")
	assert.Less(t, delay, time.Second, "the backoff starts at about 100 ms")
	assert.Equal(t, id, sub2.GetConsumerId(), "the consumer id is fixed for the session")
	assert.NotEqual(t, sub1.GetRequestId(), sub2.GetRequestId(), "each attempt has a new request id")
	assert.Equal(t, ctrlTestTopic, sub2.GetTopic())
	assert.Equal(t, ctrlTestName, sub2.GetConsumerName())
	assert.True(t, c2.registeredAtSend(sub2.GetRequestId()))
	assert.Same(t, c2, s.connection())

	require.True(t, c2.answer(sub2.GetRequestId(), okResponse(5, 1)))
	f.rec.await(t, 2)
	assert.Equal(t, []uint64{5, 5}, f.rec.epochs())
	assert.Equal(t, []int64{1}, segmentIDs(f.rec.get()[1]))

	// The connection can still deliver to the superseded attempt's handler; that is dropped.
	old.HandleScalableCommand(assignmentUpdate(id, ctrlAssignment(9, 3)))
	old.ScalableSessionClosed()
	require.True(t, c2.push(id, ctrlAssignment(6, 1)))
	f.rec.await(t, 3)
	assert.Equal(t, []uint64{5, 5, 6}, f.rec.epochs())
	assert.True(t, c2.registered(id), "the current registration is kept")
	assert.Len(t, f.loc.callTimes(), 2, "no reconnect")
}

func TestAssignmentSessionReconnectFailuresKeepRetrying(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	s, c1, _ := f.startedSession(t)

	f.loc.setFailing(true)
	closedAt := time.Now()
	c1.Close()
	require.Eventually(t, func() bool { return len(f.loc.callTimes()) >= 4 }, dagWatchWait, time.Millisecond)
	calls := f.loc.callTimes()
	d1, d2, d3 := calls[1].Sub(closedAt), calls[2].Sub(calls[1]), calls[3].Sub(calls[2])
	assert.GreaterOrEqual(t, d1, 90*time.Millisecond)
	assert.Greater(t, d2, d1, "the delays grow")
	assert.Greater(t, d3, d2, "the delays grow")

	// The session now waits about 800 ms before its next attempt.
	begin := time.Now()
	s.close()
	assert.Less(t, time.Since(begin), 500*time.Millisecond, "close does not wait for the backoff")
	assert.Len(t, f.loc.callTimes(), 4, "no attempt after close")
	assert.Len(t, f.rec.get(), 1, "only the initial assignment was passed on")
}

func TestAssignmentSessionCloseUnsubscribes(t *testing.T) {
	f := newSessionFakes(dagWatchWait)
	s, c, sub := f.startedSession(t)
	id := sub.GetConsumerId()
	c.setHoldUnsubscribes(true)

	done := closeSessionAsync(s)
	unsub := awaitUnsubscribe(t, c)
	assert.Never(t, func() bool { return isDone(done) }, 200*time.Millisecond, 5*time.Millisecond,
		"close waits for the unsubscribe's reply")
	assert.False(t, c.registered(id), "close unregisters the session")
	assert.Equal(t, id, unsub.GetConsumerId())
	assert.NotEqual(t, sub.GetRequestId(), unsub.GetRequestId(), "the unsubscribe has its own request id")
	require.True(t, c.succeed(unsub.GetRequestId()))
	awaitClosed(t, done)
	assert.Equal(t, []pb.BaseCommand_Type{
		pb.BaseCommand_SCALABLE_TOPIC_SUBSCRIBE, pb.BaseCommand_SCALABLE_TOPIC_UNSUBSCRIBE,
	}, c.sentTypes())
	assert.Nil(t, s.connection())

	s.close()
	assert.Len(t, c.unsubscribes(), 1, "close is idempotent")
}

// TestAssignmentSessionCloseUnsubscribeUnanswered covers the unsubscribes that get no reply: close
// still returns, once the send fails, the connection closes or the operation timeout elapses.
func TestAssignmentSessionCloseUnsubscribeUnanswered(t *testing.T) {
	t.Run("send fails", func(t *testing.T) {
		f := newSessionFakes(dagWatchWait)
		s, c, sub := f.startedSession(t)
		c.setFailSends(true)

		began := time.Now()
		awaitClosed(t, closeSessionAsync(s))
		assert.Less(t, time.Since(began), time.Second, "close returns once the send fails")
		unsubs := c.unsubscribes()
		require.Len(t, unsubs, 1, "the unsubscribe was sent")
		assert.Equal(t, sub.GetConsumerId(), unsubs[0].GetConsumerId())
		assert.False(t, c.registered(sub.GetConsumerId()))
	})
	t.Run("connection closes", func(t *testing.T) {
		f := newSessionFakes(dagWatchWait)
		s, c, _ := f.startedSession(t)
		c.setHoldUnsubscribes(true)

		done := closeSessionAsync(s)
		awaitUnsubscribe(t, c)
		began := time.Now()
		c.Close()
		awaitClosed(t, done)
		assert.Less(t, time.Since(began), time.Second, "close returns once the connection closes")
	})
	t.Run("no reply", func(t *testing.T) {
		const operationTimeout = 300 * time.Millisecond
		f := newSessionFakes(operationTimeout)
		s, c, _ := f.startedSession(t)
		c.setHoldUnsubscribes(true)

		began := time.Now()
		awaitClosed(t, closeSessionAsync(s))
		elapsed := time.Since(began)
		assert.GreaterOrEqual(t, elapsed, operationTimeout, "close waits for the reply up to the operation timeout")
		assert.Less(t, elapsed, operationTimeout+time.Second, "the operation timeout bounds the wait")
		unsubs := c.unsubscribes()
		require.Len(t, unsubs, 1)
		assert.False(t, c.pending(unsubs[0].GetRequestId()), "the unanswered unsubscribe is dropped from the connection")
	})
}

func TestAssignmentSessionCloseUnsubscribesAfterInFlightSubscribe(t *testing.T) {
	// The operation timeout is long, so only the answer settles the subscribe.
	f := newSessionFakes(time.Minute)
	s := f.newSession(t)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, _, err := s.start(ctx)
		errCh <- err
	}()

	c, sub := f.awaitSubscribe(t, 0)
	cancel()
	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(dagWatchWait):
		require.FailNow(t, "start did not return")
	}

	done := make(chan struct{})
	go func() {
		s.close()
		close(done)
	}()
	assert.Never(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, 200*time.Millisecond, 5*time.Millisecond, "close waits for the subscribe in flight")
	assert.Empty(t, c.unsubscribes())

	require.True(t, c.answer(sub.GetRequestId(), okResponse(3, 1)))
	awaitClosed(t, done)
	assert.Equal(t, []pb.BaseCommand_Type{
		pb.BaseCommand_SCALABLE_TOPIC_SUBSCRIBE, pb.BaseCommand_SCALABLE_TOPIC_UNSUBSCRIBE,
	}, c.sentTypes(), "the unsubscribe follows the registration")
	assert.Equal(t, sub.GetConsumerId(), c.unsubscribes()[0].GetConsumerId())
	assert.False(t, c.registered(sub.GetConsumerId()))
	assert.Empty(t, f.rec.get(), "a closing session passes no assignment on")
}

func TestLocateController(t *testing.T) {
	const (
		ctrlURL    = "pulsar://ctrl:6650"
		ctrlURLTLS = "pulsar+ssl://ctrl:6651"
	)
	cases := []struct {
		name        string
		tls         bool
		proxied     bool
		url, urlTLS string
		want        string // the controller URL connected to; "" for the DAG watch's connection
	}{
		{name: "controller URL", url: ctrlURL, urlTLS: ctrlURLTLS, want: ctrlURL},
		{name: "TLS controller URL", tls: true, url: ctrlURL, urlTLS: ctrlURLTLS, want: ctrlURLTLS},
		{name: "no controller URL"},
		{name: "proxied", proxied: true, url: ctrlURL, urlTLS: ctrlURLTLS},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newDagWatchFakes(true)
			f.pool.proxied = tc.proxied
			c := &Client{
				internals: &v5bridge.ClientInternals{
					LookupService:    f.lookup,
					CnxPool:          f.pool,
					RPCClient:        &fakeRPC{},
					Logger:           log.DefaultNopLogger(),
					OperationTimeout: dagWatchWait,
					TLSEnabled:       tc.tls,
				},
				children: make(map[child]struct{}),
			}
			s := newAssignmentSession(c, "orders", ctrlTestSub, ctrlTestName, pb.ScalableConsumerType_STREAM, nil)
			t.Cleanup(s.close)

			type locateResult struct {
				target controllerTarget
				err    error
			}
			res := make(chan locateResult, 1)
			go func() {
				target, err := s.locateController(context.Background())
				res <- locateResult{target: target, err: err}
			}()

			watchCnx, lookup := f.awaitLookup(t, 0)
			assert.True(t, lookup.GetCreateIfMissing())
			id := lookup.GetSessionId()
			upd := layoutUpdate(id, 1)
			if tc.url != "" {
				upd.ScalableTopicUpdate.Dag.ControllerBrokerUrl = proto.String(tc.url)
			}
			if tc.urlTLS != "" {
				upd.ScalableTopicUpdate.Dag.ControllerBrokerUrlTls = proto.String(tc.urlTLS)
			}
			watchCnx.handler(id).HandleScalableCommand(upd)

			var r locateResult
			select {
			case r = <-res:
			case <-time.After(dagWatchWait):
				require.FailNow(t, "locateController did not return")
			}
			require.NoError(t, r.err)
			assert.Equal(t, dagWatchTestTopic, r.target.topic, "the resolved topic name")
			addrs := f.pool.getConnectionAddrs()
			if tc.want == "" {
				assert.Same(t, watchCnx, r.target.cnx, "the subscribe goes on the DAG watch's connection")
				assert.Len(t, addrs, 1, "no connection to the controller")
			} else {
				require.Len(t, addrs, 2)
				assert.Equal(t, [2]string{tc.want, tc.want}, addrs[1])
				assert.Same(t, f.pool.connAt(1), r.target.cnx)
			}
			closes := watchCnx.closes()
			require.Len(t, closes, 1, "the DAG watch is closed")
			assert.Equal(t, id, closes[0].GetSessionId())
			assert.False(t, watchCnx.registered(id))
		})
	}
}

// TestAssignmentSessionLocatesWithoutCreating covers the session of a namespace consumer's child,
// whose lookups never create the topic, so that a topic deleted while the child is attached stays
// deleted: each locate, as after every reconnect, sends create_if_missing = false. A default
// session, as SubscribeStream's, creates a missing topic.
func TestAssignmentSessionLocatesWithoutCreating(t *testing.T) {
	// setup returns the session fakes on a client whose DAG watches use the returned fakes.
	setup := func() (*sessionFakes, *dagWatchFakes) {
		f, w := newSessionFakes(dagWatchWait), newDagWatchFakes(true)
		f.client.internals.LookupService, f.client.internals.CnxPool = w.lookup, w.pool
		return f, w
	}
	// locate runs a locate of s, answers its lookup, sent on the i-th connection of w, with a
	// layout without a controller URL, and returns that lookup.
	locate := func(t *testing.T, w *dagWatchFakes, s *assignmentSession, i int) *pb.CommandScalableTopicLookup {
		t.Helper()
		res := make(chan error, 1)
		go func() {
			_, err := s.locateController(context.Background())
			res <- err
		}()
		c, lookup := w.awaitLookup(t, i)
		id := lookup.GetSessionId()
		c.handler(id).HandleScalableCommand(layoutUpdate(id, 1))
		select {
		case err := <-res:
			require.NoError(t, err)
		case <-time.After(dagWatchWait):
			require.FailNow(t, "locateController did not return")
		}
		return lookup
	}

	t.Run("default", func(t *testing.T) {
		f, w := setup()
		s := f.newSession(t)
		assert.True(t, s.createIfMissing)
		assert.True(t, locate(t, w, s, 0).GetCreateIfMissing())
	})
	t.Run("without creating", func(t *testing.T) {
		f, w := setup()
		s := f.newSession(t)
		s.createIfMissing = false
		for i := range 2 {
			lookup := locate(t, w, s, i)
			require.NotNil(t, lookup.CreateIfMissing, "the broker's default is to create")
			assert.False(t, *lookup.CreateIfMissing, "locate %d", i)
		}
	})
	// subscribeStreamTopic gives the session of a child createIfMissing false, and leaves it true
	// for SubscribeStream.
	for _, tc := range []struct {
		name  string
		child *nsChildSpec[string]
		want  bool
	}{
		{name: "stream", want: true},
		{name: "stream child", child: &nsChildSpec[string]{
			queue: newReceiveQueue[string](1, nil),
			stamp: func(m *Message[string]) *Message[string] { return m },
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, w := setup()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			res := make(chan error, 1)
			go func() {
				_, err := subscribeStreamTopic(ctx, f.client, StringSchema(),
					StreamConsumerOptions{Topic: "orders", Subscription: ctrlTestSub}, tc.child)
				res <- err
			}()
			_, lookup := w.awaitLookup(t, 0)
			require.NotNil(t, lookup.CreateIfMissing)
			assert.Equal(t, tc.want, *lookup.CreateIfMissing)
			cancel()
			select {
			case err := <-res:
				assert.ErrorIs(t, err, context.Canceled)
			case <-time.After(dagWatchWait):
				require.FailNow(t, "subscribeStreamTopic did not return")
			}
		})
	}
}

// blockingPool is a fakePool whose GetConnection for blockURL blocks until release is closed.
type blockingPool struct {
	*fakePool

	blockURL string
	release  chan struct{}
	blocked  chan struct{} // capacity 1: receives a value when a call for blockURL starts
}

func (p *blockingPool) GetConnection(logical, physical *url.URL, idx int32) (internal.Connection, error) {
	if logical.String() == p.blockURL {
		select {
		case p.blocked <- struct{}{}:
		default:
		}
		<-p.release
	}
	return p.fakePool.GetConnection(logical, physical, idx)
}

// TestLocateControllerBoundedByTimeout covers a controller whose connection never completes:
// the locate gives up when the operation timeout elapses or its ctx ends, and closes its DAG
// watch.
func TestLocateControllerBoundedByTimeout(t *testing.T) {
	const ctrlURL = "pulsar://ctrl:6650"
	// setup returns a session whose GetConnection for the controller blocks until the test ends.
	setup := func(t *testing.T, operationTimeout time.Duration) (*dagWatchFakes, *blockingPool, *assignmentSession) {
		t.Helper()
		f := newDagWatchFakes(true)
		pool := &blockingPool{fakePool: f.pool, blockURL: ctrlURL, release: make(chan struct{}),
			blocked: make(chan struct{}, 1)}
		t.Cleanup(func() { close(pool.release) })
		c := &Client{
			internals: &v5bridge.ClientInternals{
				LookupService:    f.lookup,
				CnxPool:          pool,
				RPCClient:        &fakeRPC{},
				Logger:           log.DefaultNopLogger(),
				OperationTimeout: operationTimeout,
			},
			children: make(map[child]struct{}),
		}
		s := newAssignmentSession(c, "orders", ctrlTestSub, ctrlTestName, pb.ScalableConsumerType_STREAM, nil)
		t.Cleanup(s.close)
		return f, pool, s
	}
	// resolve hands the DAG watch its initial layout, which names the controller, and returns
	// the watch's connection.
	resolve := func(t *testing.T, f *dagWatchFakes) *fakeConn {
		t.Helper()
		watchCnx, lookup := f.awaitLookup(t, 0)
		id := lookup.GetSessionId()
		upd := layoutUpdate(id, 1)
		upd.ScalableTopicUpdate.Dag.ControllerBrokerUrl = proto.String(ctrlURL)
		watchCnx.handler(id).HandleScalableCommand(upd)
		return watchCnx
	}
	locateAsync := func(ctx context.Context, s *assignmentSession) <-chan error {
		ch := make(chan error, 1)
		go func() {
			_, err := s.locateController(ctx)
			ch <- err
		}()
		return ch
	}
	awaitErr := func(t *testing.T, ch <-chan error) error {
		t.Helper()
		select {
		case err := <-ch:
			return err
		case <-time.After(dagWatchWait):
			require.FailNow(t, "locateController did not return")
			return nil
		}
	}
	awaitBlocked := func(t *testing.T, pool *blockingPool) {
		t.Helper()
		select {
		case <-pool.blocked:
		case <-time.After(dagWatchWait):
			require.FailNow(t, "no GetConnection for the controller")
		}
	}

	t.Run("operation timeout", func(t *testing.T) {
		const operationTimeout = 200 * time.Millisecond
		f, pool, s := setup(t, operationTimeout)
		begin := time.Now()
		res := locateAsync(context.Background(), s)
		watchCnx := resolve(t, f)
		awaitBlocked(t, pool)

		err := awaitErr(t, res)
		elapsed := time.Since(begin)
		assert.True(t, errors.Is(err, ErrTimeout), "got %v", err)
		assert.GreaterOrEqual(t, elapsed, operationTimeout)
		assert.Less(t, elapsed, 2*time.Second)
		assert.Len(t, watchCnx.closes(), 1, "the DAG watch is closed")
	})

	t.Run("ctx cancelled", func(t *testing.T) {
		f, pool, s := setup(t, time.Minute)
		ctx, cancel := context.WithCancel(context.Background())
		res := locateAsync(ctx, s)
		watchCnx := resolve(t, f)
		awaitBlocked(t, pool)

		cancel()
		err := awaitErr(t, res)
		assert.ErrorIs(t, err, context.Canceled)
		assert.Len(t, watchCnx.closes(), 1, "the DAG watch is closed")
	})

	t.Run("session closed", func(t *testing.T) {
		f, pool, s := setup(t, time.Minute)
		res := startSessionAsync(s)
		watchCnx := resolve(t, f)
		awaitBlocked(t, pool)

		begin := time.Now()
		s.close()
		assert.Less(t, time.Since(begin), 2*time.Second)
		assert.Len(t, watchCnx.closes(), 1, "the locate ended, closing its DAG watch, before close returned")
		r := awaitSessionStart(t, res)
		assert.True(t, errors.Is(r.err, ErrAlreadyClosed), "got %v", r.err)
	})
}
