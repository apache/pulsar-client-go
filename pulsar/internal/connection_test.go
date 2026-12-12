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
	"context"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/auth"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestConnectionRejectRequestsAfterClose(t *testing.T) {
	c := newTestConnection()

	c.Close()

	assertConnectionClosed(t, c)
}

func TestConnectionSendRequestRaceWithClose(t *testing.T) {
	// Regression test for concurrent Add/Wait on WaitGroup during Close.
	//
	// Without proper synchronization in registerIncomingRequest(), calling
	// WaitGroup.Add(1) and checking state under c.mu.RLock(), a concurrent
	// failLeftRequestsWhenClose() calling WaitGroup.Wait() could race with Add()
	// in Go 1.25+, causing panic: "sync: WaitGroup is reused before previous Wait has returned"
	//
	// This test directly exercises the synchronization:
	// 1. Many goroutines call registerIncomingRequest() to Add() to the WaitGroup
	// 2. While they are still running, failLeftRequestsWhenClose() calls Wait()
	// 3. The connection transitions to closed so new registrations are rejected
	//    and existing ones drain, letting Wait() return
	// 4. The test verifies no panic occurs during the Add/Wait overlap

	const (
		numTrials     = 10
		numGoroutines = 50
	)

	for trial := 0; trial < numTrials; trial++ {
		c := newTestConnection()

		startCh := make(chan struct{})
		stopCh := make(chan struct{})
		panicCh := make(chan any, 1)

		var wg sync.WaitGroup
		var registerCount int32

		// Producer goroutines that register requests
		for i := 0; i < numGoroutines; i++ {
			wg.Add(1)

			go func() {
				defer wg.Done()
				defer func() {
					if r := recover(); r != nil {
						panicCh <- r
					}
				}()

				<-startCh

				for {
					select {
					case <-stopCh:
						return
					default:
					}

					// Call registerIncomingRequest() directly to exercise the WaitGroup Add/state check
					if c.registerIncomingRequest() {
						atomic.AddInt32(&registerCount, 1)
						c.incomingRequestsWG.Done()
					}
				}
			}()
		}

		// Start producers
		close(startCh)

		// Let producers run and accumulate pending adds
		time.Sleep(20 * time.Millisecond)

		// Transition the connection to closed — this runs under the write lock,
		// matching the real Close() flow. After this, registerIncomingRequest()
		// will reject new Add() calls, but goroutines already past the state
		// check and holding RLock will still complete their Add()/Done().
		c.mu.Lock()
		c.setStateClosed()
		c.mu.Unlock()

		// Immediately start failLeftRequestsWhenClose() in a goroutine — it
		// calls Wait(). With the fix, goroutines that already called Add()
		// under RLock will finish their Done(), and no new Add() can happen
		// because setStateClosed() above drained pending RLock holders. Without
		// the fix, a goroutine slipping through could call Add() after Wait()
		// returns, causing "WaitGroup is reused before previous Wait has returned".
		drainDone := make(chan struct{})
		go func() {
			defer func() {
				if r := recover(); r != nil {
					panicCh <- r
				}
			}()
			c.failLeftRequestsWhenClose()
			close(drainDone)
		}()

		// Signal producers to stop
		close(stopCh)

		// Wait for drain to complete
		select {
		case <-drainDone:
		case <-time.After(5 * time.Second):
			t.Fatal("failLeftRequestsWhenClose() did not complete (deadlock in WaitGroup)")
		}

		// Wait for all producers to finish (they should already be done)
		wg.Wait()

		// Check for panic
		select {
		case p := <-panicCh:
			t.Fatalf("trial %d: panic during WaitGroup race: %v", trial, p)
		default:
		}

		t.Logf("trial %d: %d successful registers", trial, atomic.LoadInt32(&registerCount))
	}
}

func assertConnectionClosed(t *testing.T, c *connection) {
	t.Helper()

	callbackCh := make(chan error, 1)

	c.SendRequest(
		context.Background(),
		999,
		&pb.BaseCommand{},
		func(_ *pb.BaseCommand, err error) {
			callbackCh <- err
		},
	)

	select {
	case err := <-callbackCh:
		assert.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("SendRequest callback was not invoked")
	}

	assert.Error(t, c.SendRequestNoWait(context.Background(), &pb.BaseCommand{}))

	released := make(chan struct{}, 1)

	buf := NewBufferPool().GetBuffer(8)
	buf.SetReleaseCallback(func() {
		released <- struct{}{}
	})

	c.WriteData(context.Background(), buf)

	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("WriteData buffer was not released")
	}
}

func newTestConnection() *connection {
	opts := connectionOptions{
		logicalAddr:       &url.URL{Host: "test:6650"},
		physicalAddr:      &url.URL{Host: "test:6650"},
		connectionTimeout: time.Second,
		keepAliveInterval: 30 * time.Second,
		logger:            log.DefaultNopLogger(),
		metrics:           newMockMetrics(),
	}

	c := newConnection(opts)

	require.NotNil(&testing.T{}, c)

	return c
}

// newMockMetrics creates Metrics with real prometheus counters for testing.
func newMockMetrics() *Metrics {
	return &Metrics{
		ConnectionsClosed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "test_connections_closed",
		}),
		ConnectionsEstablishmentErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "test_connections_establishment_errors",
		}),
		ConnectionsHandshakeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "test_connections_handshake_errors",
		}),
	}
}

// A panic on a goroutine the connection owns must not escape it. recover only
// reaches the goroutine it runs in, so each goroutine this package starts defers
// its own guard; without them a fault while talking to one broker terminates the
// whole process rather than the connection.
func TestRecoverPanicClosesConnection(t *testing.T) {
	c := newTestConnection()

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer c.recoverPanic()

		panic("simulated fault on a connection goroutine")
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("goroutine did not return")
	}

	assert.True(t, c.closed(), "the connection should be closed after a recovered panic")
	assertConnectionClosed(t, c)
}

// The guard must tolerate being deferred on a connection that is already closed,
// since the panicking path may have closed it on the way out. Close is
// idempotent, so this must not panic a second time.
func TestRecoverPanicOnAlreadyClosedConnection(t *testing.T) {
	c := newTestConnection()
	c.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer c.recoverPanic()

		panic("simulated fault after close")
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("goroutine did not return")
	}

	assert.True(t, c.closed())
}

type fakeScalableHandler struct {
	commands atomic.Int32
	closed   atomic.Int32
}

func (h *fakeScalableHandler) HandleScalableCommand(_ *pb.BaseCommand) { h.commands.Add(1) }
func (h *fakeScalableHandler) ScalableSessionClosed()                  { h.closed.Add(1) }

func TestConnectionStoresBrokerFeatureFlags(t *testing.T) {
	c := newTestConnection()
	assert.False(t, c.SupportsScalableTopics())
	c.setBrokerFeatureFlags(&pb.FeatureFlags{SupportsScalableTopics: proto.Bool(true)})
	assert.True(t, c.SupportsScalableTopics())
	assert.False(t, c.SupportsTCMetadataDiscovery())
}

func TestConnectionDispatchesScalableTopicUpdate(t *testing.T) {
	c := newTestConnection()
	h := &fakeScalableHandler{}
	require.NoError(t, c.RegisterScalableSession(ScalableSessionDagWatch, 7, h))
	assert.Error(t, c.RegisterScalableSession(ScalableSessionDagWatch, 7, h))

	send := func(id uint64) {
		c.receivedCommand(&pb.BaseCommand{
			Type:                pb.BaseCommand_SCALABLE_TOPIC_UPDATE.Enum(),
			ScalableTopicUpdate: &pb.CommandScalableTopicUpdate{SessionId: proto.Uint64(id)},
		}, nil)
	}
	send(7)
	assert.Equal(t, int32(1), h.commands.Load())
	send(8)
	assert.Equal(t, int32(1), h.commands.Load())
	assert.False(t, c.closed())

	c.UnregisterScalableSession(ScalableSessionDagWatch, 7)
	send(7)
	assert.Equal(t, int32(1), h.commands.Load())
}

func TestConnectionDispatchesScalableAssignmentUpdate(t *testing.T) {
	c := newTestConnection()
	dag := &fakeScalableHandler{}
	assign := &fakeScalableHandler{}
	require.NoError(t, c.RegisterScalableSession(ScalableSessionDagWatch, 7, dag))
	require.NoError(t, c.RegisterScalableSession(ScalableSessionAssignment, 7, assign))

	send := func(id uint64) {
		c.receivedCommand(&pb.BaseCommand{
			Type: pb.BaseCommand_SCALABLE_TOPIC_ASSIGNMENT_UPDATE.Enum(),
			ScalableTopicAssignmentUpdate: &pb.CommandScalableTopicAssignmentUpdate{
				ConsumerId: proto.Uint64(id),
			},
		}, nil)
	}
	send(7)
	assert.Equal(t, int32(1), assign.commands.Load())
	assert.Equal(t, int32(0), dag.commands.Load())
	send(8)
	assert.Equal(t, int32(1), assign.commands.Load())
	assert.False(t, c.closed())

	c.UnregisterScalableSession(ScalableSessionAssignment, 7)
	send(7)
	assert.Equal(t, int32(1), assign.commands.Load())
	assert.Equal(t, int32(0), dag.commands.Load())
}

func TestConnectionCompletesScalableSubscribeResponse(t *testing.T) {
	c := newTestConnection()
	var got *pb.BaseCommand
	var gotErr error
	calls := 0
	c.pendingReqs[42] = &request{
		id: proto.Uint64(42),
		callback: func(cmd *pb.BaseCommand, err error) {
			calls++
			got, gotErr = cmd, err
		},
	}

	send := func(id uint64) {
		c.receivedCommand(&pb.BaseCommand{
			Type: pb.BaseCommand_SCALABLE_TOPIC_SUBSCRIBE_RESPONSE.Enum(),
			ScalableTopicSubscribeResponse: &pb.CommandScalableTopicSubscribeResponse{
				RequestId: proto.Uint64(id),
				Error:     pb.ServerError_TopicNotFound.Enum(),
			},
		}, nil)
	}
	send(42)
	require.Equal(t, 1, calls)
	require.NoError(t, gotErr)
	assert.Equal(t, pb.BaseCommand_SCALABLE_TOPIC_SUBSCRIBE_RESPONSE, got.GetType())
	assert.Equal(t, pb.ServerError_TopicNotFound, got.GetScalableTopicSubscribeResponse().GetError())
	_, pending := c.pendingReqs[42]
	assert.False(t, pending)

	send(43)
	assert.False(t, c.closed())
}

func TestConnectionNotifiesScalableSessionsOnClose(t *testing.T) {
	c := newTestConnection()
	h := &fakeScalableHandler{}
	require.NoError(t, c.RegisterScalableSession(ScalableSessionDagWatch, 7, h))
	c.Close()
	c.Close()
	assert.Equal(t, int32(1), h.closed.Load())
	assert.Error(t, c.RegisterScalableSession(ScalableSessionDagWatch, 9, h))
}

func TestConnectionScalableSessionKeepsConnectionNonIdle(t *testing.T) {
	c := newTestConnection()
	h := &fakeScalableHandler{}
	require.NoError(t, c.RegisterScalableSession(ScalableSessionDagWatch, 7, h))
	c.lastActive = time.Now().Add(-time.Hour)
	assert.False(t, c.CheckIdle(time.Minute))

	// the non-idle check above refreshed lastActive; age it again
	c.UnregisterScalableSession(ScalableSessionDagWatch, 7)
	c.lastActive = time.Now().Add(-time.Hour)
	assert.True(t, c.CheckIdle(time.Minute))
}

// recordingConsumerHandler counts the consumer notifications a connection delivers.
type recordingConsumerHandler struct {
	reachedEndOfTopic atomic.Int32
}

func (h *recordingConsumerHandler) MessageReceived(_ *pb.CommandMessage, _ Buffer) error {
	return nil
}

func (h *recordingConsumerHandler) ActiveConsumerChanged(_ bool) {}

func (h *recordingConsumerHandler) ConnectionClosed(_ Connection, _ *pb.CommandCloseConsumer) {}

func (h *recordingConsumerHandler) SetRedirectedClusterURI(_ string) {}

func (h *recordingConsumerHandler) ReachedEndOfTopic() {
	h.reachedEndOfTopic.Add(1)
}

// recordingListener is a producer registered on a connection. It records how often the connection
// told it that it was closed, and whether it recovers from send errors on its own.
type recordingListener struct {
	recovers bool
	closed   atomic.Int32
}

func (l *recordingListener) ReceivedSendReceipt(_ *pb.CommandSendReceipt) {}

func (l *recordingListener) ConnectionClosed(_ Connection, _ *pb.CommandCloseProducer) {
	l.closed.Add(1)
}

func (l *recordingListener) SetRedirectedClusterURI(_ string) {}

func (l *recordingListener) RecoversFromSendError() bool { return l.recovers }

func persistenceError(producerID uint64) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_SEND_ERROR.Enum(),
		SendError: &pb.CommandSendError{
			ProducerId: proto.Uint64(producerID),
			SequenceId: proto.Uint64(1),
			Error:      pb.ServerError_PersistenceError.Enum(),
			Message:    proto.String("fenced"),
		},
	}
}

// A send error that the connection does not handle, such as the PersistenceError a write gets
// while its topic is sealed, makes a producer that recovers on its own reconnect: the connection
// unregisters it and tells it, and stays open for the other producers on it, which may have
// messages in flight whose receipts would be lost with the connection.
func TestSendErrorReconnectsOnlyARecoveringProducer(t *testing.T) {
	c := newTestConnection()
	defer c.Close()

	failing, other := &recordingListener{recovers: true}, &recordingListener{recovers: true}
	require.NoError(t, c.RegisterListener(1, failing))
	require.NoError(t, c.RegisterListener(2, other))

	c.receivedCommand(persistenceError(1), nil)

	assert.False(t, c.closed(), "the connection stays open")
	assert.Equal(t, int32(1), failing.closed.Load(), "the producer that got the error reconnects")
	assert.Equal(t, int32(0), other.closed.Load(), "the other producer is not disturbed")
	c.mu.RLock()
	_, registered := c.listeners[1]
	c.mu.RUnlock()
	assert.False(t, registered, "the producer that got the error is unregistered until it reconnects")

	// The other writes it had in flight fail too while it reconnects.
	c.receivedCommand(persistenceError(1), nil)
	assert.False(t, c.closed(), "the connection stays open")
	assert.Equal(t, int32(1), failing.closed.Load(), "the producer is reconnecting already")

	// Once it is connected again, a send error makes it reconnect again.
	require.NoError(t, c.RegisterListener(1, failing))
	c.receivedCommand(persistenceError(1), nil)
	assert.False(t, c.closed(), "the connection stays open")
	assert.Equal(t, int32(2), failing.closed.Load(), "the producer reconnects again")
}

func closeProducer(producerID uint64) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type:          pb.BaseCommand_CLOSE_PRODUCER.Enum(),
		CloseProducer: &pb.CommandCloseProducer{ProducerId: proto.Uint64(producerID), RequestId: proto.Uint64(1)},
	}
}

// When the broker seals a segment, it closes the producer of the segment, and the writes that the
// producer had in flight can then fail with a PersistenceError: the connection already unregistered
// the producer, which is reconnecting. The send errors are dropped, and the connection stays open.
func TestSendErrorAfterCloseProducerOfRecoveringProducer(t *testing.T) {
	c := newTestConnection()
	defer c.Close()

	l := &recordingListener{recovers: true}
	require.NoError(t, c.RegisterListener(7, l))

	c.receivedCommand(closeProducer(7), nil)
	c.receivedCommand(persistenceError(7), nil)

	assert.False(t, c.closed(), "the connection stays open")
	assert.Equal(t, int32(1), l.closed.Load(), "the producer reconnects once, for the CLOSE_PRODUCER")
}

// A send error that the connection does not handle still closes the connection when the producer
// that got it does not recover on its own, as a v4 producer, or is not registered.
func TestSendErrorClosesConnectionOtherwise(t *testing.T) {
	for name, tc := range map[string]struct {
		listener ConnectionListener
		setup    func(c *connection)
	}{
		// Wrapped, it has only the methods of ConnectionListener, as a v4 producer of another kind.
		"a producer without SendErrorRecoverer": {listener: struct{ ConnectionListener }{&recordingListener{recovers: true}}},
		"a producer that does not recover":      {listener: &recordingListener{recovers: false}},
		"a producer not on the connection":      {},
		"a producer that does not recover, closed by the broker": {
			listener: &recordingListener{recovers: false},
			setup:    func(c *connection) { c.receivedCommand(closeProducer(1), nil) },
		},
		"a recovering producer that closed": {
			listener: &recordingListener{recovers: true},
			setup: func(c *connection) {
				c.receivedCommand(closeProducer(1), nil)
				c.UnregisterListener(1)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newTestConnection()
			defer c.Close()
			if tc.listener != nil {
				require.NoError(t, c.RegisterListener(1, tc.listener))
			}
			if tc.setup != nil {
				tc.setup(c)
			}

			c.receivedCommand(persistenceError(1), nil)

			assert.True(t, c.closed(), "the connection closes")
		})
	}
}

// The broker sends REACHED_END_OF_TOPIC once a consumer has consumed every message
// of a terminated topic. It is a notification, not a protocol error, so the
// connection must stay open and the consumer must be told about it.
func TestReachedEndOfTopicDoesNotCloseConnection(t *testing.T) {
	c := newTestConnection()
	defer c.Close()

	handler := &recordingConsumerHandler{}
	require.NoError(t, c.AddConsumeHandler(7, handler))

	c.receivedCommand(&pb.BaseCommand{
		Type:              pb.BaseCommand_REACHED_END_OF_TOPIC.Enum(),
		ReachedEndOfTopic: &pb.CommandReachedEndOfTopic{ConsumerId: proto.Uint64(7)},
	}, nil)

	assert.False(t, c.closed(), "REACHED_END_OF_TOPIC must not close the connection")
	assert.Equal(t, int32(1), handler.reachedEndOfTopic.Load(), "the consumer should be notified once")
}

// A REACHED_END_OF_TOPIC for a consumer that is not registered on this connection
// is logged and ignored; it must not close the connection either.
func TestReachedEndOfTopicUnknownConsumerDoesNotCloseConnection(t *testing.T) {
	c := newTestConnection()
	defer c.Close()

	c.receivedCommand(&pb.BaseCommand{
		Type:              pb.BaseCommand_REACHED_END_OF_TOPIC.Enum(),
		ReachedEndOfTopic: &pb.CommandReachedEndOfTopic{ConsumerId: proto.Uint64(99)},
	}, nil)

	assert.False(t, c.closed(), "REACHED_END_OF_TOPIC for an unknown consumer must not close the connection")
}

func TestConnectionDispatchesTcAssignmentsUpdate(t *testing.T) {
	c := newTestConnection()
	dag := &fakeScalableHandler{}
	tc := &fakeScalableHandler{}
	require.NoError(t, c.RegisterScalableSession(ScalableSessionDagWatch, 7, dag))
	require.NoError(t, c.RegisterScalableSession(ScalableSessionTcWatch, 7, tc))

	send := func(id uint64) {
		c.receivedCommand(&pb.BaseCommand{
			Type:                     pb.BaseCommand_WATCH_TC_ASSIGNMENTS_UPDATE.Enum(),
			WatchTcAssignmentsUpdate: &pb.CommandWatchTcAssignmentsUpdate{WatchId: proto.Uint64(id)},
		}, nil)
	}
	send(7)
	assert.Equal(t, int32(1), tc.commands.Load())
	assert.Equal(t, int32(0), dag.commands.Load())
	send(8)
	assert.Equal(t, int32(1), tc.commands.Load())
	assert.False(t, c.closed())

	c.UnregisterScalableSession(ScalableSessionTcWatch, 7)
	send(7)
	assert.Equal(t, int32(1), tc.commands.Load())
	assert.Equal(t, int32(0), dag.commands.Load())
}

func TestConnectCommandProxyTarget(t *testing.T) {
	proxy := &url.URL{Scheme: "pulsar", Host: "proxy:6650"}
	broker := &url.URL{Scheme: "pulsar", Host: "broker:6650"}
	tests := []struct {
		name     string
		logical  *url.URL
		physical *url.URL
		want     *string
	}{
		{"any broker through a proxy", ProxyToAnyBrokerURL, proxy, proto.String("")},
		{"named broker through a proxy", broker, proxy, proto.String("broker:6650")},
		{"direct", broker, broker, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newTestConnection()
			c.logicalAddr = tt.logical
			c.physicalAddr = tt.physical
			c.auth = auth.NewAuthDisabled()
			got := c.connectCommand(nil).ProxyToBrokerUrl
			if tt.want == nil {
				assert.Nil(t, got)
			} else {
				require.NotNil(t, got)
				assert.Equal(t, *tt.want, *got)
			}
		})
	}
}

func TestConnectionDispatchesScalableTopicsWatchUpdate(t *testing.T) {
	c := newTestConnection()
	topics := &fakeScalableHandler{}
	tc := &fakeScalableHandler{}
	require.NoError(t, c.RegisterScalableSession(ScalableSessionTopicsWatch, 7, topics))
	require.NoError(t, c.RegisterScalableSession(ScalableSessionTcWatch, 7, tc))

	send := func(id uint64) {
		c.receivedCommand(&pb.BaseCommand{
			Type:                      pb.BaseCommand_WATCH_SCALABLE_TOPICS_UPDATE.Enum(),
			WatchScalableTopicsUpdate: &pb.CommandWatchScalableTopicsUpdate{WatchId: proto.Uint64(id)},
		}, nil)
	}
	send(7)
	assert.Equal(t, int32(1), topics.commands.Load())
	assert.Equal(t, int32(0), tc.commands.Load())
	send(8)
	assert.Equal(t, int32(1), topics.commands.Load())
	assert.Equal(t, int32(0), tc.commands.Load())
	assert.False(t, c.closed())
}
