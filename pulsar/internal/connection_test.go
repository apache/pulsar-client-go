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
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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

func TestConnectionRejectsDialCompletingAfterClose(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.TLS = &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		close(started)
		<-release
		return &server.TLS.Certificates[0], nil
	}}
	server.StartTLS()
	defer func() {
		server.CloseClientConnections()
		server.Close()
	}()
	cnx := newTestConnection()
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	cnx.physicalAddr = address
	cnx.tlsOptions = &TLSOptions{TLSConfig: &tls.Config{
		InsecureSkipVerify: true, // The test server uses a self-signed certificate.
		ServerName:         "localhost",
	}}
	result := make(chan bool, 1)
	go func() { result <- cnx.connect() }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("connection did not reach the TLS handshake")
	}
	cnx.Close()
	once.Do(func() { close(release) })
	select {
	case connected := <-result:
		require.False(t, connected)
	case <-time.After(time.Second):
		t.Fatal("dial did not finish after releasing the handshake")
	}
	cnx.mu.RLock()
	defer cnx.mu.RUnlock()
	require.Nil(t, cnx.cnx, "a completed dial must not publish a socket after Close")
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

func TestConnectionCloseBeforeStartDoesNotDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	var accepted atomic.Int32
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			cnx, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			accepted.Add(1)
			_ = cnx.Close()
		}
	}()

	addr := &url.URL{Scheme: "pulsar", Host: ln.Addr().String()}
	c := newConnection(connectionOptions{
		logicalAddr:       addr,
		physicalAddr:      addr,
		connectionTimeout: 2 * time.Second,
		keepAliveInterval: 30 * time.Second,
		auth:              auth.NewAuthDisabled(),
		logger:            log.DefaultNopLogger(),
		metrics:           newMockMetrics(),
	})

	c.Close()
	c.start()

	time.Sleep(50 * time.Millisecond)
	_ = ln.Close()
	<-acceptDone
	assert.Equal(t, int32(0), accepted.Load())
}

func TestConnectionCloseCancelsInFlightDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	acceptedCh := make(chan net.Conn, 1)
	go func() {
		cnx, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		acceptedCh <- cnx
	}()

	addr := &url.URL{Scheme: "pulsar+ssl", Host: ln.Addr().String()}
	c := newConnection(connectionOptions{
		logicalAddr:       addr,
		physicalAddr:      addr,
		tls:               &TLSOptions{AllowInsecureConnection: true},
		connectionTimeout: 10 * time.Second,
		keepAliveInterval: 30 * time.Second,
		auth:              auth.NewAuthDisabled(),
		logger:            log.DefaultNopLogger(),
		metrics:           newMockMetrics(),
	})

	c.start()

	var serverConn net.Conn
	select {
	case serverConn = <-acceptedCh:
	case <-time.After(5 * time.Second):
		c.Close()
		t.Fatal("server did not accept TLS dial")
	}
	defer serverConn.Close()

	// Server never replies to ClientHello so tls.Dialer blocks inside connect().
	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("connection.Close blocked waiting for in-flight dial timeout")
	}

	_ = serverConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1024)
	for {
		_, readErr := serverConn.Read(buf)
		if readErr != nil {
			var netErr net.Error
			assert.False(t, errors.As(readErr, &netErr) && netErr.Timeout(),
				"client socket stayed open after Close")
			break
		}
	}
}

type dialGateLogger struct {
	log.Logger
	once       *sync.Once
	beforeDial chan struct{}
	allowDial  chan struct{}
}

func (l *dialGateLogger) SubLogger(fields log.Fields) log.Logger {
	return &dialGateLogger{
		Logger:     l.Logger.SubLogger(fields),
		once:       l.once,
		beforeDial: l.beforeDial,
		allowDial:  l.allowDial,
	}
}

func (l *dialGateLogger) Info(args ...interface{}) {
	if len(args) == 1 && args[0] == "Connecting to broker" {
		l.once.Do(func() {
			close(l.beforeDial)
			<-l.allowDial
		})
	}
	l.Logger.Info(args...)
}

func TestConnectionCloseDiscardsCompletedDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	acceptDone := make(chan struct{})
	defer func() {
		_ = ln.Close()
		<-acceptDone
	}()

	acceptedCh := make(chan net.Conn, 1)
	go func() {
		defer close(acceptDone)
		cnx, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		acceptedCh <- cnx
	}()

	beforeDial := make(chan struct{})
	allowDial := make(chan struct{})
	var releaseOnce sync.Once
	releaseDial := func() {
		releaseOnce.Do(func() {
			close(allowDial)
		})
	}

	addr := &url.URL{Scheme: "pulsar", Host: ln.Addr().String()}
	c := newConnection(connectionOptions{
		logicalAddr:       addr,
		physicalAddr:      addr,
		connectionTimeout: 2 * time.Second,
		keepAliveInterval: 30 * time.Second,
		auth:              auth.NewAuthDisabled(),
		logger: &dialGateLogger{
			Logger:     log.DefaultNopLogger(),
			once:       &sync.Once{},
			beforeDial: beforeDial,
			allowDial:  allowDial,
		},
		metrics: newMockMetrics(),
	})
	defer c.Close()
	defer releaseDial()

	c.start()

	select {
	case <-beforeDial:
	case <-time.After(5 * time.Second):
		t.Fatal("connect goroutine did not reach dial")
	}

	c.mu.Lock()
	releaseDial()

	var serverConn net.Conn
	select {
	case serverConn = <-acceptedCh:
	case <-time.After(5 * time.Second):
		c.mu.Unlock()
		t.Fatal("server did not accept TCP dial")
	}
	defer serverConn.Close()

	// Simulate Close() marking the connection closed before connect() stores c.cnx.
	c.setStateClosed()
	c.mu.Unlock()

	select {
	case <-c.WaitForClose():
	case <-time.After(5 * time.Second):
		t.Fatal("connection did not finish closing after discarded dial")
	}
	c.Close()

	require.NoError(t, serverConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	buf := make([]byte, 1)
	n, readErr := serverConn.Read(buf)
	assert.Equal(t, 0, n)
	assert.ErrorIs(t, readErr, io.EOF)

	c.mu.RLock()
	storedCnx := c.cnx
	c.mu.RUnlock()
	assert.Nil(t, storedCnx)
}
