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
	"errors"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestNewRPCClient_InvalidURL_ShouldNotPanic(t *testing.T) {
	// Test that NewRPCClient doesn't panic with invalid URL
	invalidURL := "invalid://scheme"

	// This should not panic and should return an error
	_, err := NewRPCClient(invalidURL, nil, 0, log.DefaultNopLogger(), nil, "", nil, nil, nil, 0)
	assert.Error(t, err)
}

func TestLookupService_InvalidURL_ShouldNotPanic(t *testing.T) {
	// Create a minimal RPC client for testing
	validURL := "pulsar://localhost:6650"
	rpcClient, err := NewRPCClient(validURL, nil, 0, log.DefaultNopLogger(), nil, "", nil, nil, nil, 0)
	assert.NoError(t, err)

	// Test that LookupService doesn't panic with invalid URL
	_, err = rpcClient.LookupService("invalid://url")
	assert.Error(t, err)
}

func TestLookupService_InvalidScheme_ShouldNotPanic(t *testing.T) {
	// Create a minimal RPC client for testing
	validURL := "pulsar://localhost:6650"
	rpcClient, err := NewRPCClient(validURL, nil, 0, log.DefaultNopLogger(), nil, "", nil, nil, nil, 0)
	assert.NoError(t, err)

	// Test that LookupService doesn't panic with invalid scheme
	_, err = rpcClient.LookupService("ftp://localhost:21")
	assert.Error(t, err)
}

func newTestRPCClient(requestTimeout time.Duration) *rpcClient {
	return &rpcClient{
		requestTimeout: requestTimeout,
		log:            log.DefaultNopLogger(),
		metrics:        NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
	}
}

func TestRequestOnCnx_CancelledReturnsCauseAndCleansPending(t *testing.T) {
	c := newTestConnection()
	c.setStateReady()

	registered := make(chan struct{})
	go func() {
		req := <-c.incomingRequestsCh
		c.pendingLock.Lock()
		c.pendingReqs[*req.id] = req
		c.pendingLock.Unlock()
		close(registered)
	}()

	rpc := newTestRPCClient(5 * time.Second)
	cancelCause := errors.New("broker closed resource during connection")
	ctx, cancel := context.WithCancelCause(context.Background())

	reqID := uint64(7)
	errCh := make(chan error, 1)
	go func() {
		_, err := rpc.RequestOnCnx(ctx, c, reqID, pb.BaseCommand_PRODUCER, &pb.CommandProducer{
			Topic:      proto.String("persistent://public/default/test"),
			ProducerId: proto.Uint64(1),
			RequestId:  proto.Uint64(reqID),
		})
		errCh <- err
	}()

	<-registered
	cancel(cancelCause)

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, cancelCause)
	case <-time.After(time.Second):
		t.Fatal("RequestOnCnx did not return promptly after cancellation")
	}

	_, ok := c.findPendingRequest(reqID)
	assert.False(t, ok, "cancelled request should be removed from pendingReqs")

	// A late broker response for the cancelled request must be ignored without blocking.
	c.handleResponse(reqID, &pb.BaseCommand{
		Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
		ProducerSuccess: &pb.CommandProducerSuccess{
			RequestId:    proto.Uint64(reqID),
			ProducerName: proto.String("late-producer"),
		},
	})
}

func TestRequestOnCnx_TimeoutCleansPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConnection()
		c.setStateReady()

		stopCh := make(chan struct{})
		defer close(stopCh)
		registered := make(chan struct{})
		go func() {
			select {
			case req := <-c.incomingRequestsCh:
				c.pendingLock.Lock()
				c.pendingReqs[*req.id] = req
				c.pendingLock.Unlock()
				close(registered)
			case <-stopCh:
			}
		}()

		rpc := newTestRPCClient(40 * time.Millisecond)
		// The caller ctx must be cancellable so a failed assertion can unblock
		// RequestOnCnx and let the helper goroutine exit.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		reqID := uint64(9)
		errCh := make(chan error, 1)
		go func() {
			_, err := rpc.RequestOnCnx(ctx, c, reqID, pb.BaseCommand_PRODUCER, &pb.CommandProducer{
				Topic:      proto.String("persistent://public/default/test"),
				ProducerId: proto.Uint64(1),
				RequestId:  proto.Uint64(reqID),
			})
			errCh <- err
		}()

		synctest.Wait()

		select {
		case <-registered:
		default:
			cancel()
			t.Fatal("timed out request was not registered before the request timeout")
		}
		if _, ok := c.findPendingRequest(reqID); !ok {
			cancel()
			t.Fatal("timed out request was not in pendingReqs before the request timeout")
		}

		err := <-errCh
		require.ErrorIs(t, err, ErrRequestTimeOut)

		_, ok := c.findPendingRequest(reqID)
		assert.False(t, ok, "timed out request should be removed from pendingReqs")
	})
}

func TestRequestOnCnx_AlreadyCancelledSkipsSend(t *testing.T) {
	c := newTestConnection()
	c.setStateReady()

	rpc := newTestRPCClient(time.Second)
	cancelCause := errors.New("already cancelled")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(cancelCause)

	_, err := rpc.RequestOnCnx(ctx, c, 11, pb.BaseCommand_PRODUCER, &pb.CommandProducer{
		Topic:      proto.String("persistent://public/default/test"),
		ProducerId: proto.Uint64(1),
		RequestId:  proto.Uint64(11),
	})
	require.ErrorIs(t, err, cancelCause)
	assert.Equal(t, 0, len(c.incomingRequestsCh))
}

func TestRequestOnCnx_ProducerNotReadyCancelledByContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConnection()
		c.setStateReady()

		stopCh := make(chan struct{})
		defer close(stopCh)
		notReadyDelivered := make(chan struct{})
		go func() {
			select {
			case req := <-c.incomingRequestsCh:
				c.pendingLock.Lock()
				c.pendingReqs[*req.id] = req
				c.pendingLock.Unlock()

				// Deliver ProducerReady=false (WaitForExclusive queued response), which leaves
				// the request in pendingReqs and disables the request timeout.
				c.receivedCommand(&pb.BaseCommand{
					Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
					ProducerSuccess: &pb.CommandProducerSuccess{
						RequestId:     proto.Uint64(*req.id),
						ProducerName:  proto.String("queued-producer"),
						ProducerReady: proto.Bool(false),
					},
				}, nil)
				close(notReadyDelivered)
			case <-stopCh:
			}
		}()

		rpc := newTestRPCClient(40 * time.Millisecond)
		cancelCause := errors.New("broker closed while queued")
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)

		reqID := uint64(13)
		errCh := make(chan error, 1)
		go func() {
			_, err := rpc.RequestOnCnx(ctx, c, reqID, pb.BaseCommand_PRODUCER, &pb.CommandProducer{
				Topic:      proto.String("persistent://public/default/test"),
				ProducerId: proto.Uint64(1),
				RequestId:  proto.Uint64(reqID),
			})
			errCh <- err
		}()

		synctest.Wait()

		// synctest.Wait only guarantees other goroutines are durably blocked; it does
		// not guarantee the not-ready response was delivered. Check without blocking.
		select {
		case <-notReadyDelivered:
		default:
			cancel(cancelCause)
			t.Fatal("ProducerReady=false response was not delivered before the request timeout")
		}
		select {
		case err := <-errCh:
			cancel(cancelCause)
			t.Fatalf("request returned before the not-ready response was consumed: %v", err)
		default:
		}
		if _, ok := c.findPendingRequest(reqID); !ok {
			cancel(cancelCause)
			t.Fatal("queued producer request was not in pendingReqs")
		}

		// The sleep uses virtual time: if the internal timeout were still active,
		// errCh would already hold ErrRequestTimeOut at this point.
		time.Sleep(80 * time.Millisecond)
		select {
		case err := <-errCh:
			t.Fatalf("expected queued producer request to keep waiting, got %v", err)
		default:
		}

		cancel(cancelCause)
		err := <-errCh
		require.ErrorIs(t, err, cancelCause)

		_, ok := c.findPendingRequest(reqID)
		assert.False(t, ok, "queued producer request should be cleaned from pendingReqs on cancel")
	})
}

func TestRequestOnCnx_CancelWhileResponseBufferFullDoesNotDeadlock(t *testing.T) {
	c := newTestConnection()
	c.setStateReady()

	// Simulate the race where a ProducerReady=false notification has already filled
	// ch (capacity 1) when the select chooses ctx.Done() and invokes CloseRequest
	// synchronously on the same goroutine.
	for i := 0; i < 20; i++ {
		reqID := uint64(100 + i)
		cancelCause := errors.New("broker closed while producer not ready buffered")
		ctx, cancel := context.WithCancelCause(context.Background())

		go func() {
			req := <-c.incomingRequestsCh
			c.pendingLock.Lock()
			c.pendingReqs[*req.id] = req
			c.pendingLock.Unlock()

			// Deliver ProducerReady=false to fill ch, and immediately cancel ctx so
			// both ch and ctx.Done() are ready concurrently.
			c.receivedCommand(&pb.BaseCommand{
				Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
				ProducerSuccess: &pb.CommandProducerSuccess{
					RequestId:     proto.Uint64(*req.id),
					ProducerName:  proto.String("queued-producer"),
					ProducerReady: proto.Bool(false),
				},
			}, nil)
			cancel(cancelCause)
		}()

		rpc := newTestRPCClient(time.Second)
		errCh := make(chan error, 1)
		go func() {
			_, err := rpc.RequestOnCnx(ctx, c, reqID, pb.BaseCommand_PRODUCER, &pb.CommandProducer{
				Topic:      proto.String("persistent://public/default/test"),
				ProducerId: proto.Uint64(1),
				RequestId:  proto.Uint64(reqID),
			})
			errCh <- err
		}()

		select {
		case err := <-errCh:
			require.ErrorIs(t, err, cancelCause)
		case <-time.After(time.Second):
			t.Fatalf("iteration %d deadlocked when cancelling with buffered ProducerReady=false", i)
		}
	}
}

func TestRequestOnCnx_CancelWhileSendQueueFull(t *testing.T) {
	c := newTestConnection()
	c.setStateReady()

	// Fill incomingRequestsCh completely so enqueueing blocks.
	for i := 0; i < cap(c.incomingRequestsCh); i++ {
		c.incomingRequestsCh <- &request{}
	}

	rpc := newTestRPCClient(5 * time.Second)
	cancelCause := errors.New("cancelled while send queue full")
	ctx, cancel := context.WithCancelCause(context.Background())

	errCh := make(chan error, 1)
	go func() {
		_, err := rpc.RequestOnCnx(ctx, c, 200, pb.BaseCommand_PRODUCER, &pb.CommandProducer{
			Topic:      proto.String("persistent://public/default/test"),
			ProducerId: proto.Uint64(1),
			RequestId:  proto.Uint64(200),
		})
		errCh <- err
	}()

	time.Sleep(20 * time.Millisecond)
	cancel(cancelCause)

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, cancelCause)
	case <-time.After(time.Second):
		t.Fatal("RequestOnCnx stayed blocked on full incomingRequestsCh after cancel")
	}

	// Ensure cancellation during enqueue did not leak a cancelledReqs entry.
	c.pendingLock.Lock()
	_, remembered := c.cancelledReqs[200]
	c.pendingLock.Unlock()
	assert.False(t, remembered, "un-enqueued request must not populate cancelledReqs")
}

func TestRequestOnCnx_TimeoutWhileSendQueueFull(t *testing.T) {
	c := newTestConnection()
	c.setStateReady()

	for i := 0; i < cap(c.incomingRequestsCh); i++ {
		c.incomingRequestsCh <- &request{}
	}

	rpc := newTestRPCClient(30 * time.Millisecond)
	_, err := rpc.RequestOnCnx(context.Background(), c, 201, pb.BaseCommand_PRODUCER, &pb.CommandProducer{
		Topic:      proto.String("persistent://public/default/test"),
		ProducerId: proto.Uint64(1),
		RequestId:  proto.Uint64(201),
	})
	require.ErrorIs(t, err, ErrRequestTimeOut)

	c.pendingLock.Lock()
	_, remembered := c.cancelledReqs[201]
	c.pendingLock.Unlock()
	assert.False(t, remembered, "timed out un-enqueued request must not populate cancelledReqs")
}

func TestRequestOnCnx_CallerShorterDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConnection()
		c.setStateReady()

		stopCh := make(chan struct{})
		defer close(stopCh)
		registered := make(chan struct{})
		go func() {
			select {
			case req := <-c.incomingRequestsCh:
				c.pendingLock.Lock()
				c.pendingReqs[*req.id] = req
				c.pendingLock.Unlock()
				close(registered)
			case <-stopCh:
			}
		}()

		rpc := newTestRPCClient(5 * time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()

		reqID := uint64(202)
		errCh := make(chan error, 1)
		go func() {
			_, err := rpc.RequestOnCnx(ctx, c, reqID, pb.BaseCommand_PRODUCER, &pb.CommandProducer{
				Topic:      proto.String("persistent://public/default/test"),
				ProducerId: proto.Uint64(1),
				RequestId:  proto.Uint64(reqID),
			})
			errCh <- err
		}()

		synctest.Wait()

		// Wait does not guarantee registration: if the request returned early the
		// helper is still blocked on incomingRequestsCh. Check without blocking.
		select {
		case <-registered:
		default:
			cancel()
			t.Fatal("request was not registered before the caller deadline")
		}
		if _, ok := c.findPendingRequest(reqID); !ok {
			cancel()
			t.Fatal("request was not in pendingReqs before the caller deadline")
		}

		err := <-errCh
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.NotErrorIs(t, err, ErrRequestTimeOut)

		_, ok := c.findPendingRequest(reqID)
		assert.False(t, ok, "request cancelled by caller deadline should be removed from pendingReqs")
	})
}

func TestRequestOnCnxNoWait_CancelWhileSendQueueFull(t *testing.T) {
	c := newTestConnection()
	c.setStateReady()

	for i := 0; i < cap(c.incomingRequestsCh); i++ {
		c.incomingRequestsCh <- &request{}
	}

	rpc := newTestRPCClient(5 * time.Second)
	cancelCause := errors.New("cancelled no-wait send")
	ctx, cancel := context.WithCancelCause(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- rpc.RequestOnCnxNoWait(ctx, c, pb.BaseCommand_FLOW, &pb.CommandFlow{
			ConsumerId:     proto.Uint64(1),
			MessagePermits: proto.Uint32(10),
		})
	}()

	time.Sleep(20 * time.Millisecond)
	cancel(cancelCause)

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, cancelCause)
	case <-time.After(time.Second):
		t.Fatal("RequestOnCnxNoWait stayed blocked on full incomingRequestsCh after cancel")
	}
}

func TestRequestOnCnxNoWait_AlreadyCancelledSkipsSend(t *testing.T) {
	c := newTestConnection()
	c.setStateReady()

	rpc := newTestRPCClient(time.Second)
	cancelCause := errors.New("no-wait already cancelled")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(cancelCause)

	err := rpc.RequestOnCnxNoWait(ctx, c, pb.BaseCommand_FLOW, &pb.CommandFlow{
		ConsumerId:     proto.Uint64(1),
		MessagePermits: proto.Uint32(10),
	})
	require.ErrorIs(t, err, cancelCause)
	assert.Equal(t, 0, len(c.incomingRequestsCh))
}

// refusedPool simulates a service URL where every connection is refused, so
// requestToHost exhausts its retries without a broker. It records the time of
// each attempt.
type refusedPool struct {
	start    time.Time
	attempts []time.Duration
}

func (p *refusedPool) GetConnection(_, _ *url.URL, _ int32) (Connection, error) {
	p.attempts = append(p.attempts, time.Since(p.start))
	return nil, errors.New("connection refused")
}

func (p *refusedPool) GetConnections() map[string]Connection { return nil }

func (p *refusedPool) GenerateRoundRobinIndex() int32 { return 0 }

func (p *refusedPool) Close() {}

func newLookupRequest(c RPCClient) (uint64, pb.BaseCommand_Type, *pb.CommandLookupTopic) {
	return c.NewRequestID(), pb.BaseCommand_LOOKUP,
		&pb.CommandLookupTopic{Topic: proto.String("persistent://public/default/t")}
}

// lookupAttempts sends one lookup to a service URL that refuses every
// connection and returns the time of each attempt. The clock is fake, so the
// request runs to its timeout in no real time.
func lookupAttempts(t *testing.T, retryMaxBackoff, requestTimeout time.Duration) []time.Duration {
	t.Helper()
	var attempts []time.Duration
	synctest.Test(t, func(t *testing.T) {
		pool := &refusedPool{start: time.Now()}
		rpcClient, err := NewRPCClient("pulsar://localhost:6650", pool, requestTimeout,
			log.DefaultNopLogger(), nil, "", nil, nil, nil, retryMaxBackoff)
		require.NoError(t, err)
		requestID, cmdType, message := newLookupRequest(rpcClient)

		_, err = rpcClient.RequestToAnyBroker(requestID, cmdType, message)
		assert.Error(t, err)
		attempts = pool.attempts
	})
	return attempts
}

// firstAttemptAfter returns the first attempt made after the given time.
func firstAttemptAfter(attempts []time.Duration, after time.Duration) (time.Duration, bool) {
	for _, at := range attempts {
		if at > after {
			return at, true
		}
	}
	return 0, false
}

func TestRequestToAnyBroker_DefaultBackoffStaysSlow(t *testing.T) {
	attempts := lookupAttempts(t, 0, 32*time.Second)

	// The default doubles from 100ms: retries land at about 0.1, 0.3, 0.7, 1.5,
	// 3.1, 6.4, 12.8 and 25.6s, so a 32s timeout leaves room for 9 attempts.
	assert.Len(t, attempts, 9)
	// The first retry after the 16s mark waits for the 25.6s step.
	at, ok := firstAttemptAfter(attempts, 16*time.Second)
	require.True(t, ok)
	assert.GreaterOrEqual(t, at-16*time.Second, 9500*time.Millisecond)
}

func TestRequestToAnyBroker_RetryMaxBackoff(t *testing.T) {
	attempts := lookupAttempts(t, 2*time.Second, 32*time.Second)

	// Past the ramp-up every retry waits for the cap, 2s plus at most 20% jitter.
	for i := 5; i < len(attempts); i++ {
		assert.LessOrEqual(t, attempts[i]-attempts[i-1], 2400*time.Millisecond)
	}
	// So the first retry after the 16s mark no longer waits for the 25.6s step.
	at, ok := firstAttemptAfter(attempts, 16*time.Second)
	require.True(t, ok)
	assert.LessOrEqual(t, at-16*time.Second, 2400*time.Millisecond)
	assert.Greater(t, len(attempts), 9)
}

func TestStartupLookup_RetryMaxBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := &refusedPool{start: time.Now()}
		metrics := NewMetricsProvider(1, nil, prometheus.NewRegistry())
		rpc, err := NewRPCClient("pulsar://localhost:6650", pool, time.Minute,
			log.DefaultNopLogger(), metrics, "", nil, nil, nil, time.Second)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 32*time.Second)
		defer cancel()
		lookup, err := RPCClientWithContext(ctx, rpc).LookupService("")
		require.NoError(t, err)
		_, err = lookup.Lookup("persistent://public/default/t")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		cancel()
		synctest.Wait()

		// The startup wrapper must use the client's 1s cap, including jitter.
		for i := 4; i < len(pool.attempts); i++ {
			assert.LessOrEqual(t, pool.attempts[i]-pool.attempts[i-1], 1200*time.Millisecond)
		}
		at, ok := firstAttemptAfter(pool.attempts, 16*time.Second)
		require.True(t, ok)
		assert.LessOrEqual(t, at-16*time.Second, 1200*time.Millisecond)
		assert.Greater(t, len(pool.attempts), 9)
	})
}

type countingConnectionPool struct {
	ConnectionPool
	calls        int
	failUntil    int
	transientErr error
	onCloseAfter func()
}

func (p *countingConnectionPool) GetConnection(
	logicalAddr *url.URL, physicalAddr *url.URL, keySuffix int32,
) (Connection, error) {
	p.calls++
	if p.calls <= p.failUntil {
		if p.calls == p.failUntil && p.onCloseAfter != nil {
			p.onCloseAfter()
		}
		return nil, p.transientErr
	}
	return p.ConnectionPool.GetConnection(logicalAddr, physicalAddr, keySuffix)
}

func TestRequestToAnyBroker_ClosedPoolFailsFast(t *testing.T) {
	t.Run("already closed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			realPool := newTestConnectionPool()
			realPool.Close()

			pool := &countingConnectionPool{ConnectionPool: realPool}
			rpcClient, err := NewRPCClient("pulsar://localhost:6650", pool, 30*time.Second,
				log.DefaultNopLogger(), nil, "", nil, nil, nil, 0)
			require.NoError(t, err)
			requestID, cmdType, message := newLookupRequest(rpcClient)

			start := time.Now()
			_, err = rpcClient.RequestToAnyBroker(requestID, cmdType, message)
			elapsed := time.Since(start)

			require.ErrorIs(t, err, ErrConnectionPoolClosed)
			assert.NotErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, 1, pool.calls)
			assert.Zero(t, elapsed)
		})
	})

	t.Run("closed during retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			realPool := newTestConnectionPool()
			defer realPool.Close()

			pool := &countingConnectionPool{
				ConnectionPool: realPool,
				failUntil:      1,
				transientErr:   errors.New("connection refused"),
				onCloseAfter:   realPool.Close,
			}
			rpcClient, err := NewRPCClient("pulsar://localhost:6650", pool, 30*time.Second,
				log.DefaultNopLogger(), nil, "", nil, nil, nil, 0)
			require.NoError(t, err)
			requestID, cmdType, message := newLookupRequest(rpcClient)

			start := time.Now()
			_, err = rpcClient.RequestToAnyBroker(requestID, cmdType, message)
			elapsed := time.Since(start)

			require.ErrorIs(t, err, ErrConnectionPoolClosed)
			assert.NotErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, 2, pool.calls)
			assert.Less(t, elapsed, time.Second)
		})
	})
}

func TestStartupLookup_ClosedPoolFailsFast(t *testing.T) {
	for _, failUntil := range []int{0, 1} {
		name := "already closed"
		if failUntil == 1 {
			name = "closed during retry"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				realPool := newTestConnectionPool()
				defer realPool.Close()
				pool := &countingConnectionPool{
					ConnectionPool: realPool,
					failUntil:      failUntil,
					transientErr:   errors.New("connection refused"),
					onCloseAfter:   realPool.Close,
				}
				if failUntil == 0 {
					realPool.Close()
				}
				metrics := NewMetricsProvider(1, nil, prometheus.NewRegistry())
				rpc, err := NewRPCClient("pulsar://localhost:6650", pool, 30*time.Second,
					log.DefaultNopLogger(), metrics, "", nil, nil, nil, 0)
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				lookup, err := RPCClientWithContext(ctx, rpc).LookupService("")
				require.NoError(t, err)

				start := time.Now()
				_, err = lookup.Lookup("persistent://public/default/test")

				require.ErrorIs(t, err, ErrConnectionPoolClosed)
				assert.NotErrorIs(t, err, context.DeadlineExceeded)
				assert.Equal(t, failUntil+1, pool.calls)
				assert.Less(t, time.Since(start), time.Second)
				assert.NoError(t, ctx.Err(), "lookup cancellation must not cancel the startup context")
			})
		})
	}
}
