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
	"errors"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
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

// answeringConnection answers each request with its answers, in order, on a goroutine of its own,
// as a connection calls back from its read loop.
type answeringConnection struct {
	Connection
	answers []*pb.BaseCommand
}

func (c *answeringConnection) SendRequest(_ uint64, _ *pb.BaseCommand, callback func(*pb.BaseCommand, error)) {
	go func() {
		for _, a := range c.answers {
			callback(a, nil)
		}
	}()
}

func producerSuccess(ready bool) *pb.BaseCommand {
	return &pb.BaseCommand{
		Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
		ProducerSuccess: &pb.CommandProducerSuccess{
			RequestId:     proto.Uint64(1),
			ProducerName:  proto.String("p"),
			ProducerReady: proto.Bool(ready),
		},
	}
}

// TestRequestProducerOnCnxReportsNotReady covers a PRODUCER request that the broker first answers
// with a ProducerSuccess that is not ready, as for a WaitForExclusive producer that waits for
// exclusive access: RequestProducerOnCnx reports each such answer, and returns the ready one, as
// RequestOnCnx does without reporting anything.
func TestRequestProducerOnCnxReportsNotReady(t *testing.T) {
	c := &rpcClient{
		requestTimeout: time.Minute,
		metrics:        NewMetricsProvider(4, nil, prometheus.NewRegistry()),
	}
	cnx := &answeringConnection{answers: []*pb.BaseCommand{producerSuccess(false), producerSuccess(true)}}

	notReady := 0
	res, err := c.RequestProducerOnCnx(cnx, 1, &pb.CommandProducer{}, func() { notReady++ })
	require.NoError(t, err)
	assert.True(t, res.Response.ProducerSuccess.GetProducerReady(), "the ready answer is returned")
	assert.Equal(t, 1, notReady, "the answer that is not ready is reported")

	res, err = c.RequestProducerOnCnx(cnx, 2, &pb.CommandProducer{}, nil)
	require.NoError(t, err)
	assert.True(t, res.Response.ProducerSuccess.GetProducerReady(), "without onNotReady too")

	res, err = c.RequestOnCnx(cnx, 3, pb.BaseCommand_PRODUCER, &pb.CommandProducer{})
	require.NoError(t, err)
	assert.True(t, res.Response.ProducerSuccess.GetProducerReady(), "RequestOnCnx is unchanged")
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
