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
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestRPCClientStartupCancelsPendingRequest(t *testing.T) {
	for _, phase := range []string{"subscribe", "lookup", "redirect"} {
		t.Run(phase, func(t *testing.T) {
			cnx := &startupTestConnection{cancelled: make(chan uint64, 1)}
			var requests atomic.Int32
			cnx.send = func(id uint64, _ *pb.BaseCommand, callback func(*pb.BaseCommand, error)) {
				if requests.Add(1) == 1 && phase == "redirect" {
					callback(&pb.BaseCommand{
						Type: pb.BaseCommand_LOOKUP_RESPONSE.Enum(),
						LookupTopicResponse: &pb.CommandLookupTopicResponse{
							Response:         pb.CommandLookupTopicResponse_Redirect.Enum(),
							BrokerServiceUrl: proto.String("pulsar://redirected:6650"),
						},
					}, nil)
					return
				}
				cnx.mu.Lock()
				cnx.pendingID, cnx.pending = id, callback
				cnx.mu.Unlock()
			}
			metrics := NewMetricsProvider(1, nil, prometheus.NewRegistry())
			rpc, err := NewRPCClient("pulsar://localhost:6650", &startupTestPool{cnx: cnx},
				time.Hour, log.DefaultNopLogger(), metrics, "", nil, auth.NewAuthDisabled(), nil)
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			bounded := RPCClientWithContext(ctx, rpc)
			if phase == "subscribe" {
				_, err = bounded.RequestOnCnx(cnx, rpc.NewRequestID(), pb.BaseCommand_SUBSCRIBE, &pb.CommandSubscribe{})
			} else {
				var lookup LookupService
				lookup, err = bounded.LookupService("")
				require.NoError(t, err)
				_, err = lookup.Lookup("persistent://public/default/test")
			}
			require.ErrorIs(t, err, context.DeadlineExceeded)
			select {
			case <-cnx.cancelled:
			case <-time.After(time.Second):
				t.Fatal("startup did not cancel the pending RPC")
			}
			wantRequests := int32(1)
			if phase == "redirect" {
				wantRequests = 2
			}
			require.Equal(t, wantRequests, requests.Load())
			require.Equal(t, time.Hour, rpc.(*rpcClient).requestTimeout)
		})
	}
}

func TestRPCClientStartupCancelsHTTPLookup(t *testing.T) {
	for _, tt := range []struct {
		name             string
		operationTimeout time.Duration
		requestTimeout   time.Duration
	}{
		{"operation deadline", 100 * time.Millisecond, time.Hour},
		{"shorter request deadline", time.Second, 100 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cancelled := make(chan struct{})
			release := make(chan struct{})
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				select {
				case <-r.Context().Done():
					close(cancelled)
				case <-release:
				}
			}))
			defer server.Close()
			defer close(release)
			metrics := NewMetricsProvider(1, nil, prometheus.NewRegistry())
			rpc, err := NewRPCClient(server.URL, nil, tt.requestTimeout, log.DefaultNopLogger(),
				metrics, "", nil, auth.NewAuthDisabled(), nil)
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), tt.operationTimeout)
			defer cancel()
			lookup, err := RPCClientWithContext(ctx, rpc).LookupService("")
			require.NoError(t, err)
			started := time.Now()
			_, err = lookup.Lookup("persistent://public/default/test")
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Less(t, time.Since(started), 500*time.Millisecond)
			select {
			case <-cancelled:
			case <-time.After(time.Second):
				t.Fatal("HTTP lookup did not cancel its request")
			}
			require.EqualValues(t, 1, requests.Load())
		})
	}
}

type startupTestPool struct {
	ConnectionPool
	cnx Connection
}

func (p *startupTestPool) GetConnection(_, _ *url.URL, _ int32) (Connection, error) {
	return p.cnx, nil
}
func (p *startupTestPool) GenerateRoundRobinIndex() int32 { return 0 }

type startupTestConnection struct {
	Connection
	mu        sync.Mutex
	pendingID uint64
	pending   func(*pb.BaseCommand, error)
	cancelled chan uint64
	send      func(uint64, *pb.BaseCommand, func(*pb.BaseCommand, error))
}

func (c *startupTestConnection) SendRequest(id uint64, command *pb.BaseCommand, callback func(*pb.BaseCommand, error)) {
	c.send(id, command, callback)
}

func (c *startupTestConnection) CloseRequest(id uint64, err error) {
	c.mu.Lock()
	callback := c.pending
	if c.pendingID == id {
		c.pending = nil
	}
	c.mu.Unlock()
	if callback != nil {
		callback(nil, err)
	}
	c.cancelled <- id
}
