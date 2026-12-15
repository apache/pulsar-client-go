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

package pulsar

import (
	"context"
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/backoff"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type migrationMockLookup struct {
	internal.LookupService
	clusterURI string
	proxyURL   *url.URL
	lookupAddr *url.URL
}

func (m *migrationMockLookup) Lookup(_ string) (*internal.LookupResult, error) {
	return &internal.LookupResult{
		LogicalAddr:  m.lookupAddr,
		PhysicalAddr: m.proxyURL,
	}, nil
}

func (m *migrationMockLookup) GetBrokerAddress(
	brokerServiceURL string, proxyThroughServiceURL bool,
) (*internal.LookupResult, error) {
	logicalAddr, err := url.ParseRequestURI(brokerServiceURL)
	if err != nil {
		return nil, err
	}
	physicalAddr := logicalAddr
	if proxyThroughServiceURL {
		physicalAddr = m.proxyURL
	}
	return &internal.LookupResult{
		LogicalAddr:  logicalAddr,
		PhysicalAddr: physicalAddr,
	}, nil
}

type migrationMockConn struct {
	dummyConnection
	proxied        bool
	id             string
	mu             sync.Mutex
	listener       internal.ConnectionListener
	consumer       internal.ConsumerHandler
	closedRequests []uint64
}

func newMigrationMockConn(id string) *migrationMockConn {
	return &migrationMockConn{
		id:      id,
		proxied: true,
	}
}

func (c *migrationMockConn) ID() string      { return c.id }
func (c *migrationMockConn) IsProxied() bool { return c.proxied }

func (c *migrationMockConn) CloseRequest(requestID uint64, _ error) {
	c.mu.Lock()
	c.closedRequests = append(c.closedRequests, requestID)
	c.mu.Unlock()
}

func (c *migrationMockConn) getClosedRequests() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]uint64, len(c.closedRequests))
	copy(out, c.closedRequests)
	return out
}

func (c *migrationMockConn) RegisterListener(_ uint64, l internal.ConnectionListener) error {
	c.mu.Lock()
	c.listener = l
	c.mu.Unlock()
	return nil
}

func (c *migrationMockConn) UnregisterListener(_ uint64) {
	c.mu.Lock()
	c.listener = nil
	c.mu.Unlock()
}

func (c *migrationMockConn) AddConsumeHandler(_ uint64, h internal.ConsumerHandler) error {
	c.mu.Lock()
	c.consumer = h
	c.mu.Unlock()
	return nil
}

func (c *migrationMockConn) DeleteConsumeHandler(_ uint64) {
	c.mu.Lock()
	c.consumer = nil
	c.mu.Unlock()
}

type migrationMockPool struct {
	internal.ConnectionPool
	byPhysicalHost map[string]internal.Connection
}

func (p *migrationMockPool) GetConnection(_ *url.URL, physicalAddr *url.URL, _ int32) (internal.Connection, error) {
	if cnx, ok := p.byPhysicalHost[physicalAddr.Host]; ok {
		return cnx, nil
	}
	return nil, errors.New("unexpected physical host: " + physicalAddr.Host)
}

type migrationRequestFunc func(
	ctx context.Context, cnx internal.Connection, reqID uint64, cmdType pb.BaseCommand_Type, msg proto.Message,
) (*internal.RPCResult, error)

type migrationMockRPCClient struct {
	internal.RPCClient
	reqID       atomic.Uint64
	lookups     map[string]internal.LookupService
	onRequest   migrationRequestFunc
	lookupCalls []string
	mu          sync.Mutex
}

func (r *migrationMockRPCClient) NewRequestID() uint64 {
	return r.reqID.Add(1)
}

func (r *migrationMockRPCClient) LookupService(clusterURI string) (internal.LookupService, error) {
	r.mu.Lock()
	r.lookupCalls = append(r.lookupCalls, clusterURI)
	r.mu.Unlock()
	ls, ok := r.lookups[clusterURI]
	if !ok {
		return nil, errors.New("unexpected lookup service URI: " + clusterURI)
	}
	return ls, nil
}

func (r *migrationMockRPCClient) RequestOnCnx(ctx context.Context, cnx internal.Connection,
	reqID uint64, cmdType pb.BaseCommand_Type, msg proto.Message) (*internal.RPCResult, error) {
	return r.onRequest(ctx, cnx, reqID, cmdType, msg)
}

func (r *migrationMockRPCClient) RequestOnCnxNoWait(
	_ context.Context, _ internal.Connection, _ pb.BaseCommand_Type, _ proto.Message,
) error {
	return nil
}

type fixedBackoffPolicy struct {
	delay time.Duration
	calls atomic.Int32
}

func (f *fixedBackoffPolicy) Next() time.Duration {
	f.calls.Add(1)
	return f.delay
}

func (f *fixedBackoffPolicy) IsMaxBackoffReached() bool { return false }
func (f *fixedBackoffPolicy) Reset()                    {}

func TestConsumerLookupTopicUsesRedirectedClusterURIForAssignedBroker(t *testing.T) {
	blueProxyURL, err := url.Parse("pulsar://proxy:6650")
	require.NoError(t, err)
	greenProxyURL, err := url.Parse("pulsar://green-proxy:6650")
	require.NoError(t, err)

	blueLookup := &migrationMockLookup{clusterURI: "", proxyURL: blueProxyURL}
	greenLookup := &migrationMockLookup{clusterURI: "pulsar://green-proxy:6650", proxyURL: greenProxyURL}

	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"":                          blueLookup,
			"pulsar://green-proxy:6650": greenLookup,
		},
	}

	pc := &partitionConsumer{
		client: &client{
			lookupService: blueLookup,
			rpcClient:     rpc,
			log:           log.DefaultNopLogger(),
		},
		topic: "persistent://public/default/migrated-topic",
		log:   log.DefaultNopLogger(),
	}
	pc._setConn(newMigrationMockConn("green-cnx"))
	pc.SetRedirectedClusterURI("pulsar://green-proxy:6650")

	lr, err := pc.lookupTopic(assignedBrokerTarget{url: "pulsar://green-broker-2:6650"})
	require.NoError(t, err)
	assert.Equal(t, "green-broker-2:6650", lr.LogicalAddr.Host)
	assert.Equal(t, "green-proxy:6650", lr.PhysicalAddr.Host,
		"consumer must resolve proxied assigned broker via redirected green cluster URI, not blue lookupService")
}

func TestProducerReconnectCancelsInFlightConnectOnMigrationClose(t *testing.T) {
	blueProxyURL, _ := url.Parse("pulsar://proxy:6650")
	blueBrokerURL, _ := url.Parse("pulsar://broker-1:6650")
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerURL, _ := url.Parse("pulsar://green-broker-1:6650")

	blueCnx := newMigrationMockConn("blue-cnx")
	greenCnx := newMigrationMockConn("green-cnx")

	var blueCalls, greenCalls atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"": &migrationMockLookup{
				proxyURL:   blueProxyURL,
				lookupAddr: blueBrokerURL,
			},
			"pulsar://green-proxy:6650": &migrationMockLookup{
				proxyURL:   greenProxyURL,
				lookupAddr: greenBrokerURL,
			},
		},
	}
	rpc.onRequest = func(
		ctx context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
	) (*internal.RPCResult, error) {
		require.Equal(t, pb.BaseCommand_PRODUCER, cmdType)
		mc := cnx.(*migrationMockConn)
		if mc == blueCnx {
			blueCalls.Add(1)
			// Simulate broker ServerCnx.redirectOrFailMigratedProducer:
			// no CommandProducer response is sent; instead broker sends
			// CommandTopicMigrated followed by CommandCloseProducer.
			go func() {
				mc.mu.Lock()
				l := mc.listener
				mc.mu.Unlock()
				l.SetRedirectedClusterURI("pulsar://green-proxy:6650")
				l.ConnectionClosed(mc, &pb.CommandCloseProducer{ProducerId: proto.Uint64(1)})
			}()
			select {
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			case <-time.After(5 * time.Second):
				return nil, internal.ErrRequestTimeOut
			}
		}
		greenCalls.Add(1)
		return &internal.RPCResult{
			Cnx: greenCnx,
			Response: &pb.BaseCommand{
				Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
				ProducerSuccess: &pb.CommandProducerSuccess{
					ProducerName: proto.String("migrated-producer"),
				},
			},
		}, nil
	}

	bo := &fixedBackoffPolicy{delay: 50 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := &partitionProducer{
		client: &client{
			cnxPool: &migrationMockPool{
				byPhysicalHost: map[string]internal.Connection{
					"proxy:6650":       blueCnx,
					"green-proxy:6650": greenCnx,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:           "persistent://public/default/migrated-topic",
		producerID:      1,
		options:         &ProducerOptions{DisableBatching: true},
		log:             log.DefaultNopLogger(),
		connectClosedCh: make(chan *connectionClosed, 1),
		pendingQueue:    internal.NewBlockingQueue(10),
		schemaCache:     newSchemaCache(),
		metrics:         newTestMetrics(),
		ctx:             ctx,
		cancelFunc:      cancel,
		backOffPolicyFunc: func() backoff.Policy {
			return bo
		},
	}
	p.setProducerState(producerReady)
	p._setConn(blueCnx)

	start := time.Now()
	p.reconnectToBroker(&connectionClosed{})
	elapsed := time.Since(start)

	// Should wait initial backoff (~50ms), fail fast on migration close, and
	// immediately connect to green cluster without a 30s timeout or extra close event.
	assert.GreaterOrEqual(t, elapsed, 45*time.Millisecond,
		"first reconnect without assignedBrokerURL should wait initial backoff")
	assert.Less(t, elapsed, 2*time.Second,
		"in-flight PRODUCER RPC must be cancelled immediately on migration close instead of timing out")
	assert.Equal(t, int32(1), blueCalls.Load())
	assert.Equal(t, int32(1), greenCalls.Load())
	assert.Equal(t, greenCnx, p._getConn())
	assert.Equal(t, 0, len(p.connectClosedCh),
		"cancelling the in-flight connect must not enqueue a redundant reconnect event")
}

func TestProducerReconnectWithAssignedBrokerSkipsInitialBackoff(t *testing.T) {
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenCnx := newMigrationMockConn("green-cnx")

	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"": &migrationMockLookup{
				proxyURL: greenProxyURL,
			},
		},
		onRequest: func(
			_ context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			return &internal.RPCResult{
				Cnx: cnx,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
					ProducerSuccess: &pb.CommandProducerSuccess{
						ProducerName: proto.String("assigned-producer"),
					},
				},
			}, nil
		},
	}

	bo := &fixedBackoffPolicy{delay: 500 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := &partitionProducer{
		client: &client{
			cnxPool: &migrationMockPool{
				byPhysicalHost: map[string]internal.Connection{
					"green-proxy:6650": greenCnx,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:           "persistent://public/default/assigned-topic",
		producerID:      1,
		options:         &ProducerOptions{DisableBatching: true},
		log:             log.DefaultNopLogger(),
		connectClosedCh: make(chan *connectionClosed, 1),
		pendingQueue:    internal.NewBlockingQueue(10),
		schemaCache:     newSchemaCache(),
		metrics:         newTestMetrics(),
		ctx:             ctx,
		cancelFunc:      cancel,
		backOffPolicyFunc: func() backoff.Policy {
			return bo
		},
	}
	p.setProducerState(producerReady)
	p._setConn(greenCnx)

	start := time.Now()
	p.reconnectToBroker(&connectionClosed{assignedBrokerURL: "pulsar://green-broker-2:6650"})
	elapsed := time.Since(start)

	assert.Less(t, elapsed, 250*time.Millisecond,
		"reconnect with assignedBrokerURL should connect immediately without initial backoff")
	assert.Equal(t, int32(0), bo.calls.Load())
}

func TestConsumerReconnectCancelsInFlightConnectOnMigrationClose(t *testing.T) {
	blueProxyURL, _ := url.Parse("pulsar://proxy:6650")
	blueBrokerURL, _ := url.Parse("pulsar://broker-1:6650")
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerURL, _ := url.Parse("pulsar://green-broker-1:6650")

	blueCnx := newMigrationMockConn("blue-cnx")
	greenCnx := newMigrationMockConn("green-cnx")

	var blueCalls, greenCalls atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"": &migrationMockLookup{
				proxyURL:   blueProxyURL,
				lookupAddr: blueBrokerURL,
			},
			"pulsar://green-proxy:6650": &migrationMockLookup{
				proxyURL:   greenProxyURL,
				lookupAddr: greenBrokerURL,
			},
		},
	}
	rpc.onRequest = func(
		ctx context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
	) (*internal.RPCResult, error) {
		require.Equal(t, pb.BaseCommand_SUBSCRIBE, cmdType)
		mc := cnx.(*migrationMockConn)
		if mc == blueCnx {
			blueCalls.Add(1)
			go func() {
				mc.mu.Lock()
				h := mc.consumer
				mc.mu.Unlock()
				h.SetRedirectedClusterURI("pulsar://green-proxy:6650")
				h.ConnectionClosed(mc, &pb.CommandCloseConsumer{ConsumerId: proto.Uint64(1)})
			}()
			select {
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			case <-time.After(5 * time.Second):
				return nil, internal.ErrRequestTimeOut
			}
		}
		greenCalls.Add(1)
		return &internal.RPCResult{
			Cnx: greenCnx,
			Response: &pb.BaseCommand{
				Type: pb.BaseCommand_SUCCESS.Enum(),
			},
		}, nil
	}

	bo := &fixedBackoffPolicy{delay: 50 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pc := &partitionConsumer{
		client: &client{
			cnxPool: &migrationMockPool{
				byPhysicalHost: map[string]internal.Connection{
					"proxy:6650":       blueCnx,
					"green-proxy:6650": greenCnx,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
		},
		topic:                "persistent://public/default/migrated-topic",
		consumerID:           1,
		options:              &partitionConsumerOpts{subscription: "sub", subscriptionMode: Durable},
		log:                  log.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		connectedCh:          make(chan uint64, 1),
		connectClosedCh:      make(chan *connectionClosed, 1),
		queueCh:              make(chan []*message, 1),
		clearQueueCh:         make(chan func(id *trackingMessageID)),
		metrics:              newTestMetrics(),
		ctx:                  ctx,
		cancelFunc:           cancel,
		backoffPolicyFunc: func() backoff.Policy {
			return bo
		},
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case cb := <-pc.clearQueueCh:
				cb(nil)
			}
		}
	}()
	pc.setConsumerState(consumerReady)
	pc._setConn(blueCnx)

	start := time.Now()
	pc.reconnectToBroker(&connectionClosed{})
	elapsed := time.Since(start)

	assert.GreaterOrEqual(t, elapsed, 45*time.Millisecond)
	assert.Less(t, elapsed, 2*time.Second)
	assert.Equal(t, int32(1), blueCalls.Load())
	assert.Equal(t, int32(1), greenCalls.Load())
	assert.Equal(t, greenCnx, pc._getConn())
	assert.Equal(t, 0, len(pc.connectClosedCh))
}

func TestRedirectedClusterURIConcurrentAccess(t *testing.T) {
	p := &partitionProducer{}
	pc := &partitionConsumer{}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				p.SetRedirectedClusterURI("pulsar://green-proxy:6650")
				_ = p.getRedirectedClusterURI()
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				pc.SetRedirectedClusterURI("pulsar://green-proxy:6650")
				_ = pc.getRedirectedClusterURI()
			}
		}()
	}
	wg.Wait()

	assert.Equal(t, "pulsar://green-proxy:6650", p.getRedirectedClusterURI())
	assert.Equal(t, "pulsar://green-proxy:6650", pc.getRedirectedClusterURI())
}

func TestProducerReconnectRetriesTopicTerminatedAfterRedirectReceived(t *testing.T) {
	blueProxyURL, _ := url.Parse("pulsar://proxy:6650")
	blueBrokerURL, _ := url.Parse("pulsar://broker-1:6650")
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerURL, _ := url.Parse("pulsar://green-broker-1:6650")

	blueCnx := newMigrationMockConn("blue-cnx")
	greenCnx := newMigrationMockConn("green-cnx")

	var p *partitionProducer
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"": &migrationMockLookup{
				proxyURL:   blueProxyURL,
				lookupAddr: blueBrokerURL,
			},
			"pulsar://green-proxy:6650": &migrationMockLookup{
				proxyURL:   greenProxyURL,
				lookupAddr: greenBrokerURL,
			},
		},
		onRequest: func(
			_ context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			if cnx == blueCnx {
				// Simulate receiving CommandTopicMigrated while a stale request to blue
				// fails with TopicTerminatedError.
				p.SetRedirectedClusterURI("pulsar://green-proxy:6650")
				return nil, errors.New("server error: TopicTerminatedError: Topic was already terminated")
			}
			return &internal.RPCResult{
				Cnx: greenCnx,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
					ProducerSuccess: &pb.CommandProducerSuccess{
						ProducerName: proto.String("migrated-producer"),
					},
				},
			}, nil
		},
	}

	bo := &fixedBackoffPolicy{delay: 10 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p = &partitionProducer{
		client: &client{
			cnxPool: &migrationMockPool{
				byPhysicalHost: map[string]internal.Connection{
					"proxy:6650":       blueCnx,
					"green-proxy:6650": greenCnx,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:           "persistent://public/default/migrated-topic",
		producerID:      1,
		options:         &ProducerOptions{DisableBatching: true},
		log:             log.DefaultNopLogger(),
		connectClosedCh: make(chan *connectionClosed, 1),
		pendingQueue:    internal.NewBlockingQueue(10),
		schemaCache:     newSchemaCache(),
		metrics:         newTestMetrics(),
		ctx:             ctx,
		cancelFunc:      cancel,
		backOffPolicyFunc: func() backoff.Policy {
			return bo
		},
	}
	p.setProducerState(producerReady)
	p._setConn(blueCnx)

	p.reconnectToBroker(&connectionClosed{})

	assert.False(t, p.isClosingOrClosed(), "producer must not close when redirected during TopicTerminatedError")
	assert.Equal(t, greenCnx, p._getConn())
}

func TestProducerReconnectRespectsMaxRetryAndBackoffAfterMigration(t *testing.T) {
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerURL, _ := url.Parse("pulsar://green-broker-1:6650")
	greenCnx := newMigrationMockConn("green-cnx")

	var attempts atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"pulsar://green-proxy:6650": &migrationMockLookup{
				proxyURL:   greenProxyURL,
				lookupAddr: greenBrokerURL,
			},
		},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			attempts.Add(1)
			mc := cnx.(*migrationMockConn)
			go func() {
				mc.mu.Lock()
				l := mc.listener
				mc.mu.Unlock()
				// Broker closes producer without changing redirectedClusterURI.
				l.ConnectionClosed(mc, &pb.CommandCloseProducer{ProducerId: proto.Uint64(1)})
			}()
			<-ctx.Done()
			return nil, context.Cause(ctx)
		},
	}

	maxRetry := uint(2)
	bo := &fixedBackoffPolicy{delay: 20 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := &partitionProducer{
		client: &client{
			cnxPool: &migrationMockPool{
				byPhysicalHost: map[string]internal.Connection{
					"green-proxy:6650": greenCnx,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:      "persistent://public/default/migrated-topic",
		producerID: 1,
		options: &ProducerOptions{
			DisableBatching:      true,
			MaxReconnectToBroker: &maxRetry,
		},
		log:             log.DefaultNopLogger(),
		connectClosedCh: make(chan *connectionClosed, 1),
		pendingQueue:    internal.NewBlockingQueue(10),
		schemaCache:     newSchemaCache(),
		metrics:         newTestMetrics(),
		ctx:             ctx,
		cancelFunc:      cancel,
		backOffPolicyFunc: func() backoff.Policy {
			return bo
		},
	}
	p.setProducerState(producerReady)
	p._setConn(greenCnx)
	p.SetRedirectedClusterURI("pulsar://green-proxy:6650")

	start := time.Now()
	p.reconnectToBroker(&connectionClosed{})
	elapsed := time.Since(start)

	assert.Equal(t, int32(2), attempts.Load(),
		"post-migration broker close without a new redirect must consume MaxReconnectToBroker")
	assert.GreaterOrEqual(t, bo.calls.Load(), int32(2),
		"post-migration broker close without a new redirect must apply backoff")
	assert.GreaterOrEqual(t, elapsed, 35*time.Millisecond)
}

func TestConsumerReconnectRespectsMaxRetryAndBackoffAfterMigration(t *testing.T) {
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerURL, _ := url.Parse("pulsar://green-broker-1:6650")
	greenCnx := newMigrationMockConn("green-cnx")

	var attempts atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"pulsar://green-proxy:6650": &migrationMockLookup{
				proxyURL:   greenProxyURL,
				lookupAddr: greenBrokerURL,
			},
		},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			attempts.Add(1)
			mc := cnx.(*migrationMockConn)
			go func() {
				mc.mu.Lock()
				h := mc.consumer
				mc.mu.Unlock()
				// Broker closes consumer without changing redirectedClusterURI.
				h.ConnectionClosed(mc, &pb.CommandCloseConsumer{ConsumerId: proto.Uint64(1)})
			}()
			<-ctx.Done()
			return nil, context.Cause(ctx)
		},
	}

	maxRetry := uint(2)
	bo := &fixedBackoffPolicy{delay: 20 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var parentClosed atomic.Bool
	pc := &partitionConsumer{
		parentConsumer: &reconnectGiveUpStubConsumer{onClose: func() { parentClosed.Store(true) }},
		client: &client{
			cnxPool: &migrationMockPool{
				byPhysicalHost: map[string]internal.Connection{
					"green-proxy:6650": greenCnx,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
		},
		topic:      "persistent://public/default/migrated-topic",
		consumerID: 1,
		options: &partitionConsumerOpts{
			subscription:         "sub",
			subscriptionMode:     Durable,
			maxReconnectToBroker: &maxRetry,
		},
		log:                  log.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		connectedCh:          make(chan uint64, 1),
		connectClosedCh:      make(chan *connectionClosed, 1),
		queueCh:              make(chan []*message, 1),
		clearQueueCh:         make(chan func(id *trackingMessageID)),
		metrics:              newTestMetrics(),
		ctx:                  ctx,
		cancelFunc:           cancel,
		backoffPolicyFunc: func() backoff.Policy {
			return bo
		},
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case cb := <-pc.clearQueueCh:
				cb(nil)
			}
		}
	}()
	pc.setConsumerState(consumerReady)
	pc._setConn(greenCnx)
	pc.SetRedirectedClusterURI("pulsar://green-proxy:6650")

	start := time.Now()
	pc.reconnectToBroker(&connectionClosed{})
	elapsed := time.Since(start)

	assert.Equal(t, int32(2), attempts.Load(),
		"post-migration broker close without a new redirect must consume maxReconnectToBroker")
	assert.GreaterOrEqual(t, bo.calls.Load(), int32(2),
		"post-migration broker close without a new redirect must apply backoff")
	assert.GreaterOrEqual(t, elapsed, 35*time.Millisecond)
	assert.Eventually(t, parentClosed.Load, time.Second, 10*time.Millisecond)
}

type reconnectGiveUpStubConsumer struct {
	Consumer
	onClose func()
}

func (c *reconnectGiveUpStubConsumer) Close() {
	if c.onClose != nil {
		c.onClose()
	}
}

func TestConsumerOldConnCloseDoesNotCancelNewSubscribeOrTriggerRedundantReconnect(t *testing.T) {
	proxyURL, _ := url.Parse("pulsar://proxy:6650")
	brokerURL, _ := url.Parse("pulsar://broker-2:6650")

	oldCnx := newMigrationMockConn("old-cnx")
	newCnx := newMigrationMockConn("new-cnx")

	var subscribeCalls atomic.Int32
	subscribeStarted := make(chan struct{})
	allowSubscribe := make(chan struct{})

	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"": &migrationMockLookup{
				proxyURL:   proxyURL,
				lookupAddr: brokerURL,
			},
		},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			require.Equal(t, pb.BaseCommand_SUBSCRIBE, cmdType)
			if subscribeCalls.Add(1) == 1 {
				close(subscribeStarted)
				select {
				case <-ctx.Done():
					return nil, context.Cause(ctx)
				case <-allowSubscribe:
				}
			}
			return &internal.RPCResult{
				Cnx: cnx,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_SUCCESS.Enum(),
				},
			}, nil
		},
	}

	bo := &fixedBackoffPolicy{delay: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pc := &partitionConsumer{
		client: &client{
			cnxPool: &migrationMockPool{
				byPhysicalHost: map[string]internal.Connection{
					"proxy:6650": newCnx,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
		},
		topic:                "persistent://public/default/test-old-conn",
		consumerID:           1,
		options:              &partitionConsumerOpts{subscription: "sub", subscriptionMode: Durable},
		log:                  log.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		eventsCh:             make(chan interface{}, 4),
		connectedCh:          make(chan uint64, 2),
		connectClosedCh:      make(chan *connectionClosed, 1),
		closeCh:              make(chan struct{}),
		eventsLoopDone:       make(chan struct{}),
		queueCh:              make(chan []*message, 1),
		clearQueueCh:         make(chan func(id *trackingMessageID)),
		metrics:              newTestMetrics(),
		ctx:                  ctx,
		cancelFunc:           cancel,
		backoffPolicyFunc:    func() backoff.Policy { return bo },
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case cb := <-pc.clearQueueCh:
				cb(nil)
			}
		}
	}()
	pc.setConsumerState(consumerReady)
	pc._setConn(oldCnx)
	pc.inflightAck.Store(&inflightAckRequest{requestID: 99, cnx: oldCnx})

	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		pc.runEventsLoop()
	}()
	defer func() {
		close(pc.closeCh)
		<-loopDone
	}()

	// Trigger reconnect from oldCnx; once newCnx subscribe is in flight, deliver a
	// stale CommandCloseConsumer from oldCnx.
	pc.connectClosedCh <- &connectionClosed{cnx: oldCnx}
	<-subscribeStarted

	pc.ConnectionClosed(oldCnx, &pb.CommandCloseConsumer{
		ConsumerId:               proto.Uint64(1),
		AssignedBrokerServiceUrl: proto.String("pulsar://stale-broker:6650"),
	})

	// Old ack must still be cancelled and oldCnx marked closed for acks.
	assert.Equal(t, []uint64{99}, oldCnx.getClosedRequests())
	assert.True(t, pc.connClosedForAck(oldCnx))

	// Release newCnx subscribe and verify it finishes cleanly with no redundant reconnect.
	close(allowSubscribe)
	select {
	case <-pc.connectedCh:
	case <-time.After(time.Second):
		t.Fatal("new subscribe did not complete")
	}

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), subscribeCalls.Load(),
		"stale oldCnx close must not cancel newCnx subscribe or trigger redundant reconnect")
	assert.Equal(t, newCnx, pc._getConn())
}

func TestProducerOldConnCloseDoesNotCancelNewConnectOrTriggerRedundantReconnect(t *testing.T) {
	proxyURL, _ := url.Parse("pulsar://proxy:6650")
	brokerURL, _ := url.Parse("pulsar://broker-2:6650")

	oldCnx := newMigrationMockConn("old-cnx")
	newCnx := newMigrationMockConn("new-cnx")

	var producerCalls atomic.Int32
	connectStarted := make(chan struct{})
	allowConnect := make(chan struct{})
	reconnected := make(chan struct{})

	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"": &migrationMockLookup{
				proxyURL:   proxyURL,
				lookupAddr: brokerURL,
			},
		},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			require.Equal(t, pb.BaseCommand_PRODUCER, cmdType)
			if producerCalls.Add(1) == 1 {
				close(connectStarted)
				select {
				case <-ctx.Done():
					return nil, context.Cause(ctx)
				case <-allowConnect:
				}
				defer close(reconnected)
			}
			return &internal.RPCResult{
				Cnx: cnx,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
					ProducerSuccess: &pb.CommandProducerSuccess{
						ProducerName: proto.String("test-producer"),
					},
				},
			}, nil
		},
	}

	bo := &fixedBackoffPolicy{delay: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())

	p := &partitionProducer{
		client: &client{
			cnxPool: &migrationMockPool{
				byPhysicalHost: map[string]internal.Connection{
					"proxy:6650": newCnx,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:            "persistent://public/default/test-old-conn",
		producerID:       1,
		options:          &ProducerOptions{DisableBatching: true},
		log:              log.DefaultNopLogger(),
		dataChan:         make(chan *sendRequest, 1),
		cmdChan:          make(chan interface{}, 1),
		connectClosedCh:  make(chan *connectionClosed, 1),
		closedCh:         make(chan struct{}),
		closingCh:        make(chan struct{}),
		loopDone:         make(chan struct{}),
		batchFlushTicker: time.NewTicker(time.Hour),
		pendingQueue:     internal.NewBlockingQueue(10),
		schemaCache:      newSchemaCache(),
		metrics:          newTestMetrics(),
		ctx:              ctx,
		cancelFunc:       cancel,
		backOffPolicyFunc: func() backoff.Policy {
			return bo
		},
	}
	p.batchFlushTicker.Stop()
	p.setProducerState(producerReady)
	p._setConn(oldCnx)

	go p.runEventsLoop()
	defer func() {
		cancel()
		close(p.closingCh)
		<-p.loopDone
	}()

	p.connectClosedCh <- &connectionClosed{cnx: oldCnx}
	<-connectStarted

	// Stale close from oldCnx while newCnx PRODUCER RPC is in flight.
	p.ConnectionClosed(oldCnx, &pb.CommandCloseProducer{
		ProducerId:               proto.Uint64(1),
		AssignedBrokerServiceUrl: proto.String("pulsar://stale-broker:6650"),
	})

	close(allowConnect)
	select {
	case <-reconnected:
	case <-time.After(time.Second):
		t.Fatal("new producer connect did not complete")
	}

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), producerCalls.Load(),
		"stale oldCnx close must not cancel newCnx producer RPC or trigger redundant reconnect")
	assert.Equal(t, newCnx, p._getConn())
}

func TestReconnectIgnoresQueuedStaleConnectionClosedEvent(t *testing.T) {
	oldCnx := newMigrationMockConn("old-cnx")
	newCnx := newMigrationMockConn("new-cnx")

	var lookupCalls atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{},
		onRequest: func(
			_ context.Context, _ internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			lookupCalls.Add(1)
			return nil, errors.New("should not be called")
		},
	}

	bo := &fixedBackoffPolicy{delay: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := &partitionProducer{
		client:            &client{rpcClient: rpc, log: log.DefaultNopLogger()},
		log:               log.DefaultNopLogger(),
		options:           &ProducerOptions{},
		ctx:               ctx,
		cancelFunc:        cancel,
		backOffPolicyFunc: func() backoff.Policy { return bo },
	}
	p.setProducerState(producerReady)
	p._setConn(newCnx)
	p.reconnectToBroker(&connectionClosed{cnx: oldCnx})

	pc := &partitionConsumer{
		client:            &client{rpcClient: rpc, log: log.DefaultNopLogger()},
		log:               log.DefaultNopLogger(),
		options:           &partitionConsumerOpts{},
		ctx:               ctx,
		cancelFunc:        cancel,
		backoffPolicyFunc: func() backoff.Policy { return bo },
	}
	pc.setConsumerState(consumerReady)
	pc._setConn(newCnx)
	pc.reconnectToBroker(&connectionClosed{cnx: oldCnx})

	assert.Equal(t, int32(0), lookupCalls.Load())
	assert.Equal(t, int32(0), bo.calls.Load())
}

func TestNewConnCloseEvictsQueuedStaleEventAndReconnects(t *testing.T) {
	t.Run("producer", func(t *testing.T) {
		proxyURL, _ := url.Parse("pulsar://proxy:6650")
		brokerURL, _ := url.Parse("pulsar://broker-3:6650")

		oldCnx := newMigrationMockConn("old-cnx")
		newCnx := newMigrationMockConn("new-cnx")
		recoveredCnx := newMigrationMockConn("recovered-cnx")

		reconnected := make(chan struct{}, 1)
		rpc := &migrationMockRPCClient{
			lookups: map[string]internal.LookupService{
				"": &migrationMockLookup{proxyURL: proxyURL, lookupAddr: brokerURL},
			},
			onRequest: func(
				_ context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
			) (*internal.RPCResult, error) {
				reconnected <- struct{}{}
				return &internal.RPCResult{
					Cnx: cnx,
					Response: &pb.BaseCommand{
						Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
						ProducerSuccess: &pb.CommandProducerSuccess{
							ProducerName: proto.String("recovered-producer"),
						},
					},
				}, nil
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		p := &partitionProducer{
			client: &client{
				cnxPool:   &migrationMockPool{byPhysicalHost: map[string]internal.Connection{"proxy:6650": recoveredCnx}},
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
				metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
			},
			topic:             "persistent://public/default/evict-stale",
			producerID:        1,
			options:           &ProducerOptions{DisableBatching: true},
			log:               log.DefaultNopLogger(),
			dataChan:          make(chan *sendRequest, 1),
			cmdChan:           make(chan interface{}, 1),
			connectClosedCh:   make(chan *connectionClosed, 1),
			closedCh:          make(chan struct{}),
			closingCh:         make(chan struct{}),
			loopDone:          make(chan struct{}),
			batchFlushTicker:  time.NewTicker(time.Hour),
			pendingQueue:      internal.NewBlockingQueue(10),
			schemaCache:       newSchemaCache(),
			metrics:           newTestMetrics(),
			ctx:               ctx,
			cancelFunc:        cancel,
			backOffPolicyFunc: func() backoff.Policy { return &fixedBackoffPolicy{delay: 5 * time.Millisecond} },
		}
		p.batchFlushTicker.Stop()
		p.setProducerState(producerReady)
		// Stale event from oldCnx already occupies connectClosedCh while active conn moved to newCnx.
		p.connectClosedCh <- &connectionClosed{cnx: oldCnx}
		p._setConn(newCnx)

		// Now newCnx closes before the events loop has drained connectClosedCh.
		p.ConnectionClosed(newCnx, &pb.CommandCloseProducer{ProducerId: proto.Uint64(1)})

		go p.runEventsLoop()
		defer func() {
			cancel()
			close(p.closingCh)
			<-p.loopDone
		}()

		select {
		case <-reconnected:
		case <-time.After(time.Second):
			t.Fatal("newCnx close notification was dropped by stale oldCnx event")
		}
		assert.Eventually(t, func() bool {
			return p.loadConn() == recoveredCnx
		}, time.Second, 5*time.Millisecond)
	})

	t.Run("consumer", func(t *testing.T) {
		proxyURL, _ := url.Parse("pulsar://proxy:6650")
		brokerURL, _ := url.Parse("pulsar://broker-3:6650")

		oldCnx := newMigrationMockConn("old-cnx")
		newCnx := newMigrationMockConn("new-cnx")
		recoveredCnx := newMigrationMockConn("recovered-cnx")

		rpc := &migrationMockRPCClient{
			lookups: map[string]internal.LookupService{
				"": &migrationMockLookup{proxyURL: proxyURL, lookupAddr: brokerURL},
			},
			onRequest: func(
				_ context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
			) (*internal.RPCResult, error) {
				return &internal.RPCResult{
					Cnx: cnx,
					Response: &pb.BaseCommand{
						Type: pb.BaseCommand_SUCCESS.Enum(),
					},
				}, nil
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pc := &partitionConsumer{
			client: &client{
				cnxPool:   &migrationMockPool{byPhysicalHost: map[string]internal.Connection{"proxy:6650": recoveredCnx}},
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
			},
			topic:                "persistent://public/default/evict-stale",
			consumerID:           1,
			options:              &partitionConsumerOpts{subscription: "sub", subscriptionMode: Durable},
			log:                  log.DefaultNopLogger(),
			compressionProviders: sync.Map{},
			eventsCh:             make(chan interface{}, 1),
			connectedCh:          make(chan uint64, 2),
			connectClosedCh:      make(chan *connectionClosed, 1),
			closeCh:              make(chan struct{}),
			eventsLoopDone:       make(chan struct{}),
			queueCh:              make(chan []*message, 1),
			clearQueueCh:         make(chan func(id *trackingMessageID)),
			metrics:              newTestMetrics(),
			ctx:                  ctx,
			cancelFunc:           cancel,
			backoffPolicyFunc:    func() backoff.Policy { return &fixedBackoffPolicy{delay: 5 * time.Millisecond} },
		}
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case cb := <-pc.clearQueueCh:
					cb(nil)
				}
			}
		}()
		pc.setConsumerState(consumerReady)
		pc.connectClosedCh <- &connectionClosed{cnx: oldCnx}
		pc._setConn(newCnx)

		pc.ConnectionClosed(newCnx, &pb.CommandCloseConsumer{ConsumerId: proto.Uint64(1)})

		loopDone := make(chan struct{})
		go func() {
			defer close(loopDone)
			pc.runEventsLoop()
		}()
		defer func() {
			close(pc.closeCh)
			<-loopDone
		}()

		select {
		case <-pc.connectedCh:
		case <-time.After(time.Second):
			t.Fatal("newCnx close notification was dropped by stale oldCnx event")
		}
		assert.Eventually(t, func() bool {
			return pc.loadConn() == recoveredCnx
		}, time.Second, 5*time.Millisecond)
	})
}

func TestEnqueueConnectionClosedDoesNotLoseNewEventUnderInterleaving(t *testing.T) {
	oldCnx := newMigrationMockConn("old-cnx")
	newCnx := newMigrationMockConn("new-cnx")

	ch := make(chan *connectionClosed, 1)
	var cur atomic.Pointer[internal.Connection]
	var oldConn internal.Connection = oldCnx
	var newConn internal.Connection = newCnx
	cur.Store(&oldConn)

	oldChecked := make(chan struct{})
	allowOldContinue := make(chan struct{})
	var oldLoads atomic.Int32

	oldDone := make(chan struct{})
	go func() {
		defer close(oldDone)
		enqueueConnectionClosed(ch, &connectionClosed{cnx: oldCnx}, func() internal.Connection {
			if oldLoads.Add(1) == 1 {
				// First load sees oldCnx, then pause so newCnx becomes active and enqueues.
				c := *cur.Load()
				close(oldChecked)
				<-allowOldContinue
				return c
			}
			return *cur.Load()
		})
	}()

	<-oldChecked
	cur.Store(&newConn)
	enqueueConnectionClosed(ch, &connectionClosed{cnx: newCnx}, func() internal.Connection {
		return *cur.Load()
	})
	close(allowOldContinue)
	<-oldDone

	select {
	case got := <-ch:
		assert.Equal(t, newCnx, got.cnx,
			"interleaved stale callback must restore the active connection's close event")
	default:
		t.Fatal("active connection's close event was lost when stale callback interleaved")
	}
}

type trackingAssignedLookup struct {
	internal.LookupService
	proxyURL            *url.URL
	lookupAddr          *url.URL
	mu                  sync.Mutex
	assignedBrokerCalls []string
	lookupCalls         int
}

func (l *trackingAssignedLookup) Lookup(_ string) (*internal.LookupResult, error) {
	l.mu.Lock()
	l.lookupCalls++
	l.mu.Unlock()
	return &internal.LookupResult{
		LogicalAddr:  l.lookupAddr,
		PhysicalAddr: l.proxyURL,
	}, nil
}

func (l *trackingAssignedLookup) GetBrokerAddress(
	brokerServiceURL string, proxyThroughServiceURL bool,
) (*internal.LookupResult, error) {
	l.mu.Lock()
	l.assignedBrokerCalls = append(l.assignedBrokerCalls, brokerServiceURL)
	l.mu.Unlock()
	logicalAddr, err := url.ParseRequestURI(brokerServiceURL)
	if err != nil {
		return nil, err
	}
	physicalAddr := logicalAddr
	if proxyThroughServiceURL {
		physicalAddr = l.proxyURL
	}
	return &internal.LookupResult{
		LogicalAddr:  logicalAddr,
		PhysicalAddr: physicalAddr,
	}, nil
}

func (l *trackingAssignedLookup) getAssignedCalls() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.assignedBrokerCalls))
	copy(out, l.assignedBrokerCalls)
	return out
}

func TestProducerReconnectHandsOffAssignedBrokerOnInFlightClose(t *testing.T) {
	proxyURL, _ := url.Parse("pulsar://proxy:6650")
	broker1URL, _ := url.Parse("pulsar://broker-1:6650")
	cnx1 := newMigrationMockConn("cnx-1")
	cnx2 := newMigrationMockConn("cnx-2")

	lookup := &trackingAssignedLookup{proxyURL: proxyURL, lookupAddr: broker1URL}
	var calls atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{"": lookup},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			if calls.Add(1) == 1 {
				mc := cnx.(*migrationMockConn)
				go func() {
					mc.mu.Lock()
					l := mc.listener
					mc.mu.Unlock()
					l.ConnectionClosed(mc, &pb.CommandCloseProducer{
						ProducerId:               proto.Uint64(1),
						AssignedBrokerServiceUrl: proto.String("pulsar://broker-2:6650"),
					})
				}()
				<-ctx.Done()
				return nil, context.Cause(ctx)
			}
			return &internal.RPCResult{
				Cnx: cnx2,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
					ProducerSuccess: &pb.CommandProducerSuccess{
						ProducerName: proto.String("handed-off-producer"),
					},
				},
			}, nil
		},
	}

	pool := &logicalHostMockPool{
		byLogicalHost: map[string]internal.Connection{
			"broker-1:6650": cnx1,
			"broker-2:6650": cnx2,
		},
	}
	bo := &fixedBackoffPolicy{delay: 500 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := &partitionProducer{
		client: &client{
			cnxPool:   pool,
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:             "persistent://public/default/handoff",
		producerID:        1,
		options:           &ProducerOptions{DisableBatching: true},
		log:               log.DefaultNopLogger(),
		connectClosedCh:   make(chan *connectionClosed, 1),
		pendingQueue:      internal.NewBlockingQueue(10),
		schemaCache:       newSchemaCache(),
		metrics:           newTestMetrics(),
		ctx:               ctx,
		cancelFunc:        cancel,
		backOffPolicyFunc: func() backoff.Policy { return bo },
	}
	p.setProducerState(producerReady)
	p._setConn(cnx1)

	start := time.Now()
	p.reconnectToBroker(&connectionClosed{cnx: cnx1, assignedBrokerURL: "pulsar://broker-1:6650"})
	elapsed := time.Since(start)

	assert.Less(t, elapsed, 250*time.Millisecond,
		"handoff to a new assignedBrokerURL should retry immediately without waiting full backoff")
	assert.Equal(t, []string{"pulsar://broker-1:6650", "pulsar://broker-2:6650"}, lookup.getAssignedCalls())
	assert.Equal(t, cnx2, p._getConn())
	assert.Equal(t, int32(0), bo.calls.Load())
}

func TestConsumerReconnectHandsOffAssignedBrokerOnInFlightClose(t *testing.T) {
	proxyURL, _ := url.Parse("pulsar://proxy:6650")
	broker1URL, _ := url.Parse("pulsar://broker-1:6650")
	cnx1 := newMigrationMockConn("cnx-1")
	cnx2 := newMigrationMockConn("cnx-2")

	lookup := &trackingAssignedLookup{proxyURL: proxyURL, lookupAddr: broker1URL}
	var calls atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{"": lookup},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			if calls.Add(1) == 1 {
				mc := cnx.(*migrationMockConn)
				go func() {
					mc.mu.Lock()
					h := mc.consumer
					mc.mu.Unlock()
					h.ConnectionClosed(mc, &pb.CommandCloseConsumer{
						ConsumerId:               proto.Uint64(1),
						AssignedBrokerServiceUrl: proto.String("pulsar://broker-2:6650"),
					})
				}()
				<-ctx.Done()
				return nil, context.Cause(ctx)
			}
			return &internal.RPCResult{
				Cnx: cnx2,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_SUCCESS.Enum(),
				},
			}, nil
		},
	}

	pool := &logicalHostMockPool{
		byLogicalHost: map[string]internal.Connection{
			"broker-1:6650": cnx1,
			"broker-2:6650": cnx2,
		},
	}
	bo := &fixedBackoffPolicy{delay: 500 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pc := &partitionConsumer{
		client: &client{
			cnxPool:   pool,
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
		},
		topic:                "persistent://public/default/handoff",
		consumerID:           1,
		options:              &partitionConsumerOpts{subscription: "sub", subscriptionMode: Durable},
		log:                  log.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		connectedCh:          make(chan uint64, 2),
		connectClosedCh:      make(chan *connectionClosed, 1),
		queueCh:              make(chan []*message, 1),
		clearQueueCh:         make(chan func(id *trackingMessageID)),
		metrics:              newTestMetrics(),
		ctx:                  ctx,
		cancelFunc:           cancel,
		backoffPolicyFunc:    func() backoff.Policy { return bo },
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case cb := <-pc.clearQueueCh:
				cb(nil)
			}
		}
	}()
	pc.setConsumerState(consumerReady)
	pc._setConn(cnx1)

	start := time.Now()
	pc.reconnectToBroker(&connectionClosed{cnx: cnx1, assignedBrokerURL: "pulsar://broker-1:6650"})
	elapsed := time.Since(start)

	assert.Less(t, elapsed, 250*time.Millisecond)
	assert.Equal(t, []string{"pulsar://broker-1:6650", "pulsar://broker-2:6650"}, lookup.getAssignedCalls())
	assert.Equal(t, cnx2, pc._getConn())
	assert.Equal(t, int32(0), bo.calls.Load())
}

func TestProducerReconnectConcurrentCloseWithRPCError(t *testing.T) {
	t.Run("retryable error preserves assignedBrokerURL", func(t *testing.T) {
		proxyURL, _ := url.Parse("pulsar://proxy:6650")
		broker1URL, _ := url.Parse("pulsar://broker-1:6650")
		cnx1 := newMigrationMockConn("cnx-1")
		cnx2 := newMigrationMockConn("cnx-2")
		lookup := &trackingAssignedLookup{proxyURL: proxyURL, lookupAddr: broker1URL}

		var calls atomic.Int32
		rpc := &migrationMockRPCClient{
			lookups: map[string]internal.LookupService{"": lookup},
			onRequest: func(
				_ context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
			) (*internal.RPCResult, error) {
				if calls.Add(1) == 1 {
					// Simulate matching close arriving concurrently right before a retryable
					// RPC error is returned from RequestOnCnx.
					mc := cnx.(*migrationMockConn)
					mc.mu.Lock()
					l := mc.listener
					mc.mu.Unlock()
					l.ConnectionClosed(mc, &pb.CommandCloseProducer{
						ProducerId:               proto.Uint64(1),
						AssignedBrokerServiceUrl: proto.String("pulsar://broker-2:6650"),
					})
					return nil, errors.New("server error: ServiceNotReady: broker unloading")
				}
				return &internal.RPCResult{
					Cnx: cnx2,
					Response: &pb.BaseCommand{
						Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
						ProducerSuccess: &pb.CommandProducerSuccess{
							ProducerName: proto.String("recovered-producer"),
						},
					},
				}, nil
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		p := &partitionProducer{
			client: &client{
				cnxPool: &logicalHostMockPool{
					byLogicalHost: map[string]internal.Connection{
						"broker-1:6650": cnx1,
						"broker-2:6650": cnx2,
					},
				},
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
				metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
			},
			topic:             "persistent://public/default/concurrent-err",
			producerID:        1,
			options:           &ProducerOptions{DisableBatching: true},
			log:               log.DefaultNopLogger(),
			connectClosedCh:   make(chan *connectionClosed, 1),
			pendingQueue:      internal.NewBlockingQueue(10),
			schemaCache:       newSchemaCache(),
			metrics:           newTestMetrics(),
			ctx:               ctx,
			cancelFunc:        cancel,
			backOffPolicyFunc: func() backoff.Policy { return &fixedBackoffPolicy{delay: 200 * time.Millisecond} },
		}
		p.setProducerState(producerReady)
		p._setConn(cnx1)

		p.reconnectToBroker(&connectionClosed{cnx: cnx1, assignedBrokerURL: "pulsar://broker-1:6650"})

		assert.Equal(t, []string{"pulsar://broker-1:6650", "pulsar://broker-2:6650"}, lookup.getAssignedCalls())
		assert.Equal(t, cnx2, p._getConn())
	})

	t.Run("non-retriable TopicNotFound is not masked by concurrent close", func(t *testing.T) {
		proxyURL, _ := url.Parse("pulsar://proxy:6650")
		broker1URL, _ := url.Parse("pulsar://broker-1:6650")
		cnx1 := newMigrationMockConn("cnx-1")
		lookup := &trackingAssignedLookup{proxyURL: proxyURL, lookupAddr: broker1URL}

		var producerCalls atomic.Int32
		rpc := &migrationMockRPCClient{
			lookups: map[string]internal.LookupService{"": lookup},
			onRequest: func(
				_ context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
			) (*internal.RPCResult, error) {
				if cmdType == pb.BaseCommand_CLOSE_PRODUCER {
					return &internal.RPCResult{Cnx: cnx}, nil
				}
				producerCalls.Add(1)
				mc := cnx.(*migrationMockConn)
				mc.mu.Lock()
				l := mc.listener
				mc.mu.Unlock()
				l.ConnectionClosed(mc, &pb.CommandCloseProducer{
					ProducerId:               proto.Uint64(1),
					AssignedBrokerServiceUrl: proto.String("pulsar://broker-2:6650"),
				})
				return nil, errors.New("server error: TopicNotFound: topic deleted")
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		p := &partitionProducer{
			client: &client{
				cnxPool:   &logicalHostMockPool{byLogicalHost: map[string]internal.Connection{"broker-1:6650": cnx1}},
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
				metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
			},
			topic:             "persistent://public/default/deleted-topic",
			producerID:        1,
			options:           &ProducerOptions{DisableBatching: true},
			log:               log.DefaultNopLogger(),
			dataChan:          make(chan *sendRequest, 1),
			cmdChan:           make(chan interface{}, 1),
			connectClosedCh:   make(chan *connectionClosed, 1),
			closingCh:         make(chan struct{}),
			closedCh:          make(chan struct{}),
			loopDone:          make(chan struct{}),
			batchFlushTicker:  time.NewTicker(time.Hour),
			pendingQueue:      internal.NewBlockingQueue(10),
			schemaCache:       newSchemaCache(),
			metrics:           newTestMetrics(),
			ctx:               ctx,
			cancelFunc:        cancel,
			backOffPolicyFunc: func() backoff.Policy { return &fixedBackoffPolicy{delay: 10 * time.Millisecond} },
		}
		p.batchFlushTicker.Stop()
		p.setProducerState(producerReady)
		p._setConn(cnx1)
		// There is no events loop in this unit test, so mark it as already exited.
		close(p.loopDone)

		p.reconnectToBroker(&connectionClosed{cnx: cnx1, assignedBrokerURL: "pulsar://broker-1:6650"})

		assert.True(t, p.isClosingOrClosed(), "TopicNotFound must still close producer")
		assert.Equal(t, int32(1), producerCalls.Load())
	})
}

func TestProducerReconnectAlternatingAssignedBrokersAppliesBackoffAndRespectsMaxRetry(t *testing.T) {
	proxyURL, _ := url.Parse("pulsar://proxy:6650")
	brokerAURL, _ := url.Parse("pulsar://broker-a:6650")
	cnxA := newMigrationMockConn("cnx-a")
	cnxB := newMigrationMockConn("cnx-b")
	lookup := &trackingAssignedLookup{proxyURL: proxyURL, lookupAddr: brokerAURL}

	var attempts atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{"": lookup},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			n := attempts.Add(1)
			nextTarget := "pulsar://broker-b:6650"
			if n%2 == 0 {
				nextTarget = "pulsar://broker-a:6650"
			}
			mc := cnx.(*migrationMockConn)
			go func() {
				mc.mu.Lock()
				l := mc.listener
				mc.mu.Unlock()
				l.ConnectionClosed(mc, &pb.CommandCloseProducer{
					ProducerId:               proto.Uint64(1),
					AssignedBrokerServiceUrl: proto.String(nextTarget),
				})
			}()
			<-ctx.Done()
			return nil, context.Cause(ctx)
		},
	}

	// Attempt 1 (broker-a) -> hands off to unseen broker-b (0ms, maxRetry 4->3)
	// Attempt 2 (broker-b) -> hands off to already-seen broker-a (backoff, maxRetry 3->2)
	// Attempt 3 (broker-a) -> hands off to already-seen broker-b (backoff, maxRetry 2->1)
	// Attempt 4 (broker-b) -> exhausts budget (maxRetry 1->0, exits)
	maxRetry := uint(4)
	bo := &fixedBackoffPolicy{delay: 25 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := &partitionProducer{
		client: &client{
			cnxPool: &logicalHostMockPool{
				byLogicalHost: map[string]internal.Connection{
					"broker-a:6650": cnxA,
					"broker-b:6650": cnxB,
				},
			},
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:      "persistent://public/default/alternating-assigned",
		producerID: 1,
		options: &ProducerOptions{
			DisableBatching:      true,
			MaxReconnectToBroker: &maxRetry,
		},
		log:               log.DefaultNopLogger(),
		connectClosedCh:   make(chan *connectionClosed, 1),
		pendingQueue:      internal.NewBlockingQueue(10),
		schemaCache:       newSchemaCache(),
		metrics:           newTestMetrics(),
		ctx:               ctx,
		cancelFunc:        cancel,
		backOffPolicyFunc: func() backoff.Policy { return bo },
	}
	p.setProducerState(producerReady)
	p._setConn(cnxA)

	start := time.Now()
	p.reconnectToBroker(&connectionClosed{cnx: cnxA, assignedBrokerURL: "pulsar://broker-a:6650"})
	elapsed := time.Since(start)

	assert.Equal(t, int32(4), attempts.Load(), "must strictly respect MaxReconnectToBroker")
	assert.Equal(t, int32(2), bo.calls.Load(),
		"only the first unseen handoff should skip backoff; alternating back to seen brokers must back off")
	assert.GreaterOrEqual(t, elapsed, 45*time.Millisecond)
}

func TestConsumerReconnectTopicTerminatedRedirectAndNonMigrated(t *testing.T) {
	t.Run("retries on migrated cluster when redirected during TopicTerminatedError", func(t *testing.T) {
		blueProxyURL, _ := url.Parse("pulsar://proxy:6650")
		blueBrokerURL, _ := url.Parse("pulsar://broker-1:6650")
		greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
		greenBrokerURL, _ := url.Parse("pulsar://green-broker-1:6650")

		blueCnx := newMigrationMockConn("blue-cnx")
		greenCnx := newMigrationMockConn("green-cnx")

		var pc *partitionConsumer
		var parentClosed atomic.Bool
		rpc := &migrationMockRPCClient{
			lookups: map[string]internal.LookupService{
				"": &migrationMockLookup{
					proxyURL:   blueProxyURL,
					lookupAddr: blueBrokerURL,
				},
				"pulsar://green-proxy:6650": &migrationMockLookup{
					proxyURL:   greenProxyURL,
					lookupAddr: greenBrokerURL,
				},
			},
			onRequest: func(
				_ context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
			) (*internal.RPCResult, error) {
				if cnx == blueCnx {
					pc.SetRedirectedClusterURI("pulsar://green-proxy:6650")
					return nil, errors.New("server error: TopicTerminatedError: Topic was already terminated")
				}
				return &internal.RPCResult{
					Cnx: greenCnx,
					Response: &pb.BaseCommand{
						Type: pb.BaseCommand_SUCCESS.Enum(),
					},
				}, nil
			},
		}

		bo := &fixedBackoffPolicy{delay: 10 * time.Millisecond}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		pc = &partitionConsumer{
			parentConsumer: &reconnectGiveUpStubConsumer{onClose: func() { parentClosed.Store(true) }},
			client: &client{
				cnxPool: &migrationMockPool{
					byPhysicalHost: map[string]internal.Connection{
						"proxy:6650":       blueCnx,
						"green-proxy:6650": greenCnx,
					},
				},
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
			},
			topic:                "persistent://public/default/migrated-topic",
			consumerID:           1,
			options:              &partitionConsumerOpts{subscription: "sub", subscriptionMode: Durable},
			log:                  log.DefaultNopLogger(),
			compressionProviders: sync.Map{},
			connectedCh:          make(chan uint64, 2),
			connectClosedCh:      make(chan *connectionClosed, 1),
			queueCh:              make(chan []*message, 1),
			clearQueueCh:         make(chan func(id *trackingMessageID)),
			metrics:              newTestMetrics(),
			ctx:                  ctx,
			cancelFunc:           cancel,
			backoffPolicyFunc:    func() backoff.Policy { return bo },
		}
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case cb := <-pc.clearQueueCh:
					cb(nil)
				}
			}
		}()
		pc.setConsumerState(consumerReady)
		pc._setConn(blueCnx)

		pc.reconnectToBroker(&connectionClosed{cnx: blueCnx})

		assert.False(t, parentClosed.Load(), "consumer must not close when redirected during TopicTerminatedError")
		assert.Equal(t, greenCnx, pc._getConn())
	})

	t.Run("circular redirect back to seen URI applies backoff instead of closing", func(t *testing.T) {
		blueProxyURL, _ := url.Parse("pulsar://blue-proxy:6650")
		blueBrokerURL, _ := url.Parse("pulsar://blue-broker:6650")
		greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
		greenBrokerURL, _ := url.Parse("pulsar://green-broker:6650")

		blueCnx := newMigrationMockConn("blue-cnx")
		greenCnx := newMigrationMockConn("green-cnx")

		var pc *partitionConsumer
		var parentClosed atomic.Bool
		var attempts atomic.Int32
		rpc := &migrationMockRPCClient{
			lookups: map[string]internal.LookupService{
				"pulsar://blue-proxy:6650": &migrationMockLookup{
					proxyURL:   blueProxyURL,
					lookupAddr: blueBrokerURL,
				},
				"pulsar://green-proxy:6650": &migrationMockLookup{
					proxyURL:   greenProxyURL,
					lookupAddr: greenBrokerURL,
				},
			},
			onRequest: func(
				_ context.Context, cnx internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
			) (*internal.RPCResult, error) {
				n := attempts.Add(1)
				if n == 1 {
					// Redirect from initial blue -> unseen green (free immediate retry).
					pc.SetRedirectedClusterURI("pulsar://green-proxy:6650")
					return nil, errors.New("server error: TopicTerminatedError: Topic was already terminated")
				}
				if n == 2 {
					// Circular redirect from green -> already-seen blue: must not close
					// consumer, but must consume maxRetry and back off.
					pc.SetRedirectedClusterURI("pulsar://blue-proxy:6650")
					return nil, errors.New("server error: TopicTerminatedError: Topic was already terminated")
				}
				return &internal.RPCResult{
					Cnx: cnx,
					Response: &pb.BaseCommand{
						Type: pb.BaseCommand_SUCCESS.Enum(),
					},
				}, nil
			},
		}

		maxRetry := uint(2)
		bo := &fixedBackoffPolicy{delay: 25 * time.Millisecond}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		pc = &partitionConsumer{
			parentConsumer: &reconnectGiveUpStubConsumer{onClose: func() { parentClosed.Store(true) }},
			client: &client{
				cnxPool: &migrationMockPool{
					byPhysicalHost: map[string]internal.Connection{
						"blue-proxy:6650":  blueCnx,
						"green-proxy:6650": greenCnx,
					},
				},
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
			},
			topic:      "persistent://public/default/circular-topic",
			consumerID: 1,
			options: &partitionConsumerOpts{
				subscription:         "sub",
				subscriptionMode:     Durable,
				maxReconnectToBroker: &maxRetry,
			},
			log:                  log.DefaultNopLogger(),
			compressionProviders: sync.Map{},
			connectedCh:          make(chan uint64, 2),
			connectClosedCh:      make(chan *connectionClosed, 1),
			queueCh:              make(chan []*message, 1),
			clearQueueCh:         make(chan func(id *trackingMessageID)),
			metrics:              newTestMetrics(),
			ctx:                  ctx,
			cancelFunc:           cancel,
			backoffPolicyFunc:    func() backoff.Policy { return bo },
		}
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case cb := <-pc.clearQueueCh:
					cb(nil)
				}
			}
		}()
		pc.setConsumerState(consumerReady)
		pc._setConn(blueCnx)
		pc.SetRedirectedClusterURI("pulsar://blue-proxy:6650")

		start := time.Now()
		pc.reconnectToBroker(&connectionClosed{cnx: blueCnx})
		elapsed := time.Since(start)

		assert.False(t, parentClosed.Load(), "circular redirect TopicTerminatedError must not close consumer")
		assert.Equal(t, int32(3), attempts.Load())
		assert.Equal(t, int32(2), bo.calls.Load(),
			"initial backoff + one backoff on circular redirect back to already-seen URI")
		assert.GreaterOrEqual(t, elapsed, 45*time.Millisecond)
		assert.Equal(t, blueCnx, pc._getConn())
	})

	t.Run("ordinary TopicTerminatedError without redirect closes consumer", func(t *testing.T) {
		proxyURL, _ := url.Parse("pulsar://proxy:6650")
		brokerURL, _ := url.Parse("pulsar://broker-1:6650")
		cnx := newMigrationMockConn("blue-cnx")

		var parentClosed atomic.Bool
		rpc := &migrationMockRPCClient{
			lookups: map[string]internal.LookupService{
				"": &migrationMockLookup{proxyURL: proxyURL, lookupAddr: brokerURL},
			},
			onRequest: func(
				_ context.Context, _ internal.Connection, _ uint64, _ pb.BaseCommand_Type, _ proto.Message,
			) (*internal.RPCResult, error) {
				return nil, errors.New("server error: TopicTerminatedError: Topic was already terminated")
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		pc := &partitionConsumer{
			parentConsumer: &reconnectGiveUpStubConsumer{onClose: func() { parentClosed.Store(true) }},
			client: &client{
				cnxPool:   &migrationMockPool{byPhysicalHost: map[string]internal.Connection{"proxy:6650": cnx}},
				rpcClient: rpc,
				log:       log.DefaultNopLogger(),
			},
			topic:                "persistent://public/default/terminated-topic",
			consumerID:           1,
			options:              &partitionConsumerOpts{subscription: "sub", subscriptionMode: Durable},
			log:                  log.DefaultNopLogger(),
			compressionProviders: sync.Map{},
			connectedCh:          make(chan uint64, 1),
			connectClosedCh:      make(chan *connectionClosed, 1),
			queueCh:              make(chan []*message, 1),
			clearQueueCh:         make(chan func(id *trackingMessageID)),
			metrics:              newTestMetrics(),
			ctx:                  ctx,
			cancelFunc:           cancel,
			backoffPolicyFunc:    func() backoff.Policy { return &fixedBackoffPolicy{delay: 5 * time.Millisecond} },
		}
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case cb := <-pc.clearQueueCh:
					cb(nil)
				}
			}
		}()
		pc.setConsumerState(consumerReady)
		pc._setConn(cnx)

		pc.reconnectToBroker(&connectionClosed{cnx: cnx})

		assert.Eventually(t, parentClosed.Load, time.Second, 10*time.Millisecond)
	})
}

func TestLookupTopicFallsBackToLookupWhenConnIsNil(t *testing.T) {
	proxyURL, _ := url.Parse("pulsar://proxy:6650")
	brokerURL, _ := url.Parse("pulsar://broker-1:6650")

	lookup := &trackingAssignedLookup{proxyURL: proxyURL, lookupAddr: brokerURL}
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{"": lookup},
	}

	p := &partitionProducer{
		client: &client{rpcClient: rpc, log: log.DefaultNopLogger()},
		topic:  "persistent://public/default/nil-conn",
		log:    log.DefaultNopLogger(),
	}
	lr, err := p.lookupTopic(assignedBrokerTarget{url: "pulsar://broker-2:6650"})
	require.NoError(t, err)
	assert.Equal(t, "broker-1:6650", lr.LogicalAddr.Host)
	assert.Equal(t, "proxy:6650", lr.PhysicalAddr.Host)

	pc := &partitionConsumer{
		client: &client{rpcClient: rpc, log: log.DefaultNopLogger()},
		topic:  "persistent://public/default/nil-conn",
		log:    log.DefaultNopLogger(),
	}
	lr, err = pc.lookupTopic(assignedBrokerTarget{url: "pulsar://broker-2:6650"})
	require.NoError(t, err)
	assert.Equal(t, "broker-1:6650", lr.LogicalAddr.Host)
	assert.Equal(t, "proxy:6650", lr.PhysicalAddr.Host)
	assert.Empty(t, lookup.getAssignedCalls(),
		"should fall back to Lookup instead of guessing proxy=false when conn is nil")
}

type dialRecord struct {
	logicalHost  string
	physicalHost string
}

type recordingDialPool struct {
	internal.ConnectionPool
	byKey map[dialRecord]internal.Connection
	mu    sync.Mutex
	dials []dialRecord
}

func (p *recordingDialPool) GetConnection(
	logicalAddr *url.URL, physicalAddr *url.URL, _ int32,
) (internal.Connection, error) {
	rec := dialRecord{
		logicalHost:  logicalAddr.Host,
		physicalHost: physicalAddr.Host,
	}
	p.mu.Lock()
	p.dials = append(p.dials, rec)
	p.mu.Unlock()
	if cnx, ok := p.byKey[rec]; ok {
		return cnx, nil
	}
	return nil, errors.New("unexpected dial: logical=" + rec.logicalHost + " physical=" + rec.physicalHost)
}

func (p *recordingDialPool) getDials() []dialRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]dialRecord, len(p.dials))
	copy(out, p.dials)
	return out
}

func TestConsumerDirectToProxyMigrationHandoffUsesAssigningConnProxyMode(t *testing.T) {
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerAURL, _ := url.Parse("pulsar://green-broker-a:6650")

	// Start on a direct (non-proxied) blue connection, then migrate to a proxied green cluster.
	blueDirectCnx := newMigrationMockConn("blue-direct")
	blueDirectCnx.proxied = false
	greenProxiedA := newMigrationMockConn("green-proxied-a")
	greenProxiedB := newMigrationMockConn("green-proxied-b")

	greenLookup := &trackingAssignedLookup{
		proxyURL:   greenProxyURL,
		lookupAddr: greenBrokerAURL,
	}
	var calls atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"pulsar://green-proxy:6650": greenLookup,
		},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			require.Equal(t, pb.BaseCommand_SUBSCRIBE, cmdType)
			if calls.Add(1) == 1 {
				// While subscribe to green-broker-a (via green-proxy) is in flight,
				// green-broker-a closes and assigns green-broker-b. grabConn rolls
				// pc.conn back to blueDirectCnx (proxied=false) on error; the retry
				// must still dial green-broker-b via green-proxy using greenProxiedA's
				// proxy mode.
				mc := cnx.(*migrationMockConn)
				go func() {
					mc.mu.Lock()
					h := mc.consumer
					mc.mu.Unlock()
					h.ConnectionClosed(mc, &pb.CommandCloseConsumer{
						ConsumerId:               proto.Uint64(1),
						AssignedBrokerServiceUrl: proto.String("pulsar://green-broker-b:6650"),
					})
				}()
				<-ctx.Done()
				return nil, context.Cause(ctx)
			}
			return &internal.RPCResult{
				Cnx: cnx,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_SUCCESS.Enum(),
				},
			}, nil
		},
	}

	pool := &recordingDialPool{
		byKey: map[dialRecord]internal.Connection{
			{logicalHost: "green-broker-a:6650", physicalHost: "green-proxy:6650"}: greenProxiedA,
			{logicalHost: "green-broker-b:6650", physicalHost: "green-proxy:6650"}: greenProxiedB,
		},
	}

	bo := &fixedBackoffPolicy{delay: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pc := &partitionConsumer{
		client: &client{
			cnxPool:   pool,
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
		},
		topic:                "persistent://public/default/direct-to-proxy",
		consumerID:           1,
		options:              &partitionConsumerOpts{subscription: "sub", subscriptionMode: Durable},
		log:                  log.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		connectedCh:          make(chan uint64, 2),
		connectClosedCh:      make(chan *connectionClosed, 1),
		queueCh:              make(chan []*message, 1),
		clearQueueCh:         make(chan func(id *trackingMessageID)),
		metrics:              newTestMetrics(),
		ctx:                  ctx,
		cancelFunc:           cancel,
		backoffPolicyFunc:    func() backoff.Policy { return bo },
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case cb := <-pc.clearQueueCh:
				cb(nil)
			}
		}
	}()
	pc.setConsumerState(consumerReady)
	pc._setConn(blueDirectCnx)
	pc.SetRedirectedClusterURI("pulsar://green-proxy:6650")

	pc.reconnectToBroker(&connectionClosed{cnx: blueDirectCnx})

	assert.Equal(t, []dialRecord{
		{logicalHost: "green-broker-a:6650", physicalHost: "green-proxy:6650"},
		{logicalHost: "green-broker-b:6650", physicalHost: "green-proxy:6650"},
	}, pool.getDials(),
		"handoff retry must dial green-broker-b via green-proxy rather than using restored direct blue conn")
	assert.Equal(t, greenProxiedB, pc._getConn())
}

func TestProducerDirectToProxyMigrationHandoffUsesAssigningConnProxyMode(t *testing.T) {
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerAURL, _ := url.Parse("pulsar://green-broker-a:6650")

	// Start on a direct (non-proxied) blue connection, then migrate to a proxied green cluster.
	blueDirectCnx := newMigrationMockConn("blue-direct")
	blueDirectCnx.proxied = false
	greenProxiedA := newMigrationMockConn("green-proxied-a")
	greenProxiedB := newMigrationMockConn("green-proxied-b")

	greenLookup := &trackingAssignedLookup{
		proxyURL:   greenProxyURL,
		lookupAddr: greenBrokerAURL,
	}
	var calls atomic.Int32
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"pulsar://green-proxy:6650": greenLookup,
		},
		onRequest: func(
			ctx context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			require.Equal(t, pb.BaseCommand_PRODUCER, cmdType)
			if calls.Add(1) == 1 {
				// While the PRODUCER request to green-broker-a (via green-proxy) is in
				// flight, green-broker-a closes and assigns green-broker-b. The retry
				// must still dial green-broker-b via green-proxy. This is an
				// end-to-end handoff check: grabCnx keeps the new proxied connection,
				// so it does not exercise the stored-vs-assigning proxy-mode mismatch.
				mc := cnx.(*migrationMockConn)
				go func() {
					mc.mu.Lock()
					l := mc.listener
					mc.mu.Unlock()
					l.ConnectionClosed(mc, &pb.CommandCloseProducer{
						ProducerId:               proto.Uint64(1),
						AssignedBrokerServiceUrl: proto.String("pulsar://green-broker-b:6650"),
					})
				}()
				<-ctx.Done()
				return nil, context.Cause(ctx)
			}
			return &internal.RPCResult{
				Cnx: cnx,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
					ProducerSuccess: &pb.CommandProducerSuccess{
						ProducerName: proto.String("handed-off-producer"),
					},
				},
			}, nil
		},
	}

	pool := &recordingDialPool{
		byKey: map[dialRecord]internal.Connection{
			{logicalHost: "green-broker-a:6650", physicalHost: "green-proxy:6650"}: greenProxiedA,
			{logicalHost: "green-broker-b:6650", physicalHost: "green-proxy:6650"}: greenProxiedB,
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := &partitionProducer{
		client: &client{
			cnxPool:   pool,
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:             "persistent://public/default/direct-to-proxy",
		producerID:        1,
		options:           &ProducerOptions{DisableBatching: true},
		log:               log.DefaultNopLogger(),
		connectClosedCh:   make(chan *connectionClosed, 1),
		pendingQueue:      internal.NewBlockingQueue(10),
		schemaCache:       newSchemaCache(),
		metrics:           newTestMetrics(),
		ctx:               ctx,
		cancelFunc:        cancel,
		backOffPolicyFunc: func() backoff.Policy { return &fixedBackoffPolicy{delay: 5 * time.Millisecond} },
	}
	p.setProducerState(producerReady)
	p._setConn(blueDirectCnx)
	p.SetRedirectedClusterURI("pulsar://green-proxy:6650")

	p.reconnectToBroker(&connectionClosed{cnx: blueDirectCnx})

	assert.Equal(t, []dialRecord{
		{logicalHost: "green-broker-a:6650", physicalHost: "green-proxy:6650"},
		{logicalHost: "green-broker-b:6650", physicalHost: "green-proxy:6650"},
	}, pool.getDials(),
		"handoff retry must dial green-broker-b via green-proxy when the assigning connection was proxied")
	assert.Equal(t, greenProxiedB, p._getConn())
}

func TestConsumerEstablishedConnCloseHandoffUsesAssigningConnProxyMode(t *testing.T) {
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerAURL, _ := url.Parse("pulsar://green-broker-a:6650")
	greenBrokerBURL, _ := url.Parse("pulsar://green-broker-b:6650")

	greenProxiedA := newMigrationMockConn("green-proxied-a")
	greenProxiedB := newMigrationMockConn("green-proxied-b")

	greenLookup := &trackingAssignedLookup{
		proxyURL:   greenProxyURL,
		lookupAddr: greenBrokerAURL,
	}
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"pulsar://green-proxy:6650": greenLookup,
		},
		onRequest: func(
			_ context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			require.Equal(t, pb.BaseCommand_SUBSCRIBE, cmdType)
			return &internal.RPCResult{
				Cnx: cnx,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_SUCCESS.Enum(),
				},
			}, nil
		},
	}

	pool := &recordingDialPool{
		byKey: map[dialRecord]internal.Connection{
			{logicalHost: "green-broker-b:6650", physicalHost: "green-proxy:6650"}: greenProxiedB,
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pc := &partitionConsumer{
		client: &client{
			cnxPool:   pool,
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
		},
		topic:                "persistent://public/default/established-close",
		consumerID:           1,
		options:              &partitionConsumerOpts{subscription: "sub", subscriptionMode: Durable},
		log:                  log.DefaultNopLogger(),
		compressionProviders: sync.Map{},
		connectedCh:          make(chan uint64, 2),
		connectClosedCh:      make(chan *connectionClosed, 1),
		queueCh:              make(chan []*message, 1),
		clearQueueCh:         make(chan func(id *trackingMessageID)),
		metrics:              newTestMetrics(),
		ctx:                  ctx,
		cancelFunc:           cancel,
		backoffPolicyFunc:    func() backoff.Policy { return &fixedBackoffPolicy{delay: 5 * time.Millisecond} },
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case cb := <-pc.clearQueueCh:
				cb(nil)
			}
		}
	}()
	pc.setConsumerState(consumerReady)
	pc._setConn(greenProxiedA)
	pc.SetRedirectedClusterURI("pulsar://green-proxy:6650")

	// The broker closes an already-established proxied connection and assigns broker B.
	pc.ConnectionClosed(greenProxiedA, &pb.CommandCloseConsumer{
		ConsumerId:               proto.Uint64(1),
		AssignedBrokerServiceUrl: proto.String(greenBrokerBURL.String()),
	})
	ev := <-pc.connectClosedCh
	require.Equal(t, "pulsar://green-broker-b:6650", ev.assignedBrokerURL)

	pc.reconnectToBroker(ev)

	assert.Equal(t, []dialRecord{
		{logicalHost: "green-broker-b:6650", physicalHost: "green-proxy:6650"},
	}, pool.getDials(), "established-close handoff must dial the assigned broker via the proxy")
	assert.Equal(t, greenProxiedB, pc._getConn())
}

func TestProducerEstablishedConnCloseHandoffUsesAssigningConnProxyMode(t *testing.T) {
	greenProxyURL, _ := url.Parse("pulsar://green-proxy:6650")
	greenBrokerAURL, _ := url.Parse("pulsar://green-broker-a:6650")
	greenBrokerBURL, _ := url.Parse("pulsar://green-broker-b:6650")

	greenProxiedA := newMigrationMockConn("green-proxied-a")
	greenProxiedB := newMigrationMockConn("green-proxied-b")

	greenLookup := &trackingAssignedLookup{
		proxyURL:   greenProxyURL,
		lookupAddr: greenBrokerAURL,
	}
	rpc := &migrationMockRPCClient{
		lookups: map[string]internal.LookupService{
			"pulsar://green-proxy:6650": greenLookup,
		},
		onRequest: func(
			_ context.Context, cnx internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, _ proto.Message,
		) (*internal.RPCResult, error) {
			require.Equal(t, pb.BaseCommand_PRODUCER, cmdType)
			return &internal.RPCResult{
				Cnx: cnx,
				Response: &pb.BaseCommand{
					Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
					ProducerSuccess: &pb.CommandProducerSuccess{
						ProducerName: proto.String("established-close-producer"),
					},
				},
			}, nil
		},
	}

	pool := &recordingDialPool{
		byKey: map[dialRecord]internal.Connection{
			{logicalHost: "green-broker-b:6650", physicalHost: "green-proxy:6650"}: greenProxiedB,
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := &partitionProducer{
		client: &client{
			cnxPool:   pool,
			rpcClient: rpc,
			log:       log.DefaultNopLogger(),
			metrics:   internal.NewMetricsProvider(0, map[string]string{}, prometheus.NewRegistry()),
		},
		topic:             "persistent://public/default/established-close",
		producerID:        1,
		options:           &ProducerOptions{DisableBatching: true},
		log:               log.DefaultNopLogger(),
		connectClosedCh:   make(chan *connectionClosed, 1),
		pendingQueue:      internal.NewBlockingQueue(10),
		schemaCache:       newSchemaCache(),
		metrics:           newTestMetrics(),
		ctx:               ctx,
		cancelFunc:        cancel,
		backOffPolicyFunc: func() backoff.Policy { return &fixedBackoffPolicy{delay: 5 * time.Millisecond} },
	}
	p.setProducerState(producerReady)
	p._setConn(greenProxiedA)
	p.SetRedirectedClusterURI("pulsar://green-proxy:6650")

	// The broker closes an already-established proxied connection and assigns broker B.
	p.ConnectionClosed(greenProxiedA, &pb.CommandCloseProducer{
		ProducerId:               proto.Uint64(1),
		AssignedBrokerServiceUrl: proto.String(greenBrokerBURL.String()),
	})
	ev := <-p.connectClosedCh
	require.Equal(t, "pulsar://green-broker-b:6650", ev.assignedBrokerURL)

	p.reconnectToBroker(ev)

	assert.Equal(t, []dialRecord{
		{logicalHost: "green-broker-b:6650", physicalHost: "green-proxy:6650"},
	}, pool.getDials(), "established-close handoff must dial the assigned broker via the proxy")
	assert.Equal(t, greenProxiedB, p._getConn())
}

type logicalHostMockPool struct {
	internal.ConnectionPool
	byLogicalHost map[string]internal.Connection
}

func (p *logicalHostMockPool) GetConnection(logicalAddr *url.URL, _ *url.URL, _ int32) (internal.Connection, error) {
	if cnx, ok := p.byLogicalHost[logicalAddr.Host]; ok {
		return cnx, nil
	}
	return nil, errors.New("unexpected logical host: " + logicalAddr.Host)
}
