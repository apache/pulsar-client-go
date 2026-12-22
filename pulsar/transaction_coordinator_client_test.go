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
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// tcFakeConnectionPool only provides the round-robin index the transaction handlers ask for.
type tcFakeConnectionPool struct {
	internal.ConnectionPool
}

func (*tcFakeConnectionPool) GenerateRoundRobinIndex() int32 { return 0 }

// tcFakeConnection is a connection that never closes.
type tcFakeConnection struct {
	internal.Connection
	closeCh chan struct{}
}

func (c *tcFakeConnection) WaitForClose() <-chan struct{} { return c.closeCh }

// tcFakeRPCClient answers every TC_CLIENT_CONNECT_REQUEST with a connection that never closes.
type tcFakeRPCClient struct {
	internal.RPCClient
	requestID atomic.Uint64
}

func (r *tcFakeRPCClient) NewRequestID() uint64 { return r.requestID.Add(1) }

func (r *tcFakeRPCClient) RequestWithCnxKeySuffix(_ *url.URL, _ *url.URL, _ int32, _ uint64,
	_ pb.BaseCommand_Type, _ proto.Message) (*internal.RPCResult, error) {
	return &internal.RPCResult{Cnx: &tcFakeConnection{closeCh: make(chan struct{})}}, nil
}

// tcFakeLookupService reports `partitions` transaction coordinator partitions and fails the lookup of the
// assign topic partition `failPartition`.
type tcFakeLookupService struct {
	internal.LookupService
	partitions    int
	failPartition uint64
}

func (l *tcFakeLookupService) GetPartitionedTopicMetadata(string) (*internal.PartitionedTopicMetadata, error) {
	return &internal.PartitionedTopicMetadata{Partitions: l.partitions}, nil
}

func (l *tcFakeLookupService) Lookup(topic string) (*internal.LookupResult, error) {
	if topic == getTCAssignTopicName(l.failPartition) {
		return nil, errors.New("lookup failed")
	}
	addr, _ := url.Parse("pulsar://localhost:6650")
	return &internal.LookupResult{LogicalAddr: addr, PhysicalAddr: addr}, nil
}

// countTransactionHandlerGoroutines counts the goroutines started for transaction handlers: the events loop
// (runEventsLoop) and the connection-close watcher (grabConn).
func countTransactionHandlerGoroutines() int {
	buf := make([]byte, 4<<20)
	n := runtime.Stack(buf, true)
	count := 0
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, "(*transactionHandler).runEventsLoop") ||
			strings.Contains(g, "(*transactionHandler).grabConn.func1") {
			count++
		}
	}
	return count
}

// TestTransactionCoordinatorClientStartClosesCreatedHandlersOnFailure asserts that when start() fails to create
// the handler of a later partition, the handlers it already created do not keep running.
func TestTransactionCoordinatorClientStartClosesCreatedHandlersOnFailure(t *testing.T) {
	baseline := countTransactionHandlerGoroutines()

	c := &client{
		cnxPool:       &tcFakeConnectionPool{},
		rpcClient:     &tcFakeRPCClient{},
		lookupService: &tcFakeLookupService{partitions: 3, failPartition: 2},
		log:           log.DefaultNopLogger(),
	}
	tc := newTransactionCoordinatorClientImpl(c)

	err := tc.start()
	require.Error(t, err)

	assert.Eventually(t, func() bool {
		return countTransactionHandlerGoroutines() <= baseline
	}, 5*time.Second, 10*time.Millisecond,
		"the transaction handlers created before the failure are still running")
}

type tcReconnectBroker struct {
	ln         net.Listener
	serviceURL string
	accepted   atomic.Int64
	tcConnects atomic.Int64
	acceptDone chan struct{}

	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func newTCReconnectBroker(t *testing.T) *tcReconnectBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	b := &tcReconnectBroker{
		ln:         ln,
		serviceURL: "pulsar://" + ln.Addr().String(),
		acceptDone: make(chan struct{}),
		conns:      make(map[net.Conn]struct{}),
	}
	go b.acceptLoop()
	return b
}

func (b *tcReconnectBroker) acceptLoop() {
	defer close(b.acceptDone)
	for {
		cnx, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.accepted.Add(1)
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			_ = cnx.Close()
			return
		}
		b.conns[cnx] = struct{}{}
		b.wg.Add(1)
		b.mu.Unlock()
		go b.serveConn(cnx)
	}
}

func (b *tcReconnectBroker) serveConn(cnx net.Conn) {
	defer b.wg.Done()
	defer func() {
		b.mu.Lock()
		delete(b.conns, cnx)
		b.mu.Unlock()
		_ = cnx.Close()
	}()
	for {
		cmd, err := readTCReconnectFrame(cnx)
		if err != nil {
			return
		}
		resp := b.respond(cmd)
		if resp == nil {
			continue
		}
		if err := writeTCReconnectFrame(cnx, resp); err != nil {
			return
		}
	}
}

func (b *tcReconnectBroker) respond(cmd *pb.BaseCommand) *pb.BaseCommand {
	switch cmd.GetType() {
	case pb.BaseCommand_CONNECT:
		return &pb.BaseCommand{
			Type:      pb.BaseCommand_CONNECTED.Enum(),
			Connected: &pb.CommandConnected{ServerVersion: proto.String("fake-tc-reconnect-broker")},
		}
	case pb.BaseCommand_PING:
		return &pb.BaseCommand{
			Type: pb.BaseCommand_PONG.Enum(),
			Pong: &pb.CommandPong{},
		}
	case pb.BaseCommand_PARTITIONED_METADATA:
		return &pb.BaseCommand{
			Type: pb.BaseCommand_PARTITIONED_METADATA_RESPONSE.Enum(),
			PartitionMetadataResponse: &pb.CommandPartitionedTopicMetadataResponse{
				RequestId:  cmd.GetPartitionMetadata().RequestId,
				Partitions: proto.Uint32(1),
			},
		}
	case pb.BaseCommand_LOOKUP:
		return &pb.BaseCommand{
			Type: pb.BaseCommand_LOOKUP_RESPONSE.Enum(),
			LookupTopicResponse: &pb.CommandLookupTopicResponse{
				RequestId:        cmd.GetLookupTopic().RequestId,
				Response:         pb.CommandLookupTopicResponse_Connect.Enum(),
				BrokerServiceUrl: proto.String(b.serviceURL),
			},
		}
	case pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST:
		b.tcConnects.Add(1)
		return &pb.BaseCommand{
			Type: pb.BaseCommand_TC_CLIENT_CONNECT_RESPONSE.Enum(),
			TcClientConnectResponse: &pb.CommandTcClientConnectResponse{
				RequestId: cmd.GetTcClientConnectRequest().RequestId,
			},
		}
	default:
		return nil
	}
}

func (b *tcReconnectBroker) close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	_ = b.ln.Close()
	for cnx := range b.conns {
		_ = cnx.Close()
	}
	b.mu.Unlock()
	<-b.acceptDone
	b.wg.Wait()
}

func readTCReconnectFrame(r io.Reader) (*pb.BaseCommand, error) {
	var sizeBuf [4]byte
	if _, err := io.ReadFull(r, sizeBuf[:]); err != nil {
		return nil, err
	}
	frameSize := binary.BigEndian.Uint32(sizeBuf[:])
	frame := make([]byte, frameSize)
	if _, err := io.ReadFull(r, frame); err != nil {
		return nil, err
	}
	cmdSize := binary.BigEndian.Uint32(frame[:4])
	var cmd pb.BaseCommand
	if err := proto.Unmarshal(frame[4:4+cmdSize], &cmd); err != nil {
		return nil, err
	}
	return &cmd, nil
}

func writeTCReconnectFrame(w io.Writer, cmd *pb.BaseCommand) error {
	cmdBytes, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	cmdSize := uint32(len(cmdBytes))
	frameSize := 4 + cmdSize
	buf := make([]byte, 8+len(cmdBytes))
	binary.BigEndian.PutUint32(buf[0:4], frameSize)
	binary.BigEndian.PutUint32(buf[4:8], cmdSize)
	copy(buf[8:], cmdBytes)
	_, err = w.Write(buf)
	return err
}

type tcGatedLookupService struct {
	internal.LookupService
	addr         *url.URL
	enteredCh    chan struct{}
	releaseCh    chan struct{}
	secondCallCh chan struct{}
	calls        atomic.Int32
	releaseOnce  sync.Once
	secondOnce   sync.Once
}

func newTCGatedLookupService(delegate internal.LookupService, serviceURL string) *tcGatedLookupService {
	addr, _ := url.Parse(serviceURL)
	return &tcGatedLookupService{
		LookupService: delegate,
		addr:          addr,
		enteredCh:     make(chan struct{}),
		releaseCh:     make(chan struct{}),
		secondCallCh:  make(chan struct{}),
	}
}

func (g *tcGatedLookupService) Lookup(_ string) (*internal.LookupResult, error) {
	if g.calls.Add(1) == 1 {
		close(g.enteredCh)
		<-g.releaseCh
		return &internal.LookupResult{LogicalAddr: g.addr, PhysicalAddr: g.addr}, nil
	}
	g.secondOnce.Do(func() { close(g.secondCallCh) })
	return &internal.LookupResult{LogicalAddr: g.addr, PhysicalAddr: g.addr}, nil
}

func (g *tcGatedLookupService) release() {
	g.releaseOnce.Do(func() { close(g.releaseCh) })
}

func (g *tcGatedLookupService) secondCallObserved() bool {
	select {
	case <-g.secondCallCh:
		return true
	default:
		return false
	}
}

func TestTransactionCoordinatorReconnectDoesNotDialAfterClientClose(t *testing.T) {
	cases := []struct {
		name               string
		closeHandlersFirst bool
	}{
		{name: "client close", closeHandlersFirst: false},
		{name: "handlers closed before client close", closeHandlersFirst: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseline := countTransactionHandlerGoroutines()

			broker := newTCReconnectBroker(t)
			defer broker.close()

			cli, err := NewClient(ClientOptions{
				URL:               broker.serviceURL,
				EnableTransaction: true,
				OperationTimeout:  5 * time.Second,
				ConnectionTimeout: 5 * time.Second,
				MetricsRegisterer: prometheus.NewRegistry(),
				Logger:            log.DefaultNopLogger(),
			})
			require.NoError(t, err)
			require.Equal(t, int64(1), broker.accepted.Load())
			require.Equal(t, int64(1), broker.tcConnects.Load())

			c := cli.(*client)
			require.Len(t, c.tcClient.handlers, 1)

			gated := newTCGatedLookupService(c.lookupService, broker.serviceURL)
			c.lookupService = gated
			defer func() {
				gated.release()
				c.tcClient.close()
				cli.Close()
				assert.Eventually(t, func() bool {
					return countTransactionHandlerGoroutines() <= baseline
				}, 5*time.Second, 10*time.Millisecond)
			}()

			// Closing the initial coordinator connection triggers reconnectToBroker,
			// which passes the handler state check and blocks inside Lookup.
			c.tcClient.handlers[0].getConn().Close()
			select {
			case <-gated.enteredCh:
			case <-time.After(5 * time.Second):
				t.Fatal("coordinator reconnect did not enter gated lookup")
			}

			if tc.closeHandlersFirst {
				c.tcClient.close()
			}
			cli.Close()

			require.Equal(t, int64(1), broker.accepted.Load())
			require.Equal(t, int64(1), broker.tcConnects.Load())

			gated.release()

			require.Eventually(t, func() bool {
				return broker.accepted.Load() > 1 ||
					gated.secondCallObserved() ||
					countTransactionHandlerGoroutines() <= baseline
			}, 5*time.Second, 10*time.Millisecond,
				"post-release coordinator reconnect did not finish its attempt")

			assert.Equal(t, int64(1), broker.accepted.Load(),
				"in-flight coordinator reconnect must not open a new TCP connection after Client.Close")
			assert.Equal(t, int64(1), broker.tcConnects.Load(),
				"in-flight coordinator reconnect must not send TC_CLIENT_CONNECT after Client.Close")
			if tc.closeHandlersFirst {
				assert.Eventually(t, func() bool {
					return countTransactionHandlerGoroutines() <= baseline
				}, 5*time.Second, 10*time.Millisecond)
			}
		})
	}
}
