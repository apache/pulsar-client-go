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
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// fakeTCBroker is a minimal in-process broker that speaks just enough of the
// Pulsar binary protocol for a client created with EnableTransaction to start
// its transaction coordinator handlers: it completes the CONNECT handshake,
// answers PARTITIONED_METADATA with a single partition, answers LOOKUP with a
// Connect response pointing back at itself, and accepts
// TC_CLIENT_CONNECT_REQUEST. It counts every accepted connection so a test can
// observe whether the client opens new ones after client.Close().
type fakeTCBroker struct {
	listener   net.Listener
	serviceURL string

	accepted atomic.Int64

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup

	shutdownCh   chan struct{}
	shutdownOnce sync.Once
}

func newFakeTCBroker(t *testing.T) *fakeTCBroker {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err, "failed to start fake broker listener")
	b := &fakeTCBroker{
		listener:   ln,
		serviceURL: "pulsar://" + ln.Addr().String(),
		conns:      make(map[net.Conn]struct{}),
		shutdownCh: make(chan struct{}),
	}
	go b.acceptLoop()
	return b
}

func (b *fakeTCBroker) acceptedCount() int64 {
	return b.accepted.Load()
}

func (b *fakeTCBroker) acceptLoop() {
	for {
		cnx, err := b.listener.Accept()
		if err != nil {
			return
		}
		b.mu.Lock()
		b.conns[cnx] = struct{}{}
		b.mu.Unlock()
		b.wg.Add(1)
		go b.serveConn(cnx)
	}
}

func (b *fakeTCBroker) serveConn(cnx net.Conn) {
	defer b.wg.Done()
	defer func() {
		b.mu.Lock()
		delete(b.conns, cnx)
		b.mu.Unlock()
		_ = cnx.Close()
	}()
	b.accepted.Add(1)
	for {
		cmd, err := readFakeTCFrame(cnx)
		if err != nil {
			return
		}
		resp := b.respond(cmd)
		if resp == nil {
			continue
		}
		if err := writeFakeTCFrame(cnx, resp); err != nil {
			return
		}
	}
}

func (b *fakeTCBroker) respond(cmd *pb.BaseCommand) *pb.BaseCommand {
	switch cmd.GetType() {
	case pb.BaseCommand_CONNECT:
		return &pb.BaseCommand{
			Type:      fakeTCEnum(pb.BaseCommand_CONNECTED),
			Connected: &pb.CommandConnected{ServerVersion: proto.String("fake-tc-broker")},
		}
	case pb.BaseCommand_PING:
		return &pb.BaseCommand{
			Type: fakeTCEnum(pb.BaseCommand_PONG),
			Pong: &pb.CommandPong{},
		}
	case pb.BaseCommand_PARTITIONED_METADATA:
		return &pb.BaseCommand{
			Type: fakeTCEnum(pb.BaseCommand_PARTITIONED_METADATA_RESPONSE),
			PartitionMetadataResponse: &pb.CommandPartitionedTopicMetadataResponse{
				RequestId:  cmd.GetPartitionMetadata().RequestId,
				Partitions: proto.Uint32(1),
			},
		}
	case pb.BaseCommand_LOOKUP:
		return &pb.BaseCommand{
			Type: fakeTCEnum(pb.BaseCommand_LOOKUP_RESPONSE),
			LookupTopicResponse: &pb.CommandLookupTopicResponse{
				RequestId:        cmd.GetLookupTopic().RequestId,
				Response:         fakeTCEnum(pb.CommandLookupTopicResponse_Connect),
				BrokerServiceUrl: proto.String(b.serviceURL),
			},
		}
	case pb.BaseCommand_TC_CLIENT_CONNECT_REQUEST:
		return &pb.BaseCommand{
			Type: fakeTCEnum(pb.BaseCommand_TC_CLIENT_CONNECT_RESPONSE),
			TcClientConnectResponse: &pb.CommandTcClientConnectResponse{
				RequestId: cmd.GetTcClientConnectRequest().RequestId,
			},
		}
	default:
		return nil
	}
}

func (b *fakeTCBroker) shutdown() {
	b.shutdownOnce.Do(func() {
		close(b.shutdownCh)
		_ = b.listener.Close()
		b.mu.Lock()
		for cnx := range b.conns {
			_ = cnx.Close()
		}
		b.mu.Unlock()
		b.wg.Wait()
	})
}

// fakeTCEnum returns a pointer to an enum value, the way the generated
// protobuf code expects pointer enum fields to be set.
func fakeTCEnum[E ~int32](e E) *E {
	return &e
}

// writeFakeTCFrame writes one command in the Pulsar wire format used by this
// client: [FRAME_SIZE][CMD_SIZE][CMD], all big-endian, where FRAME_SIZE is
// CMD_SIZE + 4.
func writeFakeTCFrame(cnx net.Conn, cmd *pb.BaseCommand) error {
	payload, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	frame := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)+4))
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(payload)))
	copy(frame[8:], payload)
	_, err = cnx.Write(frame)
	return err
}

func readFakeTCFrame(cnx net.Conn) (*pb.BaseCommand, error) {
	var sizeBuf [4]byte
	if _, err := io.ReadFull(cnx, sizeBuf[:]); err != nil {
		return nil, err
	}
	frameSize := binary.BigEndian.Uint32(sizeBuf[:])
	if frameSize < 4 || frameSize > 16<<20 {
		return nil, fmt.Errorf("invalid frame size %d", frameSize)
	}
	rest := make([]byte, frameSize)
	if _, err := io.ReadFull(cnx, rest); err != nil {
		return nil, err
	}
	cmdSize := binary.BigEndian.Uint32(rest[0:4])
	if uint64(cmdSize)+4 > uint64(frameSize) {
		return nil, fmt.Errorf("invalid command size %d in frame of %d", cmdSize, frameSize)
	}
	cmd := &pb.BaseCommand{}
	if err := proto.Unmarshal(rest[4:4+cmdSize], cmd); err != nil {
		return nil, err
	}
	return cmd, nil
}

// TestClientCloseClosesTransactionCoordinatorHandlers verifies that
// client.Close() shuts down the transaction coordinator handlers that
// newClient starts when EnableTransaction is set
// (apache/pulsar-client-go#1720). After Close returns, the handlers must be
// marked closed and must not reconnect: the fake broker stays reachable, so a
// handler that was not closed reconnects within milliseconds and the broker
// sees a new connection.
func TestClientCloseClosesTransactionCoordinatorHandlers(t *testing.T) {
	broker := newFakeTCBroker(t)
	defer broker.shutdown()

	pulsarClient, err := NewClient(ClientOptions{
		URL:               broker.serviceURL,
		EnableTransaction: true,
	})
	if err != nil {
		t.Fatalf("failed to create client against fake broker: %v", err)
	}
	defer func() {
		if pulsarClient != nil {
			pulsarClient.Close()
		}
	}()

	c, ok := pulsarClient.(*client)
	require.True(t, ok, "NewClient must return *client")
	require.NotNil(t, c.tcClient, "tcClient must be started when EnableTransaction is set")
	require.Len(t, c.tcClient.handlers, 1, "expected one transaction handler for one TC partition")

	handler := c.tcClient.handlers[0]
	require.NotNil(t, handler.conn.Load(), "the handler must hold a connection to the broker")
	require.Equal(t, txnHandlerState(txnHandlerReady), handler.getState())

	acceptedBeforeClose := broker.acceptedCount()
	require.GreaterOrEqual(t, acceptedBeforeClose, int64(1),
		"the handler must have connected to the broker before Close")

	pulsarClient.Close()

	// Expected behaviour: after client.Close() returns, nothing the client
	// started keeps running. The handler must be marked closed and it must
	// not reconnect to the broker.
	assert.Equal(t, txnHandlerState(txnHandlerClosed), handler.getState(),
		"transaction handler must be marked closed after client.Close()")

	// If the handler was not closed, runEventsLoop receives the connection
	// closed event and reconnectToBroker opens a new connection to the
	// (still reachable) broker within milliseconds. Watch for one.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if after := broker.acceptedCount(); after > acceptedBeforeClose {
			t.Fatalf("transaction handler reconnected after client.Close(): "+
				"broker accepted %d connection(s), %d before Close", after, acceptedBeforeClose)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A transaction request made after client.Close() must fail with an error
// instead of blocking forever: the closed handlers no longer run an event loop
// that receives requests, and a blocked caller would also keep one permit of
// the transaction coordinator client's semaphore.
func TestTransactionRequestsFailAfterClientClose(t *testing.T) {
	broker := newFakeTCBroker(t)
	defer broker.shutdown()

	pulsarClient, err := NewClient(ClientOptions{
		URL:               broker.serviceURL,
		EnableTransaction: true,
	})
	require.NoError(t, err)
	c, ok := pulsarClient.(*client)
	require.True(t, ok, "NewClient must return *client")
	tc := c.tcClient
	require.NotNil(t, tc)

	pulsarClient.Close()

	txnID := &TxnID{MostSigBits: 0, LeastSigBits: 1}
	requests := map[string]func() error{
		"newTransaction": func() error {
			_, err := tc.newTransaction(time.Minute)
			return err
		},
		"addPublishPartitionToTxn": func() error {
			return tc.addPublishPartitionToTxn(txnID, []string{"persistent://public/default/t"})
		},
		"addSubscriptionToTxn": func() error {
			return tc.addSubscriptionToTxn(txnID, "persistent://public/default/t", "sub")
		},
		"endTxn": func() error {
			return tc.endTxn(txnID, pb.TxnAction_COMMIT)
		},
	}
	for name, request := range requests {
		t.Run(name, func(t *testing.T) {
			errCh := make(chan error, 1)
			go func() { errCh <- request() }()
			select {
			case err := <-errCh:
				assert.ErrorIs(t, err, errTransactionHandlerClosed)
			case <-time.After(5 * time.Second):
				t.Fatalf("%s blocked after client.Close()", name)
			}
		})
	}
}

// A request that was queued again after its connection closed must be failed,
// not left waiting, when the handler is closed before the event loop receives it.
func TestTransactionRetryFailsWhenHandlerCloses(t *testing.T) {
	newHandler := func() *transactionHandler {
		return &transactionHandler{
			closeCh:   make(chan any),
			requestCh: make(chan any),
		}
	}

	t.Run("closed while queued again", func(t *testing.T) {
		h := newHandler()
		op := &endTxnOp{errCh: make(chan error)}
		require.True(t, h.checkRetriableError(internal.ErrConnectionClosed, op))
		h.close()
		select {
		case err := <-op.errCh:
			assert.ErrorIs(t, err, errTransactionHandlerClosed)
		case <-time.After(5 * time.Second):
			t.Fatal("request was not failed after the handler was closed")
		}
	})

	t.Run("already closed", func(t *testing.T) {
		h := newHandler()
		h.close()
		op := &endTxnOp{errCh: make(chan error)}
		assert.False(t, h.checkRetriableError(internal.ErrConnectionClosed, op),
			"the error must go to the caller instead of queueing the request again")
	})
}

// When the connection and the handler are closed at the same time, the connection watcher may
// pick the connection signal after the event loop has returned. It must exit instead of blocking
// on the send to connectClosedCh forever.
func TestTransactionConnectionWatcherExitsWhenHandlerCloses(t *testing.T) {
	h := &transactionHandler{
		closeCh:         make(chan any),
		connectClosedCh: make(chan *connectionClosed),
	}
	h.close()
	connClosed := make(chan struct{})
	close(connClosed)

	// Both channels are ready and select picks randomly, so repeat to cover both branches.
	for i := 0; i < 100; i++ {
		done := make(chan struct{})
		go func() {
			h.watchConnectionClose(connClosed)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("connection watcher is blocked after the handler was closed")
		}
	}
}
