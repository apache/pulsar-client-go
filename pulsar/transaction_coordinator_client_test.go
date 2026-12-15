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
	"errors"
	"net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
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
