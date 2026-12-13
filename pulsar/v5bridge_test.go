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
	"fmt"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

func TestClientInternalsOf(t *testing.T) {
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
	require.NoError(t, err)
	defer c.Close()

	ci, ok := v5bridge.ClientInternalsOf(c)
	require.True(t, ok)
	assert.NotNil(t, ci.CnxPool)
	assert.NotNil(t, ci.RPCClient)
	assert.NotNil(t, ci.LookupService)
	assert.NotNil(t, ci.MemLimit)
	assert.NotNil(t, ci.Logger)
	assert.Greater(t, int64(ci.OperationTimeout), int64(0))

	_, ok = v5bridge.ClientInternalsOf("x")
	assert.False(t, ok)
}

// TestBatchIndexAckID covers the id that the V5 consumer acknowledges in place of an id of one
// message of a batch that has no batch tracker, as an id restored from its bytes: the id gets a
// tracker of its own, with every index outstanding, so that a consumer with batch-index
// acknowledgment acknowledges only that index, whether it groups its acknowledgments or not.
func TestBatchIndexAckID(t *testing.T) {
	restored, err := DeserializeMessageID(newMessageID(5, 7, 1, 0, 3).Serialize())
	require.NoError(t, err)
	v, ok := v5bridge.BatchIndexAckID(restored)
	require.True(t, ok)
	id, isTracking := v.(*trackingMessageID)
	require.True(t, isTracking, "got a %T", v)
	assert.Equal(t, newMessageID(5, 7, 1, 0, 3), MessageID(id.messageID))
	require.NotNil(t, id.tracker)
	assert.Equal(t, uint(3), id.tracker.size)
	assert.True(t, id.receivedTime.IsZero(), "the id was not received, so it has no receive time")

	ackSetOf := func(ids []*pb.MessageIdData) []int64 {
		require.Len(t, ids, 1)
		assert.Equal(t, uint64(5), ids[0].GetLedgerId())
		assert.Equal(t, uint64(7), ids[0].GetEntryId())
		return ids[0].AckSet
	}
	// Indexes 0 and 2 stay outstanding.
	const wantAckSet = int64(0b101)

	// A consumer that sends each acknowledgment at once.
	eventsCh := make(chan interface{}, 1)
	pc := &partitionConsumer{
		eventsCh: eventsCh,
		options:  &partitionConsumerOpts{enableBatchIndexAck: true},
		metrics:  newTestMetrics(),
		log:      log.DefaultNopLogger(),
	}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 1},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)
	require.NoError(t, pc.AckID(id))
	select {
	case ev := <-eventsCh:
		req, ok := ev.(*ackRequest)
		require.True(t, ok, "got a %T", ev)
		assert.Equal(t, []int64{wantAckSet}, req.msgID.tracker.toAckSet())
	default:
		require.FailNow(t, "the ack was not sent")
	}

	// A consumer that groups its acknowledgments.
	var acked []*pb.MessageIdData
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 1000}, nil, nil,
		func(ids []*pb.MessageIdData) { acked = ids })
	v, ok = v5bridge.BatchIndexAckID(restored)
	require.True(t, ok)
	require.NoError(t, pc.AckID(v.(MessageID)))
	pc.ackGroupingTracker.flush()
	assert.Equal(t, []int64{wantAckSet}, ackSetOf(acked))

	// The ids that are left as they are: one with a tracker, as an id the consumer received, one
	// that is not in a batch, one of a batch of a single message or of an unknown size, a chunk,
	// and a value that is not a message id.
	tracked := newTrackingMessageID(5, 7, 1, 0, 3, newAckTracker(3, nil))
	for _, other := range []any{
		tracked,
		newMessageID(5, 7, -1, 0, 0),
		newMessageID(5, 7, 0, 0, 1),
		newMessageID(5, 7, 1, 0, 0),
		newChunkMessageID(&messageID{ledgerID: 5, entryID: 6, batchIdx: -1},
			&messageID{ledgerID: 5, entryID: 7, batchIdx: -1}),
		"not an id",
		nil,
	} {
		_, ok := v5bridge.BatchIndexAckID(other)
		assert.False(t, ok, "%v", other)
	}
}

func TestProducerAccessModeForSegment(t *testing.T) {
	o := &ProducerOptions{
		ProducerAccessMode: ProducerAccessModeShared,
		segment:            &v5bridge.SegmentProducerOptions{AccessMode: pb.ProducerAccessMode_ExclusiveWithFencing},
	}
	assert.Equal(t, pb.ProducerAccessMode_ExclusiveWithFencing, producerAccessModeFor(o))

	o = &ProducerOptions{ProducerAccessMode: ProducerAccessModeExclusive}
	assert.Equal(t, toProtoProducerAccessMode(ProducerAccessModeExclusive), producerAccessModeFor(o))
}

// TestOnlySegmentProducerRecoversFromSendError covers which producers reconnect on their own after
// a send error the connection does not handle, rather than have the connection close: a segment
// producer does, and a v4 producer keeps closing the connection.
func TestOnlySegmentProducerRecoversFromSendError(t *testing.T) {
	var _ internal.SendErrorRecoverer = (*partitionProducer)(nil)

	p := &partitionProducer{options: &ProducerOptions{segment: &v5bridge.SegmentProducerOptions{}}}
	assert.True(t, p.RecoversFromSendError(), "a segment producer")

	p = &partitionProducer{options: &ProducerOptions{}}
	assert.False(t, p.RecoversFromSendError(), "a v4 producer")
}

func TestInitialSequenceIDGenerator(t *testing.T) {
	id := int64(100)
	g := initialSequenceIDGenerator(&ProducerOptions{segment: &v5bridge.SegmentProducerOptions{InitialSequenceID: &id}})
	require.NotNil(t, g)
	assert.Equal(t, uint64(101), *g)

	assert.Nil(t, initialSequenceIDGenerator(&ProducerOptions{}))
	assert.Nil(t, initialSequenceIDGenerator(&ProducerOptions{segment: &v5bridge.SegmentProducerOptions{}}))
}

// TestSegmentProducerLeavesMemoryToCaller covers a segment producer whose memory is admitted
// upstream: it neither reserves nor releases client memory, since the V5 producer holds the memory
// of each send until the send completes, and so never blocks on it. A v4 producer still reserves
// and releases it.
func TestSegmentProducerLeavesMemoryToCaller(t *testing.T) {
	newTestProducer := func(seg *v5bridge.SegmentProducerOptions) (*partitionProducer, internal.MemoryLimitController) {
		memLimit := internal.NewMemoryLimitController(10, 0)
		testMetrics := internal.NewMetricsProvider(2, map[string]string{}, prometheus.NewRegistry()).
			GetLeveledMetrics("t")
		return &partitionProducer{
			client:           &client{memLimit: memLimit},
			options:          &ProducerOptions{segment: seg},
			metrics:          testMetrics,
			log:              log.DefaultNopLogger(),
			publishSemaphore: internal.NewSemaphore(10),
		}, memLimit
	}
	newRequest := func(ctx context.Context, p *partitionProducer) *sendRequest {
		return &sendRequest{
			ctx:              ctx,
			producer:         p,
			msg:              &ProducerMessage{},
			callbackOnce:     &sync.Once{},
			totalChunks:      1,
			uncompressedSize: 100,
			sendAsBatch:      true,
		}
	}

	p, memLimit := newTestProducer(&v5bridge.SegmentProducerOptions{MemoryAdmittedUpstream: true})
	// The caller holds the memory, past the limit: a regression to the blocking ReserveMemory fails
	// fast when the context expires.
	memLimit.ForceReserveMemory(100)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sr := newRequest(ctx, p)
	require.NoError(t, p.reserveResources(sr))
	assert.Equal(t, int64(100), memLimit.CurrentUsage(), "the segment producer reserves nothing")
	sr.done(nil, nil)
	assert.Equal(t, int64(100), memLimit.CurrentUsage(), "the segment producer releases nothing")

	p, memLimit = newTestProducer(nil)
	sr = newRequest(context.Background(), p)
	require.NoError(t, p.reserveResources(sr))
	assert.Equal(t, int64(100), memLimit.CurrentUsage(), "a v4 producer reserves the memory")
	sr.done(nil, nil)
	assert.Zero(t, memLimit.CurrentUsage(), "a v4 producer releases the memory")
}

// closedRequest is a request that a connection failed with CloseRequest.
type closedRequest struct {
	id  uint64
	err error
}

// cancellingConnection reports the requests that are failed with CloseRequest.
type cancellingConnection struct {
	dummyConnection
	closed chan closedRequest
}

func (c *cancellingConnection) CloseRequest(requestID uint64, err error) {
	c.closed <- closedRequest{id: requestID, err: err}
}

// roundRobinMockPool is grabConnMockPool with the round-robin index that a new producer takes.
type roundRobinMockPool struct {
	grabConnMockPool
}

func (*roundRobinMockPool) GenerateRoundRobinIndex() int32 { return 0 }

// waitingProducerRPC answers the PRODUCER command as the broker does for a producer that waits for
// exclusive access: it does not answer until the connection fails the request with CloseRequest,
// or for 5 seconds. It records the CLOSE_PRODUCER commands.
type waitingProducerRPC struct {
	closeTestRPC
	cnx          *cancellingConnection
	nextID       atomic.Uint64
	producerSent chan uint64 // receives the request id of each PRODUCER command
	mu           sync.Mutex
	closed       []uint64 // the producer ids of the CLOSE_PRODUCER commands
}

func (r *waitingProducerRPC) NewRequestID() uint64  { return r.nextID.Add(1) }
func (r *waitingProducerRPC) NewProducerID() uint64 { return 7 }

func (r *waitingProducerRPC) LookupService(_ string) (internal.LookupService, error) {
	u, _ := url.Parse("pulsar://localhost:6650")
	return &grabConnMockLookup{result: &internal.LookupResult{LogicalAddr: u, PhysicalAddr: u}}, nil
}

func (r *waitingProducerRPC) RequestOnCnx(_ context.Context, _ internal.Connection, id uint64,
	cmd pb.BaseCommand_Type, msg proto.Message) (*internal.RPCResult, error) {
	switch cmd {
	case pb.BaseCommand_PRODUCER:
		r.producerSent <- id
		select {
		case cr := <-r.cnx.closed:
			if cr.id != id {
				return nil, fmt.Errorf("request %d was closed instead of the PRODUCER request %d", cr.id, id)
			}
			return nil, cr.err
		case <-time.After(5 * time.Second):
			return nil, errors.New("the PRODUCER request was never closed")
		}
	case pb.BaseCommand_CLOSE_PRODUCER:
		r.mu.Lock()
		r.closed = append(r.closed, msg.(*pb.CommandCloseProducer).GetProducerId())
		r.mu.Unlock()
		return &internal.RPCResult{Response: &pb.BaseCommand{Type: pb.BaseCommand_SUCCESS.Enum()}}, nil
	default:
		return nil, fmt.Errorf("unexpected command %v", cmd)
	}
}

func (r *waitingProducerRPC) closedProducers() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.closed)
}

// TestSegmentProducerCreationEndsWithCreateCtx covers the creation of a segment producer that waits
// for the broker, as a WaitForExclusive producer waits for exclusive access, when its CreateCtx
// ends: the PRODUCER request is failed, the broker is told to close the producer, and the creation
// fails with the cause of the ctx.
func TestSegmentProducerCreationEndsWithCreateCtx(t *testing.T) {
	conn := &cancellingConnection{closed: make(chan closedRequest, 1)}
	rpc := &waitingProducerRPC{cnx: conn, producerSent: make(chan uint64, 1)}
	cl := &client{
		rpcClient: rpc,
		cnxPool:   &roundRobinMockPool{grabConnMockPool{cnx: conn}},
		log:       log.DefaultNopLogger(),
		memLimit:  internal.NewMemoryLimitController(1<<20, 0),
		metrics:   internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	topic := "segment://public/default/t/0000-ffff-0"
	opts := &ProducerOptions{Topic: topic, DisableBatching: true, segment: &v5bridge.SegmentProducerOptions{
		AccessMode: pb.ProducerAccessMode_WaitForExclusive,
		CreateCtx:  ctx,
	}}
	created := make(chan error, 1)
	go func() {
		_, err := newPartitionProducer(cl, topic, opts, 0, cl.metrics.GetLeveledMetrics(topic))
		created <- err
	}()

	var requestID uint64
	select {
	case requestID = <-rpc.producerSent:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the PRODUCER request was not sent")
	}
	cancel()
	select {
	case err := <-created:
		assert.ErrorIs(t, err, context.Canceled, "the creation fails with the cause of the ctx")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the creation did not end")
	}
	assert.NotZero(t, requestID)
	assert.Equal(t, []uint64{7}, rpc.closedProducers(), "the broker is told to close the producer")
}

// TestSegmentConnectHooks checks what bounds and observes the connections of a producer: a v4
// producer has nothing, while it is created and when it reconnects. A segment producer is bounded
// by its CreateCtx, if any, while it is created, and reports nothing then; when it reconnects, it is
// bounded by its own ctx, which Close ends, and reports a lost exclusive access with
// ExclusiveAccessLost, if any.
func TestSegmentConnectHooks(t *testing.T) {
	producerCtx := context.WithValue(context.Background(), struct{}{}, "producer")
	newProducer := func(seg *v5bridge.SegmentProducerOptions, created bool) *partitionProducer {
		return &partitionProducer{ctx: producerCtx, created: created,
			options: &ProducerOptions{ProducerAccessMode: ProducerAccessModeWaitForExclusive, segment: seg}}
	}
	for _, created := range []bool{false, true} {
		ctx, _, onNotReady := newProducer(nil, created).segmentConnectHooks()
		assert.Nil(t, ctx, "a v4 producer, created %v", created)
		assert.Nil(t, onNotReady, "a v4 producer, created %v", created)
	}

	createCtx := context.WithValue(context.Background(), struct{}{}, "create")
	lost := 0
	seg := &v5bridge.SegmentProducerOptions{CreateCtx: createCtx, ExclusiveAccessLost: func() { lost++ }}
	ctx, reason, onNotReady := newProducer(seg, false).segmentConnectHooks()
	assert.Equal(t, createCtx, ctx, "the creation of a segment producer")
	assert.Contains(t, reason, "creation")
	assert.Nil(t, onNotReady, "the creation reports nothing")

	ctx, reason, onNotReady = newProducer(seg, true).segmentConnectHooks()
	assert.Equal(t, producerCtx, ctx, "a reconnection of a segment producer")
	assert.Contains(t, reason, "closed")
	require.NotNil(t, onNotReady)
	onNotReady()
	assert.Equal(t, 1, lost)

	ctx, _, onNotReady = newProducer(&v5bridge.SegmentProducerOptions{}, false).segmentConnectHooks()
	assert.Nil(t, ctx, "a segment producer without a CreateCtx")
	assert.Nil(t, onNotReady)
	ctx, _, onNotReady = newProducer(&v5bridge.SegmentProducerOptions{}, true).segmentConnectHooks()
	assert.Equal(t, producerCtx, ctx, "a reconnection of a segment producer without ExclusiveAccessLost")
	assert.Nil(t, onNotReady)
}

// reconnectingProducerRPC accepts the first PRODUCER command of a producer at once. It answers each
// later one, a reconnection, as the broker answers a WaitForExclusive producer whose segment
// another producer holds: with a ProducerSuccess that is not ready, which it reports to onNotReady
// when the request is sent with RequestProducerOnCnx, and then with nothing, until the connection
// fails the request with CloseRequest or the test releases it. It records the CLOSE_PRODUCER
// commands.
type reconnectingProducerRPC struct {
	closeTestRPC
	cnx     *cancellingConnection
	nextID  atomic.Uint64
	release chan struct{} // closing it ends the reconnections that wait
	waiting chan uint64   // receives the request id of each reconnection, once it waits
	ended   chan error    // receives the outcome of each reconnection

	mu        sync.Mutex
	producers int // the PRODUCER commands
	notifying int // the PRODUCER commands sent with RequestProducerOnCnx
	closed    []uint64
}

func newReconnectingProducerRPC(cnx *cancellingConnection) *reconnectingProducerRPC {
	return &reconnectingProducerRPC{cnx: cnx, release: make(chan struct{}), waiting: make(chan uint64, 4),
		ended: make(chan error, 4)}
}

func (r *reconnectingProducerRPC) NewRequestID() uint64  { return r.nextID.Add(1) }
func (r *reconnectingProducerRPC) NewProducerID() uint64 { return 7 }

func (r *reconnectingProducerRPC) LookupService(_ string) (internal.LookupService, error) {
	u, _ := url.Parse("pulsar://localhost:6650")
	return &grabConnMockLookup{result: &internal.LookupResult{LogicalAddr: u, PhysicalAddr: u}}, nil
}

func (r *reconnectingProducerRPC) RequestOnCnx(_ context.Context, _ internal.Connection, id uint64,
	cmd pb.BaseCommand_Type, msg proto.Message) (*internal.RPCResult, error) {
	switch cmd {
	case pb.BaseCommand_PRODUCER:
		return r.producer(id, false, nil)
	case pb.BaseCommand_CLOSE_PRODUCER:
		r.mu.Lock()
		r.closed = append(r.closed, msg.(*pb.CommandCloseProducer).GetProducerId())
		r.mu.Unlock()
		return &internal.RPCResult{Response: &pb.BaseCommand{Type: pb.BaseCommand_SUCCESS.Enum()}}, nil
	default:
		return nil, fmt.Errorf("unexpected command %v", cmd)
	}
}

func (r *reconnectingProducerRPC) RequestProducerOnCnx(_ context.Context, _ internal.Connection, id uint64,
	_ *pb.CommandProducer, onNotReady func()) (*internal.RPCResult, error) {
	return r.producer(id, true, onNotReady)
}

func (r *reconnectingProducerRPC) producer(id uint64, notifying bool, onNotReady func()) (*internal.RPCResult, error) {
	r.mu.Lock()
	r.producers++
	first := r.producers == 1
	if notifying {
		r.notifying++
	}
	r.mu.Unlock()
	if first {
		return &internal.RPCResult{Cnx: r.cnx, Response: &pb.BaseCommand{
			Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
			ProducerSuccess: &pb.CommandProducerSuccess{RequestId: proto.Uint64(id),
				ProducerName: proto.String("segment-producer"), ProducerReady: proto.Bool(true)},
		}}, nil
	}
	if onNotReady != nil {
		onNotReady()
	}
	r.waiting <- id
	var err error
	select {
	case cr := <-r.cnx.closed:
		err = cr.err
		if cr.id != id {
			err = fmt.Errorf("request %d was closed instead of the PRODUCER request %d", cr.id, id)
		}
	case <-r.release:
		err = errors.New("released by the test")
	}
	r.ended <- err
	return nil, err
}

func (r *reconnectingProducerRPC) counts() (producers, notifying int, closed []uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.producers, r.notifying, slices.Clone(r.closed)
}

func newReconnectTestClient(rpc *reconnectingProducerRPC) *client {
	return &client{
		rpcClient: rpc,
		cnxPool:   &roundRobinMockPool{grabConnMockPool{cnx: rpc.cnx}},
		log:       log.DefaultNopLogger(),
		memLimit:  internal.NewMemoryLimitController(1<<20, 0),
		metrics:   internal.NewMetricsProvider(4, nil, prometheus.NewRegistry()),
	}
}

// TestSegmentProducerReconnectWaitEndsOnClose covers a WaitForExclusive segment producer that
// reconnects and must wait for exclusive access again, as when another producer was granted its
// segment while it was disconnected: it reports that it lost the access, and closing it ends the
// wait, which fails the PRODUCER request and tells the broker to close the producer. Its creation
// reports nothing.
func TestSegmentProducerReconnectWaitEndsOnClose(t *testing.T) {
	rpc := newReconnectingProducerRPC(&cancellingConnection{closed: make(chan closedRequest, 4)})
	defer close(rpc.release)
	cl := newReconnectTestClient(rpc)
	lost := make(chan struct{}, 4)
	topic := "segment://public/default/t/0000-ffff-0"
	opts := &ProducerOptions{Topic: topic, DisableBatching: true, segment: &v5bridge.SegmentProducerOptions{
		AccessMode:          pb.ProducerAccessMode_WaitForExclusive,
		ExclusiveAccessLost: func() { lost <- struct{}{} },
	}}
	p, err := newPartitionProducer(cl, topic, opts, 0, cl.metrics.GetLeveledMetrics(topic))
	require.NoError(t, err)
	assert.Empty(t, lost, "the creation reports nothing")

	p.ConnectionClosed(p._getConn(), nil)
	select {
	case <-lost:
	case <-time.After(2 * time.Second):
		assert.Fail(t, "the reconnection did not report that it must wait for exclusive access again")
	}
	var requestID uint64
	select {
	case requestID = <-rpc.waiting:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the producer did not reconnect")
	}

	closed := make(chan struct{})
	go func() {
		p.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Close did not return")
	}
	select {
	case err := <-rpc.ended:
		assert.ErrorIs(t, err, context.Canceled, "closing the producer failed the PRODUCER request %d", requestID)
	case <-time.After(2 * time.Second):
		assert.Fail(t, "closing the producer did not end its wait for exclusive access")
	}
	// The reconnection tells the broker to close the producer once its request has failed.
	assert.Eventually(t, func() bool {
		_, _, closedProducers := rpc.counts()
		return slices.Equal(closedProducers, []uint64{7, 7})
	}, 5*time.Second, time.Millisecond, "the broker is told to close the producer that waited, and the producer")
	producers, notifying, _ := rpc.counts()
	assert.Equal(t, 2, producers)
	assert.Equal(t, 1, notifying, "only the reconnection reports the answers that are not ready")
}

// TestV4ProducerReconnectWaitIsUnchanged covers a v4 WaitForExclusive producer under the same
// conditions as TestSegmentProducerReconnectWaitEndsOnClose: it sends its PRODUCER commands as
// before, and closing it does not end the reconnection that waits for exclusive access.
func TestV4ProducerReconnectWaitIsUnchanged(t *testing.T) {
	rpc := newReconnectingProducerRPC(&cancellingConnection{closed: make(chan closedRequest, 4)})
	cl := newReconnectTestClient(rpc)
	topic := "persistent://public/default/t"
	opts := &ProducerOptions{Topic: topic, DisableBatching: true,
		ProducerAccessMode: ProducerAccessModeWaitForExclusive}
	p, err := newPartitionProducer(cl, topic, opts, 0, cl.metrics.GetLeveledMetrics(topic))
	require.NoError(t, err)

	p.ConnectionClosed(p._getConn(), nil)
	select {
	case <-rpc.waiting:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the producer did not reconnect")
	}
	p.Close()
	select {
	case err := <-rpc.ended:
		assert.Fail(t, "closing a v4 producer ended its reconnection", "%v", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(rpc.release)
	select {
	case <-rpc.ended:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the reconnection did not end once released")
	}
	producers, notifying, closedProducers := rpc.counts()
	assert.Equal(t, 2, producers)
	assert.Zero(t, notifying, "a v4 producer sends its PRODUCER commands with RequestOnCnx")
	assert.Equal(t, []uint64{7}, closedProducers, "only Close tells the broker to close the producer")
}

func TestSubscribeKeySharedMetaEntryBucketDispatch(t *testing.T) {
	sticky := &KeySharedPolicy{Mode: KeySharedPolicyModeSticky, HashRanges: []int{0, 0x7fff, 0x8000, 0xffff}}
	meta := subscribeKeySharedMeta(&partitionConsumerOpts{keySharedPolicy: sticky, entryBucketDispatch: true})
	require.NotNil(t, meta)
	assert.True(t, meta.GetEntryBucketDispatch())
	assert.Equal(t, pb.KeySharedMode_STICKY, meta.GetKeySharedMode())
	require.Len(t, meta.HashRanges, 2)
	assert.Equal(t, [2]int32{0, 0x7fff}, [2]int32{meta.HashRanges[0].GetStart(), meta.HashRanges[0].GetEnd()})
	assert.Equal(t, [2]int32{0x8000, 0xffff}, [2]int32{meta.HashRanges[1].GetStart(), meta.HashRanges[1].GetEnd()})

	// Without the flag the field is not sent, and the meta is the v4 one.
	plain := subscribeKeySharedMeta(&partitionConsumerOpts{keySharedPolicy: sticky})
	require.NotNil(t, plain)
	assert.Nil(t, plain.EntryBucketDispatch)
	assert.True(t, proto.Equal(toProtoKeySharedMeta(sticky), plain))

	// A nil policy gives a nil meta even with the flag.
	assert.Nil(t, subscribeKeySharedMeta(&partitionConsumerOpts{entryBucketDispatch: true}))

	// A one-value range passes through unchanged.
	one := &KeySharedPolicy{Mode: KeySharedPolicyModeSticky, HashRanges: []int{5, 5}}
	m := subscribeKeySharedMeta(&partitionConsumerOpts{keySharedPolicy: one, entryBucketDispatch: true})
	require.Len(t, m.HashRanges, 1)
	assert.Equal(t, [2]int32{5, 5}, [2]int32{m.HashRanges[0].GetStart(), m.HashRanges[0].GetEnd()})
}

func TestSegmentConsumerOptsEntryBucketDispatch(t *testing.T) {
	seg := ConsumerOptions{Topic: "t", SubscriptionName: "s",
		segment: &v5bridge.SegmentConsumerOptions{EntryBucketDispatch: true}}
	assert.True(t, newPartitionConsumerOpts("t", "c", 0, seg).entryBucketDispatch)
	seg.segment = &v5bridge.SegmentConsumerOptions{}
	assert.False(t, newPartitionConsumerOpts("t", "c", 0, seg).entryBucketDispatch)
	assert.False(t, newPartitionConsumerOpts("t", "c", 0, ConsumerOptions{}).entryBucketDispatch)
}

func TestClientInternalsTLSEnabled(t *testing.T) {
	for url, want := range map[string]bool{"pulsar+ssl://localhost:6651": true, "pulsar://localhost:6650": false} {
		c, err := NewClient(ClientOptions{URL: url})
		require.NoError(t, err)
		internals, ok := v5bridge.ClientInternalsOf(c)
		require.True(t, ok)
		assert.Equal(t, want, internals.TLSEnabled, url)
		c.Close()
	}
}

func TestCreateSegmentReaderRejectsWrongTypes(t *testing.T) {
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
	require.NoError(t, err)
	defer c.Close()

	_, err = v5bridge.CreateSegmentReader(42, ReaderOptions{}, v5bridge.SegmentConsumerOptions{})
	var perr *Error
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, InvalidConfiguration, perr.Result())

	_, err = v5bridge.CreateSegmentReader(c, ConsumerOptions{}, v5bridge.SegmentConsumerOptions{})
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, InvalidConfiguration, perr.Result())
}

func TestReachedEndOfTopicOfNonReader(t *testing.T) {
	assert.False(t, v5bridge.ReachedEndOfTopic(42))
	assert.False(t, v5bridge.ReachedEndOfTopic(nil))
}

func TestHasNextOrErrOfNonReader(t *testing.T) {
	for _, rd := range []any{42, nil, (*reader)(nil), &reader{}, &reader{c: &consumer{}}} {
		hasNext, err := v5bridge.HasNextOrErr(rd)
		assert.False(t, hasNext, "%#v", rd)
		require.Error(t, err, "%#v", rd)
		assert.NotErrorIs(t, err, v5bridge.ErrReaderClosed, "%#v", rd)
	}
}

func TestHasNextOrErrOfSegmentReader(t *testing.T) {
	readerOf := func(pc *partitionConsumer) *reader {
		c := &consumer{}
		c.consumers.Store([]*partitionConsumer{pc})
		return &reader{c: c}
	}

	t.Run("closed", func(t *testing.T) {
		pc := &partitionConsumer{log: log.DefaultNopLogger()}
		pc.setConsumerState(consumerClosed)
		hasNext, err := v5bridge.HasNextOrErr(readerOf(pc))
		assert.False(t, hasNext)
		require.ErrorIs(t, err, v5bridge.ErrReaderClosed)
		assert.False(t, pc.hasNext(), "hasNext reports the failure as false")
	})

	t.Run("message left", func(t *testing.T) {
		// The last message in the broker, known already, is after the last one read: no lookup.
		pc := &partitionConsumer{log: log.DefaultNopLogger()}
		pc.setConsumerState(consumerReady)
		pc.lastDequeuedMsg = newTrackingMessageID(5, 1, -1, 0, 0, nil)
		pc.lastMessageInBroker = newTrackingMessageID(5, 2, -1, 0, 0, nil)
		hasNext, err := v5bridge.HasNextOrErr(readerOf(pc))
		require.NoError(t, err)
		assert.True(t, hasNext)
		assert.True(t, pc.hasNext())
	})
}

type fakeBridgeTxnCoordinator struct {
	endErr error
}

func (f *fakeBridgeTxnCoordinator) AddPublishPartitionToTxn(uint64, uint64, []string) error {
	return nil
}

func (f *fakeBridgeTxnCoordinator) AddSubscriptionToTxn(uint64, uint64, string, string) error {
	return nil
}

func (f *fakeBridgeTxnCoordinator) EndTxn(context.Context, uint64, uint64, pb.TxnAction) error {
	return f.endErr
}

func newBridgeTxn(t *testing.T, endErr error, timeout time.Duration) Transaction {
	t.Helper()
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
	require.NoError(t, err)
	t.Cleanup(c.Close)
	txn, err := v5bridge.NewTransaction(c, &fakeBridgeTxnCoordinator{endErr: endErr}, 7, 8, timeout)
	require.NoError(t, err)
	return txn.(Transaction)
}

func TestBridgeTransactionMapsTxnServerErrors(t *testing.T) {
	txn := newBridgeTxn(t, &v5bridge.TxnServerError{Code: pb.ServerError_TransactionNotFound}, time.Minute)
	assert.Equal(t, TxnID{MostSigBits: 7, LeastSigBits: 8}, txn.GetTxnID())
	err := txn.Commit(context.Background())
	var e *Error
	require.True(t, errors.As(err, &e))
	assert.Equal(t, TransactionNoFoundError, e.Result())
	assert.Equal(t, TxnError, txn.GetState())

	txn = newBridgeTxn(t, &v5bridge.TxnServerError{Code: pb.ServerError_InvalidTxnStatus}, time.Minute)
	err = txn.Commit(context.Background())
	require.True(t, errors.As(err, &e))
	assert.Equal(t, InvalidStatus, e.Result())
	assert.Equal(t, TxnError, txn.GetState())

	txn = newBridgeTxn(t, &v5bridge.TxnServerError{Code: pb.ServerError_ServiceNotReady}, time.Minute)
	err = txn.Commit(context.Background())
	var se *v5bridge.TxnServerError
	require.True(t, errors.As(err, &se))
	assert.Equal(t, TxnCommitting, txn.GetState())
}

func TestBridgeTransactionTimesOut(t *testing.T) {
	txn := newBridgeTxn(t, nil, 50*time.Millisecond)
	assert.Eventually(t, func() bool { return txn.GetState() == TxnTimeout }, time.Second, 10*time.Millisecond)
}

func TestBridgeAckIDWithTxnRejectsWrongTypes(t *testing.T) {
	txn := &transaction{}
	id := &messageID{}
	assert.Error(t, v5bridge.AckIDWithTxn(nil, id, txn, true))
	assert.Error(t, v5bridge.AckIDWithTxn(&consumer{}, id, txn, false))
	assert.Error(t, v5bridge.AckIDWithTxn(&consumer{}, id, "not a txn", true))
	assert.Error(t, v5bridge.AckIDWithTxn("x", id, txn, true))
}

func TestMessageKeyBytesHook(t *testing.T) {
	tests := []struct {
		name   string
		msg    any
		key    []byte
		wantOK bool
	}{
		{"flagged base64 key", &message{key: "AQI=", keyB64Encoded: true}, []byte{1, 2}, true},
		{"flagged key that is not base64", &message{key: "%%", keyB64Encoded: true}, []byte("%%"), true},
		// A Java SEPARATED producer flags every key it sends, an empty one included.
		{"flagged empty key", &message{key: "", keyB64Encoded: true}, []byte{}, true},
		{"plain key", &message{key: "k"}, []byte("k"), true},
		{"no key", &message{}, nil, true},
		{"not a received message", "x", nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			key, ok := v5bridge.MessageKeyBytes(tc.msg)
			assert.Equal(t, tc.wantOK, ok)
			assert.Equal(t, tc.key, key)
		})
	}
}
