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
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

func TestProducerAccessModeForSegment(t *testing.T) {
	o := &ProducerOptions{
		ProducerAccessMode: ProducerAccessModeShared,
		segment:            &v5bridge.SegmentProducerOptions{AccessMode: pb.ProducerAccessMode_ExclusiveWithFencing},
	}
	assert.Equal(t, pb.ProducerAccessMode_ExclusiveWithFencing, producerAccessModeFor(o))

	o = &ProducerOptions{ProducerAccessMode: ProducerAccessModeExclusive}
	assert.Equal(t, toProtoProducerAccessMode(ProducerAccessModeExclusive), producerAccessModeFor(o))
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
