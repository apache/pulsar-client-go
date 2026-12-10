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

package pulsarv5

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

func TestSegmentTopicName(t *testing.T) {
	name, err := segmentTopicName("topic://public/default/orders", 0, 0x7fff, 1)
	require.NoError(t, err)
	assert.Equal(t, "segment://public/default/orders/0000-7fff-1", name)

	_, err = segmentTopicName("persistent://public/default/orders", 0, 0x7fff, 1)
	assert.Error(t, err)
}

func TestNewSegmentLayout(t *testing.T) {
	dag := &pb.ScalableTopicDAG{
		Epoch: proto.Uint64(5),
		Segments: []*pb.SegmentInfoProto{
			seg(2, 0x8000, 0xffff, pb.SegmentState_ACTIVE),
			seg(1, 0x0000, 0x7fff, pb.SegmentState_ACTIVE),
			seg(0, 0x0000, 0xffff, pb.SegmentState_SEALED),
			seg(3, 0x0000, 0xffff, pb.SegmentState(99)),
		},
		ControllerBrokerUrl:    proto.String("pulsar://ctl:6650"),
		ControllerBrokerUrlTls: proto.String("pulsar+ssl://ctl:6651"),
	}
	l, err := newSegmentLayout("topic://public/default/orders", dag)
	require.NoError(t, err)

	assert.Equal(t, uint64(5), l.epoch)
	assert.Equal(t, "topic://public/default/orders", l.topic)
	assert.Equal(t, "pulsar://ctl:6650", l.controllerURL)
	assert.Equal(t, "pulsar+ssl://ctl:6651", l.controllerURLTLS)
	require.Len(t, l.active, 2)
	assert.Equal(t, int64(1), l.active[0].id)
	assert.Equal(t, int64(2), l.active[1].id)
	assert.Equal(t, "segment://public/default/orders/0000-7fff-1", l.active[0].attachTopic)
	assert.Equal(t, "segment://public/default/orders/8000-ffff-2", l.active[1].attachTopic)
	require.Len(t, l.sealed, 1)
	assert.Equal(t, int64(0), l.sealed[0].id)
	assert.Equal(t, "segment://public/default/orders/0000-ffff-0", l.sealed[0].attachTopic)
	assert.False(t, l.allLegacy())

	s, ok := l.activeByID(2)
	assert.True(t, ok)
	assert.Equal(t, uint16(0x8000), s.hashStart)
	_, ok = l.activeByID(0)
	assert.False(t, ok)
	assert.True(t, l.contains(0))
	assert.True(t, l.contains(1))
	assert.False(t, l.contains(3))
}

func TestSegmentLayoutParents(t *testing.T) {
	split := seg(3, 0x0000, 0x7fff, pb.SegmentState_ACTIVE)
	split.ParentIds = []uint64{1}
	merged := seg(4, 0x8000, 0xffff, pb.SegmentState_ACTIVE)
	merged.ParentIds = []uint64{1, 2}
	dag := &pb.ScalableTopicDAG{Epoch: proto.Uint64(3), Segments: []*pb.SegmentInfoProto{
		seg(1, 0x0000, 0xffff, pb.SegmentState_SEALED), seg(2, 0x0000, 0xffff, pb.SegmentState_SEALED), split, merged,
	}}
	l, err := newSegmentLayout("topic://public/default/orders", dag)
	require.NoError(t, err)

	require.Len(t, l.sealed, 2)
	assert.Empty(t, l.sealed[0].parents)
	assert.Empty(t, l.sealed[1].parents)
	require.Len(t, l.active, 2)
	assert.Equal(t, int64(3), l.active[0].id)
	assert.Equal(t, []int64{1}, l.active[0].parents)
	assert.Equal(t, int64(4), l.active[1].id)
	assert.Equal(t, []int64{1, 2}, l.active[1].parents)
}

func TestNewSegmentLayoutLegacy(t *testing.T) {
	s := seg(0, 0, 0xffff, pb.SegmentState_ACTIVE)
	s.LegacyTopicName = proto.String("persistent://public/default/old-partition-0")
	s.EntryBucketSplits = []uint32{0x4000}
	dag := &pb.ScalableTopicDAG{Epoch: proto.Uint64(1), Segments: []*pb.SegmentInfoProto{s}}
	l, err := newSegmentLayout("topic://public/default/old", dag)
	require.NoError(t, err)
	require.Len(t, l.active, 1)
	assert.Equal(t, "persistent://public/default/old-partition-0", l.active[0].attachTopic)
	assert.True(t, l.active[0].legacy)
	assert.Equal(t, []uint32{0x4000}, l.active[0].bucketSplits)
	assert.True(t, l.allLegacy())
}
