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

func intRange(start, end int32) *pb.IntRange {
	return &pb.IntRange{Start: proto.Int32(start), End: proto.Int32(end)}
}

func TestNewAssignment(t *testing.T) {
	a := newAssignment(&pb.ScalableConsumerAssignment{
		LayoutEpoch: proto.Uint64(7),
		Segments: []*pb.ScalableAssignedSegment{
			{
				SegmentId:    proto.Uint64(3),
				HashStart:    proto.Uint32(0x8000),
				HashEnd:      proto.Uint32(0xffff),
				SegmentTopic: proto.String("segment://t/n/x/8000-ffff-3"),
				BucketRanges: []*pb.IntRange{intRange(0, 0x3fff), intRange(0x4000, 0xffff)},
			},
			{
				SegmentId:    proto.Uint64(1),
				HashStart:    proto.Uint32(0),
				HashEnd:      proto.Uint32(0x7fff),
				SegmentTopic: proto.String("persistent://t/n/x-partition-0"),
			},
		},
	})

	assert.Equal(t, uint64(7), a.epoch)
	require.Len(t, a.segments, 2)

	s1 := a.segments[0]
	assert.Equal(t, int64(1), s1.id, "segments are sorted by id")
	assert.Equal(t, "persistent://t/n/x-partition-0", s1.attachTopic)
	assert.True(t, s1.legacy)
	assert.Nil(t, s1.bucketRanges)
	assert.False(t, s1.shared())

	s3 := a.segments[1]
	assert.Equal(t, int64(3), s3.id)
	assert.Equal(t, "segment://t/n/x/8000-ffff-3", s3.attachTopic)
	assert.False(t, s3.legacy)
	assert.Equal(t, []int{0, 0x3fff, 0x4000, 0xffff}, s3.bucketRanges)
	assert.True(t, s3.shared())
}

func TestAssignedSegmentSameSubscription(t *testing.T) {
	const topic = "segment://t/n/x/0000-ffff-1"
	ranges := []int{0, 0x7fff, 0x8000, 0xffff}
	a := assignedSegment{id: 1, attachTopic: topic, bucketRanges: ranges}

	assert.True(t, a.sameSubscription(assignedSegment{id: 1, attachTopic: topic, bucketRanges: ranges}),
		"equal topic and ranges")
	assert.True(t, a.sameSubscription(assignedSegment{id: 1, attachTopic: topic,
		bucketRanges: []int{0, 0x7fff, 0x8000, 0xffff}}), "equal ranges in a different slice")
	assert.False(t, a.sameSubscription(assignedSegment{id: 1, attachTopic: topic}),
		"non-empty ranges against none")
	assert.False(t, assignedSegment{id: 1, attachTopic: topic}.sameSubscription(a),
		"no ranges against non-empty ones")
	assert.False(t, a.sameSubscription(assignedSegment{id: 1, attachTopic: "segment://t/n/y/0000-ffff-1",
		bucketRanges: ranges}), "a different topic")
	assert.True(t, assignedSegment{id: 1, attachTopic: topic}.sameSubscription(assignedSegment{id: 1,
		attachTopic: topic}), "no ranges on either side")
}
