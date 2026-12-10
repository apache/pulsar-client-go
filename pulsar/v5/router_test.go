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
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

type routingVector struct {
	Key         string `json:"key"`
	Raw         uint32 `json:"raw"`
	SegmentHash uint16 `json:"segmentHash"`
	BucketHash  uint16 `json:"bucketHash"`
	Masked      uint32 `json:"masked"`
	Mod3        int64  `json:"mod3"`
}

func loadRoutingVectors(t *testing.T) []routingVector {
	data, err := os.ReadFile("testdata/routing_vectors.json")
	require.NoError(t, err)
	var vectors []routingVector
	require.NoError(t, json.Unmarshal(data, &vectors))
	require.NotEmpty(t, vectors)
	return vectors
}

func testSegment(id int64, start, end uint16) segment {
	return segment{id: id, hashStart: start, hashEnd: end}
}

func testLayout(legacy bool, segs ...segment) *segmentLayout {
	for i := range segs {
		segs[i].legacy = legacy
	}
	return &segmentLayout{topic: "topic://public/default/t", active: segs}
}

func seg(id uint64, start, end uint32, state pb.SegmentState) *pb.SegmentInfoProto {
	return &pb.SegmentInfoProto{
		SegmentId: proto.Uint64(id), HashStart: proto.Uint32(start), HashEnd: proto.Uint32(end),
		State: state.Enum(),
	}
}

func TestRouterMatchesJavaVectors(t *testing.T) {
	four := testLayout(false,
		testSegment(1, 0x0000, 0x3fff), testSegment(2, 0x4000, 0x7fff),
		testSegment(3, 0x8000, 0xbfff), testSegment(4, 0xc000, 0xffff))
	legacy := testLayout(true,
		testSegment(0, 0x0000, 0x5554), testSegment(1, 0x5555, 0xaaa9), testSegment(2, 0xaaaa, 0xffff))

	for _, v := range loadRoutingVectors(t) {
		t.Run(v.Key, func(t *testing.T) {
			seg, bucket := internal.ScalableKeyHashes(v.Key)
			assert.Equal(t, v.SegmentHash, seg)
			assert.Equal(t, v.BucketHash, bucket)
			assert.Equal(t, v.Raw, internal.Murmur3_32Raw(v.Key))
			assert.Equal(t, v.Masked, internal.Murmur3_32Hash(v.Key))

			r := &segmentRouter{}
			id, err := r.route(v.Key, four)
			require.NoError(t, err)
			assert.Equal(t, int64(v.SegmentHash>>14)+1, id)

			id, err = r.route(v.Key, legacy)
			require.NoError(t, err)
			assert.Equal(t, v.Mod3, id)
		})
	}
}

func TestRouterKeylessRoundRobin(t *testing.T) {
	l := testLayout(false, testSegment(1, 0x0000, 0x5554), testSegment(2, 0x5555, 0xaaa9), testSegment(3, 0xaaaa, 0xffff))
	r := &segmentRouter{}
	var got []int64
	for i := 0; i < 6; i++ {
		id, err := r.route("", l)
		require.NoError(t, err)
		got = append(got, id)
	}
	assert.Equal(t, []int64{1, 2, 3, 1, 2, 3}, got)
}

func TestRouterNoCoveringSegment(t *testing.T) {
	// key-1 has segment hash 0x98B1, inside the gap 0x8000-0xBFFF.
	l := testLayout(false, testSegment(1, 0x0000, 0x7fff), testSegment(2, 0xc000, 0xffff))
	r := &segmentRouter{}
	_, err := r.route("key-1", l)
	assert.ErrorIs(t, err, errNoCoveringSegment)
}

func TestRouterNoActiveSegments(t *testing.T) {
	r := &segmentRouter{}
	_, err := r.route("", testLayout(false))
	assert.ErrorIs(t, err, errNoCoveringSegment)
	_, err = r.route("a", testLayout(false))
	assert.ErrorIs(t, err, errNoCoveringSegment)
}

func TestRouterLegacyMatchesSegmentID(t *testing.T) {
	// Ids deliberately out of hash order: routing must match by id, not position.
	shuffled := testLayout(true,
		testSegment(1, 0x0000, 0x5554), testSegment(0, 0x5555, 0xaaa9), testSegment(2, 0xaaaa, 0xffff))
	r := &segmentRouter{}
	for _, v := range loadRoutingVectors(t) {
		id, err := r.route(v.Key, shuffled)
		require.NoError(t, err)
		assert.Equal(t, v.Mod3, id, v.Key)
	}
}

func TestRouterLegacyMissingSegmentID(t *testing.T) {
	// Ids 1..3: a key whose partition is 0 has no segment.
	l := testLayout(true,
		testSegment(1, 0x0000, 0x5554), testSegment(2, 0x5555, 0xaaa9), testSegment(3, 0xaaaa, 0xffff))
	var key string
	for i := 0; ; i++ {
		key = fmt.Sprintf("k%d", i)
		if internal.Murmur3_32Hash(key)%3 == 0 {
			break
		}
	}
	r := &segmentRouter{}
	_, err := r.route(key, l)
	assert.ErrorIs(t, err, errNoCoveringSegment)
}
