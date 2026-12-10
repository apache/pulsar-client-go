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
	"cmp"
	"slices"
	"strings"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

// assignedSegment is a segment the controller assigned to a stream consumer.
type assignedSegment struct {
	id int64
	// attachTopic is the segment_topic: the segment:// name, or the persistent:// name a legacy
	// segment wraps.
	attachTopic string
	legacy      bool // attachTopic does not start with segment://
	// bucketRanges are the segment's entry-bucket boundaries as [start0, end0, start1, end1, ...],
	// the full list every consumer of the segment declares. Empty means the consumer owns the
	// segment alone.
	bucketRanges []int
}

// shared reports whether the segment is shared by entry bucket with other consumers, so the
// consumer attaches as a Key_Shared consumer instead of an Exclusive one.
func (s assignedSegment) shared() bool { return len(s.bucketRanges) > 0 }

// sameSubscription reports whether o is attached exactly as s is: same topic and same bucket
// boundaries. Such a segment is left alone when the assignment changes.
func (s assignedSegment) sameSubscription(o assignedSegment) bool {
	return s.attachTopic == o.attachTopic && slices.Equal(s.bucketRanges, o.bucketRanges)
}

// assignment is the set of segments the controller assigned to a stream consumer at a layout
// epoch.
type assignment struct {
	epoch    uint64
	segments []assignedSegment // sorted by id
}

func newAssignment(a *pb.ScalableConsumerAssignment) *assignment {
	out := &assignment{epoch: a.GetLayoutEpoch()}
	for _, p := range a.GetSegments() {
		s := assignedSegment{id: int64(p.GetSegmentId()), attachTopic: p.GetSegmentTopic()}
		s.legacy = !strings.HasPrefix(s.attachTopic, segmentScheme)
		for _, r := range p.GetBucketRanges() {
			s.bucketRanges = append(s.bucketRanges, int(r.GetStart()), int(r.GetEnd()))
		}
		out.segments = append(out.segments, s)
	}
	slices.SortFunc(out.segments, func(x, y assignedSegment) int { return cmp.Compare(x.id, y.id) })
	return out
}
