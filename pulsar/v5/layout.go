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
	"fmt"
	"sort"
	"strings"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

const (
	topicScheme   = "topic://"
	segmentScheme = "segment://"
)

// segment is one hash-range slice of a scalable topic.
type segment struct {
	id                 int64
	hashStart, hashEnd uint16
	// attachTopic is the topic name producers and consumers attach to: the
	// segment:// name, or the wrapped persistent:// name for a legacy segment.
	attachTopic  string
	legacy       bool
	bucketSplits []uint32
	parents      []int64 // the segments that this one was split or merged from, as the DAG gives them
}

// segmentLayout is an immutable snapshot of a scalable topic's DAG.
type segmentLayout struct {
	epoch                           uint64
	topic                           string    // resolved topic:// name
	active                          []segment // sorted by hashStart
	sealed                          []segment // sorted by id
	controllerURL, controllerURLTLS string
}

// segmentTopicName returns the segment:// name of a segment of parent, which
// must be a topic:// name.
func segmentTopicName(parent string, start, end uint16, id int64) (string, error) {
	rest, ok := strings.CutPrefix(parent, topicScheme)
	if !ok {
		return "", newError(CategoryInvalidConfiguration,
			fmt.Sprintf("scalable topic name %q must use the topic:// scheme", parent), nil)
	}
	return fmt.Sprintf("%s%s/%04x-%04x-%d", segmentScheme, rest, start, end, id), nil
}

// newSegmentLayout builds a layout from dag, keeping ACTIVE and SEALED
// segments only.
func newSegmentLayout(topic string, dag *pb.ScalableTopicDAG) (*segmentLayout, error) {
	l := &segmentLayout{
		epoch:            dag.GetEpoch(),
		topic:            topic,
		controllerURL:    dag.GetControllerBrokerUrl(),
		controllerURLTLS: dag.GetControllerBrokerUrlTls(),
	}
	for _, p := range dag.GetSegments() {
		state := p.GetState()
		if state != pb.SegmentState_ACTIVE && state != pb.SegmentState_SEALED {
			continue
		}
		s := segment{
			id:           int64(p.GetSegmentId()),
			hashStart:    uint16(p.GetHashStart()),
			hashEnd:      uint16(p.GetHashEnd()),
			bucketSplits: p.GetEntryBucketSplits(),
		}
		for _, parent := range p.GetParentIds() {
			s.parents = append(s.parents, int64(parent))
		}
		if p.LegacyTopicName != nil {
			s.legacy = true
			s.attachTopic = p.GetLegacyTopicName()
		} else {
			name, err := segmentTopicName(topic, s.hashStart, s.hashEnd, s.id)
			if err != nil {
				return nil, err
			}
			s.attachTopic = name
		}
		if state == pb.SegmentState_ACTIVE {
			l.active = append(l.active, s)
		} else {
			l.sealed = append(l.sealed, s)
		}
	}
	sort.Slice(l.active, func(i, j int) bool {
		if l.active[i].hashStart != l.active[j].hashStart {
			return l.active[i].hashStart < l.active[j].hashStart
		}
		return l.active[i].id < l.active[j].id
	})
	sort.Slice(l.sealed, func(i, j int) bool { return l.sealed[i].id < l.sealed[j].id })
	return l, nil
}

// allLegacy reports whether every active segment wraps a legacy topic.
func (l *segmentLayout) allLegacy() bool {
	if len(l.active) == 0 {
		return false
	}
	for _, s := range l.active {
		if !s.legacy {
			return false
		}
	}
	return true
}

func (l *segmentLayout) activeByID(id int64) (segment, bool) {
	for _, s := range l.active {
		if s.id == id {
			return s, true
		}
	}
	return segment{}, false
}

// contains reports whether id is an active or sealed segment of the layout.
func (l *segmentLayout) contains(id int64) bool {
	if _, ok := l.activeByID(id); ok {
		return true
	}
	for _, s := range l.sealed {
		if s.id == id {
			return true
		}
	}
	return false
}
