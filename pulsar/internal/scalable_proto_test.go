//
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

package internal

import (
	"testing"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"
)

func TestScalableTopicProtocolNumbers(t *testing.T) {
	assert.Equal(t, int32(70), int32(pb.BaseCommand_SCALABLE_TOPIC_LOOKUP))
	assert.Equal(t, int32(71), int32(pb.BaseCommand_SCALABLE_TOPIC_UPDATE))
	assert.Equal(t, int32(72), int32(pb.BaseCommand_SCALABLE_TOPIC_CLOSE))
	assert.Equal(t, int32(82), int32(pb.BaseCommand_SCALABLE_TOPIC_UNSUBSCRIBE))
	assert.True(t, (&pb.FeatureFlags{SupportsScalableTopics: proto.Bool(true)}).GetSupportsScalableTopics())
	assert.Equal(t, uint32(7), (&pb.MessageMetadata{EntryHashMin: proto.Uint32(7)}).GetEntryHashMin())
}

func TestBaseCommandScalableTopicSession(t *testing.T) {
	lookup := &pb.CommandScalableTopicLookup{SessionId: proto.Uint64(1), Topic: proto.String("topic://t/n/x")}
	cmd := baseCommand(pb.BaseCommand_SCALABLE_TOPIC_LOOKUP, lookup)
	assert.Equal(t, pb.BaseCommand_SCALABLE_TOPIC_LOOKUP, cmd.GetType())
	assert.Same(t, lookup, cmd.GetScalableTopicLookup())

	closeSession := &pb.CommandScalableTopicClose{SessionId: proto.Uint64(1)}
	cmd = baseCommand(pb.BaseCommand_SCALABLE_TOPIC_CLOSE, closeSession)
	assert.Equal(t, pb.BaseCommand_SCALABLE_TOPIC_CLOSE, cmd.GetType())
	assert.Same(t, closeSession, cmd.GetScalableTopicClose())
}

func TestBaseCommandWatchTcAssignments(t *testing.T) {
	watch := &pb.CommandWatchTcAssignments{WatchId: proto.Uint64(1)}
	cmd := baseCommand(pb.BaseCommand_WATCH_TC_ASSIGNMENTS, watch)
	assert.Equal(t, pb.BaseCommand_WATCH_TC_ASSIGNMENTS, cmd.GetType())
	assert.Same(t, watch, cmd.GetWatchTcAssignments())

	closeWatch := &pb.CommandWatchTcAssignmentsClose{WatchId: proto.Uint64(1)}
	cmd = baseCommand(pb.BaseCommand_WATCH_TC_ASSIGNMENTS_CLOSE, closeWatch)
	assert.Equal(t, pb.BaseCommand_WATCH_TC_ASSIGNMENTS_CLOSE, cmd.GetType())
	assert.Same(t, closeWatch, cmd.GetWatchTcAssignmentsClose())
}

func TestBaseCommandWatchScalableTopics(t *testing.T) {
	watch := &pb.CommandWatchScalableTopics{WatchId: proto.Uint64(1)}
	cmd := baseCommand(pb.BaseCommand_WATCH_SCALABLE_TOPICS, watch)
	assert.Equal(t, pb.BaseCommand_WATCH_SCALABLE_TOPICS, cmd.GetType())
	assert.Same(t, watch, cmd.GetWatchScalableTopics())

	closeWatch := &pb.CommandWatchScalableTopicsClose{WatchId: proto.Uint64(1)}
	cmd = baseCommand(pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE, closeWatch)
	assert.Equal(t, pb.BaseCommand_WATCH_SCALABLE_TOPICS_CLOSE, cmd.GetType())
	assert.Same(t, closeWatch, cmd.GetWatchScalableTopicsClose())
}
