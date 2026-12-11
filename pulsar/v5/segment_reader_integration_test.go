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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
)

// sealedParent creates a pinned 1-segment topic, publishes 5 keyed strings to it, and splits the
// segment. It returns the topic, the sealed parent and the values sent.
func sealedParent(t *testing.T, c *Client) (string, readerSegment, []string) {
	t.Helper()
	topic := newTopicName(t, "segment-reader")
	createScalableTopic(t, topic, 1)
	pinSegments(t, c, topic)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p, err := NewProducer(ctx, c, StringSchema(), ProducerOptions{Topic: topic})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	values := produceKeyed(t, p, 1, 5)

	md := scalableMetadata(t, topic)
	require.Len(t, md.active(), 1)
	parent := md.active()[0]
	splitSegment(t, topic, parent.SegmentID)
	return topic, readerSegment{id: parent.SegmentID, attachTopic: parent.topicName(t, topic)}, values
}

func nextString(t *testing.T, r segmentReader) pulsar.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	m, err := r.Next(ctx)
	require.NoError(t, err)
	return m
}

// hasNext returns what the probe of r reports, and fails the test if the probe fails. Call it on
// the test's goroutine, not in a condition of require.Eventually.
func hasNext(t *testing.T, r segmentReader) bool {
	t.Helper()
	has, err := r.HasNextOrErr()
	require.NoError(t, err)
	return has
}

func TestSegmentReaderReachesEndOfSealedSegment(t *testing.T) {
	c := newTestClient(t)
	topic, parent, values := sealedParent(t, c)
	cfg := readerConfig{name: "reader", schema: pulsar.NewStringSchema(nil)}

	r, err := openSegmentReader(c, cfg, parent, pulsar.EarliestMessageID())
	require.NoError(t, err)
	defer r.Close()
	for _, want := range values {
		assert.Equal(t, want, string(nextString(t, r).Payload()))
	}
	// The end first, then a probe that succeeds and reports no message left, as the consumer drains.
	require.Eventually(t, func() bool {
		if !r.ReachedEndOfTopic() {
			return false
		}
		has, err := r.HasNextOrErr()
		return err == nil && !has
	}, 10*time.Second, 100*time.Millisecond)

	children := scalableMetadata(t, topic).active()
	require.Len(t, children, 2)
	child := children[0]
	cr, err := openSegmentReader(c, cfg, readerSegment{id: child.SegmentID, attachTopic: child.topicName(t, topic)},
		pulsar.EarliestMessageID())
	require.NoError(t, err)
	assert.False(t, cr.ReachedEndOfTopic())
	assert.False(t, hasNext(t, cr))

	cr.Close()
	_, err = cr.HasNextOrErr()
	assert.ErrorIs(t, err, errSegmentReaderClosed, "the probe of a closed reader fails")
}

func TestLastMessageIDOf(t *testing.T) {
	c := newTestClient(t)
	_, parent, values := sealedParent(t, c)
	cfg := readerConfig{name: "reader", schema: pulsar.NewStringSchema(nil)}

	r, err := openSegmentReader(c, cfg, parent, pulsar.EarliestMessageID())
	require.NoError(t, err)
	var fifth pulsar.Message
	for range values {
		fifth = nextString(t, r)
	}
	r.Close()

	got, err := lastMessageIDOf(c, cfg, parent)
	require.NoError(t, err)
	assert.Equal(t, fifth.ID().LedgerID(), got.LedgerID())
	assert.Equal(t, fifth.ID().EntryID(), got.EntryID())
	assert.Equal(t, fifth.ID().BatchIdx(), got.BatchIdx())
}

func TestSegmentReaderOfMissingSegmentIsNotFound(t *testing.T) {
	c := newTestClient(t)
	topic := newTopicName(t, "segment-reader-missing")
	createScalableTopic(t, topic, 1)
	name, err := segmentTopicName(topic, 0, 0xffff, 999)
	require.NoError(t, err)

	cfg := readerConfig{name: "reader", schema: pulsar.NewStringSchema(nil)}
	r, err := openSegmentReader(c, cfg, readerSegment{id: 999, attachTopic: name}, pulsar.EarliestMessageID())
	if err == nil {
		r.Close()
	}
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrNotFound)
}
