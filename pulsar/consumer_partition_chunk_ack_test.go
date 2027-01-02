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
	"fmt"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newChunkAckTestConsumer returns a partitionConsumer with no broker behind it.
// Acks sent with a response arrive on eventsCh as *ackListRequest values, which
// the test completes itself; acks without a response go to grouped.
func newChunkAckTestConsumer() (*partitionConsumer, *[]MessageID) {
	grouped := &[]MessageID{}
	pc := &partitionConsumer{
		eventsCh: make(chan interface{}, 10),
		closeCh:  make(chan struct{}),
		options:  &partitionConsumerOpts{},
		metrics:  newTestMetrics(),
		log:      log.DefaultNopLogger(),
	}
	pc.setConsumerState(consumerReady)
	pc.unAckChunksTracker = newUnAckChunksTracker(pc)
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { *grouped = append(*grouped, id) },
		func(id MessageID) {}, nil)
	return pc, grouped
}

func addTestChunkedMessage(pc *partitionConsumer) *chunkMessageID {
	first := &messageID{ledgerID: 1, entryID: 1, batchIdx: -1}
	second := &messageID{ledgerID: 1, entryID: 2, batchIdx: -1}
	cmid := newChunkMessageID(first, second)
	pc.unAckChunksTracker.add(cmid, []*messageID{first, second})
	return cmid
}

func nextAckListRequest(t *testing.T, eventsCh chan interface{}) *ackListRequest {
	t.Helper()
	select {
	case ev := <-eventsCh:
		req, ok := ev.(*ackListRequest)
		if !ok {
			t.Fatalf("expected an ack list request, got %T", ev)
		}
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("chunked ack was not sent to the broker")
		return nil
	}
}

func ackListEntries(req *ackListRequest) []string {
	entries := make([]string, 0, len(req.msgIDs))
	for _, id := range req.msgIDs {
		entries = append(entries, fmt.Sprintf("%d:%d", id.GetLedgerId(), id.GetEntryId()))
	}
	return entries
}

// TestChunkedMessageAckWithResponse verifies that acknowledging a chunked
// message with AckWithResponse sends every chunk ID in one CommandAck with a
// request ID, waits for the broker's answer once, keeps the chunk tracker entry
// until that answer succeeds, and returns the broker's error on failure. A
// plain ack still goes through the grouping tracker without waiting.
func TestChunkedMessageAckWithResponse(t *testing.T) {
	t.Run("sends one command with every chunk ID and waits for the broker", func(t *testing.T) {
		pc, grouped := newChunkAckTestConsumer()
		cmid := addTestChunkedMessage(pc)

		brokerErr := errors.New("ack refused by broker")
		done := make(chan error, 1)
		go func() { done <- pc.AckIDWithResponse(cmid) }()

		req := nextAckListRequest(t, pc.eventsCh)
		assert.ElementsMatch(t, []string{"1:1", "1:2"}, ackListEntries(req))
		assert.NotNil(t, req.errCh, "the ack must wait for the broker with a request ID")
		assert.Empty(t, pc.eventsCh, "every chunk ID must go in the same CommandAck")
		assert.Len(t, pc.unAckChunksTracker.get(cmid), 2, "the tracker entry stays until the broker answers")

		select {
		case err := <-done:
			t.Fatalf("AckIDWithResponse returned %v before the broker answered", err)
		case <-time.After(50 * time.Millisecond):
		}

		req.errCh <- brokerErr

		select {
		case err := <-done:
			var ackErr AckError
			require.ErrorAs(t, err, &ackErr)
			assert.ErrorIs(t, ackErr[cmid], brokerErr)
		case <-time.After(2 * time.Second):
			t.Fatal("AckIDWithResponse did not return after the broker answered")
		}
		assert.Len(t, pc.unAckChunksTracker.get(cmid), 2, "a failed ack keeps the tracker entry")
		assert.Empty(t, *grouped, "ack with response must not use the grouping tracker")
	})

	t.Run("clears the tracker on success", func(t *testing.T) {
		pc, grouped := newChunkAckTestConsumer()
		cmid := addTestChunkedMessage(pc)

		done := make(chan error, 1)
		go func() { done <- pc.AckIDWithResponse(cmid) }()

		req := nextAckListRequest(t, pc.eventsCh)
		assert.ElementsMatch(t, []string{"1:1", "1:2"}, ackListEntries(req))
		assert.NotNil(t, req.errCh)
		req.errCh <- nil

		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("AckIDWithResponse did not return after the broker answered")
		}
		assert.Empty(t, pc.unAckChunksTracker.get(cmid))
		assert.Empty(t, *grouped)
	})

	t.Run("plain ack does not wait for the broker", func(t *testing.T) {
		pc, grouped := newChunkAckTestConsumer()
		cmid := addTestChunkedMessage(pc)

		assert.NoError(t, pc.AckID(cmid))
		assert.Len(t, *grouped, 2)
		assert.Empty(t, pc.eventsCh)
	})
}
