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
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/assert"
)

// newChunkAckTestConsumer returns a partitionConsumer with no broker behind it.
// Acks sent with a response arrive on eventsCh as *ackRequest values, which the
// test completes itself; acks without a response go to grouped.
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

func nextAckRequest(t *testing.T, eventsCh chan interface{}) *ackRequest {
	t.Helper()
	select {
	case ev := <-eventsCh:
		req, ok := ev.(*ackRequest)
		if !ok {
			t.Fatalf("expected an ack request, got %T", ev)
		}
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("chunked ack was not sent to the broker")
		return nil
	}
}

// TestChunkedMessageAckWithResponse verifies that acknowledging a chunked
// message with AckWithResponse waits for the broker's answer to every chunk
// and returns its error, and that a plain ack still goes through the grouping
// tracker without waiting.
func TestChunkedMessageAckWithResponse(t *testing.T) {
	t.Run("waits for the broker and returns its error", func(t *testing.T) {
		pc, grouped := newChunkAckTestConsumer()
		cmid := addTestChunkedMessage(pc)

		brokerErr := errors.New("ack refused by broker")
		done := make(chan error, 1)
		go func() { done <- pc.AckIDWithResponse(cmid) }()

		// The first chunk is acknowledged on its own and the call waits for it.
		ev := nextAckRequest(t, pc.eventsCh)
		assert.Equal(t, int64(1), ev.msgID.ledgerID)
		assert.Equal(t, int64(1), ev.msgID.entryID)
		select {
		case err := <-done:
			t.Fatalf("AckIDWithResponse returned %v before the broker answered the first chunk", err)
		case <-time.After(50 * time.Millisecond):
		}
		close(ev.doneCh)

		// The broker's error on the second chunk is returned to the caller.
		ev = nextAckRequest(t, pc.eventsCh)
		assert.Equal(t, int64(2), ev.msgID.entryID)
		ev.err = brokerErr
		close(ev.doneCh)

		select {
		case err := <-done:
			assert.ErrorIs(t, err, brokerErr)
		case <-time.After(2 * time.Second):
			t.Fatal("AckIDWithResponse did not return after the broker answered")
		}
		assert.Empty(t, *grouped, "ack with response must not use the grouping tracker")
	})

	t.Run("acks every chunk and clears the tracker on success", func(t *testing.T) {
		pc, grouped := newChunkAckTestConsumer()
		cmid := addTestChunkedMessage(pc)

		done := make(chan error, 1)
		go func() { done <- pc.AckIDWithResponse(cmid) }()

		for _, entryID := range []int64{1, 2} {
			ev := nextAckRequest(t, pc.eventsCh)
			assert.Equal(t, entryID, ev.msgID.entryID)
			close(ev.doneCh)
		}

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
