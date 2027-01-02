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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/bits-and-blooms/bitset"
)

type ackGroupingTracker interface {
	add(id MessageID)

	addCumulative(id MessageID)

	isDuplicate(id MessageID) bool

	flush()

	flushAndClean()

	reset()

	close()
}

func newAckGroupingTracker(options *AckGroupingOptions,
	ackIndividual func(id MessageID),
	ackCumulative func(id MessageID),
	ackList func(ids []*pb.MessageIdData)) ackGroupingTracker {
	if options == nil {
		options = &AckGroupingOptions{
			MaxSize: 1000,
			MaxTime: 100 * time.Millisecond,
		}
	}

	if options.MaxSize <= 1 {
		return &immediateAckGroupingTracker{
			ackIndividual: ackIndividual,
			ackCumulative: ackCumulative,
		}
	}

	t := &timedAckGroupingTracker{
		maxNumAcks:        int(options.MaxSize),
		ackCumulative:     ackCumulative,
		ackList:           ackList,
		pendingAcks:       make(map[position]*bitset.BitSet),
		lastCumulativeAck: EarliestMessageID(),
	}

	if options.MaxTime > 0 {
		t.ticker = time.NewTicker(options.MaxTime)
		t.exitCh = make(chan struct{})
		go func() {
			for {
				select {
				case <-t.exitCh:
					return
				case <-t.ticker.C:
					t.flush()
				}
			}
		}()
	}

	return t
}

type immediateAckGroupingTracker struct {
	ackIndividual func(id MessageID)
	ackCumulative func(id MessageID)
}

func (i *immediateAckGroupingTracker) add(id MessageID) {
	i.ackIndividual(id)
}

func (i *immediateAckGroupingTracker) addCumulative(id MessageID) {
	i.ackCumulative(id)
}

func (i *immediateAckGroupingTracker) isDuplicate(_ MessageID) bool {
	return false
}

func (i *immediateAckGroupingTracker) flush() {
}

func (i *immediateAckGroupingTracker) flushAndClean() {
}

func (i *immediateAckGroupingTracker) reset() {
}

func (i *immediateAckGroupingTracker) close() {
}

// nonPersistentAckGroupingTracker is a no-op tracker for non-persistent
// topics. Non-persistent messages all carry the placeholder MessageID
// (ledgerID=0, entryID=0), so grouping acks by MessageID would mark every
// message after the first acked one as a duplicate. Acknowledgments are
// meaningless there anyway — nothing is persisted — so this tracker
// discards them and never reports a duplicate, like the Java and C++
// clients' non-persistent trackers.
type nonPersistentAckGroupingTracker struct{}

func (*nonPersistentAckGroupingTracker) add(_ MessageID)              {}
func (*nonPersistentAckGroupingTracker) addCumulative(_ MessageID)    {}
func (*nonPersistentAckGroupingTracker) isDuplicate(_ MessageID) bool { return false }
func (*nonPersistentAckGroupingTracker) flush()                       {}
func (*nonPersistentAckGroupingTracker) flushAndClean()               {}
func (*nonPersistentAckGroupingTracker) reset()                       {}
func (*nonPersistentAckGroupingTracker) close()                       {}

func newNonPersistentAckGroupingTracker() ackGroupingTracker {
	return &nonPersistentAckGroupingTracker{}
}

func isNonPersistentTopic(topic string) bool {
	return strings.HasPrefix(topic, "non-persistent://")
}

type position struct {
	ledgerID uint64
	entryID  uint64
}

func newPosition(msgID MessageID) position {
	return position{ledgerID: uint64(msgID.LedgerID()), entryID: uint64(msgID.EntryID())}
}

type timedAckGroupingTracker struct {
	sync.RWMutex

	maxNumAcks    int
	ackCumulative func(id MessageID)
	ackList       func(ids []*pb.MessageIdData)
	ticker        *time.Ticker

	// Key is the pair of the ledger id and the entry id,
	// Value is the bit set that represents which messages are acknowledged if the entry stores a batch.
	// The bit 1 represents the message has not been acknowledged, i.e. the bits "111" represents all messages
	// in the batch whose batch size is 3 are not acknowledged.
	// After the 1st message (i.e. batch index is 0) is acknowledged, the bits will become "011".
	// Value is nil if the entry represents a single message.
	pendingAcks map[position]*bitset.BitSet

	lastCumulativeAck     MessageID
	cumulativeAckRequired int32

	exitCh    chan struct{}
	closeOnce sync.Once
}

func (t *timedAckGroupingTracker) add(id MessageID) {
	if acks := t.tryAddIndividual(id); acks != nil {
		t.flushIndividual(acks)
	}
}

func addMsgIDToPendingAcks(pendingAcks map[position]*bitset.BitSet, id MessageID) {
	key := newPosition(id)
	batchIdx := id.BatchIdx()
	batchSize := id.BatchSize()

	if batchIdx >= 0 && batchSize > 0 {
		bs, found := pendingAcks[key]
		if !found {
			bs = bitset.New(uint(batchSize))
			for i := uint(0); i < uint(batchSize); i++ {
				bs.Set(i)
			}
			pendingAcks[key] = bs
		}
		if bs != nil {
			bs.Clear(uint(batchIdx))
		}
	} else {
		pendingAcks[key] = nil
	}
}

func (t *timedAckGroupingTracker) tryAddIndividual(id MessageID) map[position]*bitset.BitSet {
	t.Lock()
	defer t.Unlock()

	addMsgIDToPendingAcks(t.pendingAcks, id)
	if len(t.pendingAcks) >= t.maxNumAcks {
		pendingAcks := t.pendingAcks
		t.pendingAcks = make(map[position]*bitset.BitSet)
		return pendingAcks
	}
	return nil
}

func (t *timedAckGroupingTracker) addCumulative(id MessageID) {
	if t.tryUpdateCumulative(id) && t.ticker == nil {
		t.ackCumulative(id)
	}
}

func (t *timedAckGroupingTracker) tryUpdateCumulative(id MessageID) bool {
	t.Lock()
	defer t.Unlock()
	if messageIDCompare(t.lastCumulativeAck, id) < 0 {
		t.lastCumulativeAck = id
		atomic.StoreInt32(&t.cumulativeAckRequired, 1)
		return true
	}
	return false
}

func (t *timedAckGroupingTracker) isDuplicate(id MessageID) bool {
	t.RLock()
	defer t.RUnlock()
	if messageIDCompare(t.lastCumulativeAck, id) >= 0 {
		return true
	}
	key := newPosition(id)
	if bs, found := t.pendingAcks[key]; found {
		if bs == nil {
			return true
		}
		if !bs.Test(uint(id.BatchIdx())) {
			return true
		}
	}
	return false
}

func (t *timedAckGroupingTracker) flush() {
	if acks := t.clearPendingAcks(); len(acks) > 0 {
		t.flushIndividual(acks)
	}
	if id, ok := t.takeCumulativeAck(false); ok {
		t.ackCumulative(id)
	}
}

func (t *timedAckGroupingTracker) flushAndClean() {
	if acks := t.clearPendingAcks(); len(acks) > 0 {
		t.flushIndividual(acks)
	}
	if id, ok := t.takeCumulativeAck(true); ok {
		t.ackCumulative(id)
	}
}

// reset forgets the cumulative ack position, the pending cumulative ack flag
// and the pending individual acks without sending anything. requestSeek and
// internalSeekByTime call it once the broker has confirmed a seek: an ack made
// while the seek was in flight is accepted against the position flushAndClean
// reset before the request, and sending it after the seek would move the
// cursor past the new position for later consumers.
//
// It must not send anything: flushAndClean sends on the consumer's events
// channel, which only the events loop drains, and the seek success path runs
// on that loop, so calling it there can deadlock.
func (t *timedAckGroupingTracker) reset() {
	t.Lock()
	defer t.Unlock()
	t.lastCumulativeAck = EarliestMessageID()
	atomic.StoreInt32(&t.cumulativeAckRequired, 0)
	t.pendingAcks = make(map[position]*bitset.BitSet)
}

// takeCumulativeAck returns the cumulative ack waiting to be sent, if any, and
// clears the flag. With reset set it also forgets the cumulative ack position,
// whether or not one is waiting: after a seek (or close) the broker delivers
// the messages again from a new position, so isDuplicate must not report them
// as duplicates of the acks sent before it. Reading the position and the flag
// under the same lock keeps a concurrent flush from sending the reset value.
// Caller must not hold t's lock.
func (t *timedAckGroupingTracker) takeCumulativeAck(reset bool) (MessageID, bool) {
	t.Lock()
	defer t.Unlock()
	required := atomic.SwapInt32(&t.cumulativeAckRequired, 0) == 1
	id := t.lastCumulativeAck
	if reset {
		t.lastCumulativeAck = EarliestMessageID()
	}
	return id, required
}

func (t *timedAckGroupingTracker) clearPendingAcks() map[position]*bitset.BitSet {
	t.Lock()
	defer t.Unlock()
	pendingAcks := t.pendingAcks
	t.pendingAcks = make(map[position]*bitset.BitSet)
	return pendingAcks
}

// close is idempotent: Close() and Unsubscribe() can reach it concurrently.
func (t *timedAckGroupingTracker) close() {
	t.closeOnce.Do(func() {
		if t.ticker != nil {
			t.ticker.Stop()
		}
		t.flushAndClean()
		if t.exitCh != nil {
			close(t.exitCh)
		}
	})
}

func toMsgIDDataList(pendingAcks map[position]*bitset.BitSet) []*pb.MessageIdData {
	msgIDs := make([]*pb.MessageIdData, 0, len(pendingAcks))
	for k, v := range pendingAcks {
		msgID := &pb.MessageIdData{LedgerId: &k.ledgerID, EntryId: &k.entryID}
		if v != nil && !v.None() {
			bytes := v.Bytes()
			msgID.AckSet = make([]int64, len(bytes))
			for i := 0; i < len(bytes); i++ {
				msgID.AckSet[i] = int64(bytes[i])
			}
		}
		msgIDs = append(msgIDs, msgID)
	}
	return msgIDs
}

func (t *timedAckGroupingTracker) flushIndividual(pendingAcks map[position]*bitset.BitSet) {
	t.ackList(toMsgIDDataList(pendingAcks))
}
