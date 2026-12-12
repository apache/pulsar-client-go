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
	"encoding/binary"
	"fmt"
	"iter"

	"github.com/apache/pulsar-client-go/pulsar"
)

// noSegment is the segment id carried by the earliest and latest sentinels.
const noSegment int64 = -1

// MessageID identifies a message on a scalable topic. It is opaque,
// comparable within a segment, and serializable with Bytes. The byte layout is
// byte-compatible with Java V5's MessageIdV5. The zero MessageID identifies no
// message: Compare sorts it before every other id, and String returns
// "MessageIdV5{}".
type MessageID struct {
	segmentID int64
	v4        pulsar.MessageID
	// positions is the per-segment position vector used for cumulative ack.
	positions map[int64]pulsar.MessageID
	// incarnations holds, for each entry of positions, the attach of the segment by the stream
	// consumer that delivered it, so that the position is never acknowledged on a later attach of
	// the segment. It is never serialized: an id restored from its bytes has none.
	incarnations map[int64]uint64
	// sequence numbers the message among those that the stream consumer that delivered it put into
	// its queue, from 1 in queue order, so that a cumulative acknowledgment covers exactly the
	// messages received before it on a shared segment. 0 means none. Like incarnations, it is never
	// serialized: an id restored from its bytes has none.
	sequence uint64
	// consumer identifies the stream consumer that delivered the message, among all of the
	// process's, so that incarnations and sequence, which every consumer numbers from 1, are
	// trusted only by the consumer that set them. 0 means none. Like incarnations, it is never
	// serialized: an id restored from its bytes has none.
	consumer uint64
	// parentTopic is set only by multi-topic consumers; nil otherwise.
	parentTopic *string
	// multiTopic is the cross-topic position vector of an id restored from its bytes; nil when
	// absent. The id of a message of a namespace stream consumer has topicIDs instead, from which
	// crossTopicVector derives the vector.
	multiTopic map[string]map[int64]pulsar.MessageID
	// topicIDs holds, on the id of a message of a namespace stream consumer, the id of the latest
	// message that each topic had put into the consumer's queue, as the consumer of the topic built
	// it, so that a cumulative acknowledgment acknowledges on each topic as that consumer's own id
	// does. The ids it points to are shared among the ids of the consumer's messages and never
	// change. It is never serialized: Bytes writes their position vectors as the cross-topic vector,
	// and an id restored from its bytes has multiTopic instead.
	topicIDs map[string]*MessageID
}

// EarliestMessageID returns the sentinel that positions at the start of a topic.
func EarliestMessageID() MessageID {
	return MessageID{segmentID: noSegment, v4: pulsar.EarliestMessageID()}
}

// LatestMessageID returns the sentinel that positions at the end of a topic.
func LatestMessageID() MessageID {
	return MessageID{segmentID: noSegment, v4: pulsar.LatestMessageID()}
}

func newMessageID(segmentID int64, v4 pulsar.MessageID) MessageID {
	return MessageID{segmentID: segmentID, v4: v4}
}

// newStreamMessageID returns the id of a message of a stream consumer, which carries the position
// vector positions for cumulative acknowledgment.
func newStreamMessageID(segmentID int64, v4 pulsar.MessageID, positions map[int64]pulsar.MessageID) MessageID {
	return MessageID{segmentID: segmentID, v4: v4, positions: positions}
}

// segment returns the id of the segment of the message.
func (id MessageID) segment() int64 { return id.segmentID }

// v4ID returns the id of the message in its segment, nil for the zero MessageID.
func (id MessageID) v4ID() pulsar.MessageID { return id.v4 }

// positionVector returns the positions that a cumulative acknowledgment of the id covers: the
// position vector, or, for an id that has none, the position of its own message in its segment.
// It is empty for the zero MessageID and the sentinels.
func (id MessageID) positionVector() map[int64]pulsar.MessageID {
	if len(id.positions) == 0 && id.v4 != nil && id.segmentID != noSegment {
		return map[int64]pulsar.MessageID{id.segmentID: id.v4}
	}
	return id.positions
}

// hasCrossTopicVector reports whether the id has a cross-topic vector, as the id of a message of a
// namespace stream consumer has, also once restored from its bytes.
func (id MessageID) hasCrossTopicVector() bool { return id.topicIDs != nil || id.multiTopic != nil }

// crossTopicVector returns the cross-topic vector of the id: for each topic, the positions that a
// cumulative acknowledgment covers on the topic. It is derived from topicIDs, if the id has them,
// and is multiTopic otherwise; nil when absent.
func (id MessageID) crossTopicVector() map[string]map[int64]pulsar.MessageID {
	if id.topicIDs == nil {
		return id.multiTopic
	}
	out := make(map[string]map[int64]pulsar.MessageID, len(id.topicIDs))
	for topic, tid := range id.topicIDs {
		out[topic] = tid.positionVector()
	}
	return out
}

// topicParts yields, for each topic of the cross-topic vector of the id, the id that acknowledges
// the part of the topic on the consumer of the topic: the id of the topic's latest message, as that
// consumer built it, or, for an id restored from its bytes, a restored id that holds the topic's
// position vector.
func (id MessageID) topicParts() iter.Seq2[string, MessageID] {
	return func(yield func(string, MessageID) bool) {
		if id.topicIDs != nil {
			for topic, tid := range id.topicIDs {
				if !yield(topic, *tid) {
					return
				}
			}
			return
		}
		for topic, vec := range id.multiTopic {
			if !yield(topic, newStreamMessageID(noSegment, nil, vec)) {
				return
			}
		}
	}
}

// Bytes serializes the id. Sections 4 and 5 are always written, as -1 when absent.
func (id MessageID) Bytes() []byte {
	v4 := id.v4
	if v4 == nil {
		v4 = pulsar.EarliestMessageID()
	}
	buf := make([]byte, 0, 64)
	buf = binary.BigEndian.AppendUint64(buf, uint64(id.segmentID))
	buf = appendBlock(buf, v4.Serialize())
	buf = appendSegmentVector(buf, id.positions)
	if id.parentTopic == nil {
		buf = binary.BigEndian.AppendUint32(buf, ^uint32(0))
	} else {
		buf = appendBlock(buf, []byte(*id.parentTopic))
	}
	if multiTopic := id.crossTopicVector(); multiTopic == nil {
		buf = binary.BigEndian.AppendUint32(buf, ^uint32(0))
	} else {
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(multiTopic)))
		for topic, vec := range multiTopic {
			buf = appendBlock(buf, []byte(topic))
			buf = appendSegmentVector(buf, vec)
		}
	}
	return buf
}

func appendBlock(buf, b []byte) []byte {
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
	return append(buf, b...)
}

func appendSegmentVector(buf []byte, vec map[int64]pulsar.MessageID) []byte {
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(vec)))
	for seg, mid := range vec {
		buf = binary.BigEndian.AppendUint64(buf, uint64(seg))
		buf = appendBlock(buf, mid.Serialize())
	}
	return buf
}

// ParseMessageID decodes bytes produced by Bytes or by Java V5's
// MessageIdV5.toByteArray. Malformed input yields ErrInvalidConfiguration.
func ParseMessageID(b []byte) (MessageID, error) {
	if len(b) < 12 {
		return MessageID{}, malformedID("too short", nil)
	}
	r := idReader{b: b}
	return r.readID()
}

func malformedID(msg string, cause error) error {
	return malformed("MessageID", msg, cause)
}

func malformed(label, msg string, cause error) error {
	return newError(CategoryInvalidConfiguration, "invalid "+label+" data: "+msg, cause)
}

type idReader struct {
	b []byte
	// label names what is being read in errors; empty means MessageID.
	label string
}

// fail returns the error for malformed data.
func (r *idReader) fail(msg string, cause error) error {
	if r.label == "" {
		return malformedID(msg, cause)
	}
	return malformed(r.label, msg, cause)
}

func (r *idReader) remaining() int { return len(r.b) }

func (r *idReader) i64() (int64, error) {
	if len(r.b) < 8 {
		return 0, r.fail("truncated", nil)
	}
	v := int64(binary.BigEndian.Uint64(r.b))
	r.b = r.b[8:]
	return v, nil
}

func (r *idReader) i32() (int32, error) {
	if len(r.b) < 4 {
		return 0, r.fail("truncated", nil)
	}
	v := int32(binary.BigEndian.Uint32(r.b))
	r.b = r.b[4:]
	return v, nil
}

// block reads a 4-byte length followed by that many bytes.
func (r *idReader) block(what string) ([]byte, error) {
	n, err := r.i32()
	if err != nil {
		return nil, err
	}
	return r.take(n, what)
}

func (r *idReader) take(n int32, what string) ([]byte, error) {
	if n < 0 || int(n) > len(r.b) {
		return nil, r.fail("bad "+what+" length", nil)
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out, nil
}

func (r *idReader) v4ID(what string) (pulsar.MessageID, error) {
	raw, err := r.block(what)
	if err != nil {
		return nil, err
	}
	mid, err := pulsar.DeserializeMessageID(raw)
	if err != nil {
		return nil, r.fail("bad "+what, err)
	}
	return mid, nil
}

func (r *idReader) segmentVector() (map[int64]pulsar.MessageID, error) {
	count, err := r.i32()
	if err != nil {
		return nil, err
	}
	if count < 0 {
		return nil, r.fail("bad segment count", nil)
	}
	out := make(map[int64]pulsar.MessageID)
	for i := int32(0); i < count; i++ {
		seg, err := r.i64()
		if err != nil {
			return nil, err
		}
		mid, err := r.v4ID("inner id")
		if err != nil {
			return nil, err
		}
		out[seg] = mid
	}
	return out, nil
}

// parentTopic reads section 4; nil means absent.
func (r *idReader) parentTopic() (*string, error) {
	n, err := r.i32()
	if err != nil {
		return nil, err
	}
	if n < -1 {
		return nil, r.fail("bad parent-topic length", nil)
	}
	if n == -1 {
		return nil, nil
	}
	raw, err := r.take(n, "parent-topic")
	if err != nil {
		return nil, err
	}
	s := string(raw)
	return &s, nil
}

// multiTopicVector reads section 5; nil means absent.
func (r *idReader) multiTopicVector() (map[string]map[int64]pulsar.MessageID, error) {
	n, err := r.i32()
	if err != nil {
		return nil, err
	}
	if n < -1 {
		return nil, r.fail("bad topic count", nil)
	}
	if n == -1 {
		return nil, nil
	}
	out := make(map[string]map[int64]pulsar.MessageID)
	for i := int32(0); i < n; i++ {
		raw, err := r.block("topic")
		if err != nil {
			return nil, err
		}
		vec, err := r.segmentVector()
		if err != nil {
			return nil, err
		}
		out[string(raw)] = vec
	}
	return out, nil
}

func (r *idReader) readID() (MessageID, error) {
	var id MessageID
	var err error
	if id.segmentID, err = r.i64(); err != nil {
		return MessageID{}, err
	}
	if id.v4, err = r.v4ID("v4 id"); err != nil {
		return MessageID{}, err
	}
	// Sections 3 to 5 are optional when reading; missing ones count as absent.
	if r.remaining() > 0 {
		if id.positions, err = r.segmentVector(); err != nil {
			return MessageID{}, err
		}
	}
	if r.remaining() > 0 {
		if id.parentTopic, err = r.parentTopic(); err != nil {
			return MessageID{}, err
		}
	}
	if r.remaining() > 0 {
		if id.multiTopic, err = r.multiTopicVector(); err != nil {
			return MessageID{}, err
		}
	}
	return id, nil
}

// Compare orders by segment id, then by ledger, entry and batch index. Within
// one segment this matches publish order. The zero MessageID sorts before every
// other id, and two zero ids compare equal.
func (id MessageID) Compare(o MessageID) int {
	if id.v4 != nil && o.v4 != nil {
		if c := cmp.Compare(id.segmentID, o.segmentID); c != 0 {
			return c
		}
	}
	return compareV4(id.v4, o.v4)
}

// compareV4 orders the v4 ids of two messages of one segment by ledger, entry and batch index,
// which is publish order. nil sorts before every id, and two nil ids compare equal.
func compareV4(a, b pulsar.MessageID) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	if c := cmp.Compare(a.LedgerID(), b.LedgerID()); c != 0 {
		return c
	}
	if c := cmp.Compare(a.EntryID(), b.EntryID()); c != 0 {
		return c
	}
	return cmp.Compare(a.BatchIdx(), b.BatchIdx())
}

// String returns MessageIdV5{segment=<id>, id=<v4 id>, positions=<n>}, as Java
// does, or MessageIdV5{} for the zero MessageID.
func (id MessageID) String() string {
	if id.v4 == nil {
		return "MessageIdV5{}"
	}
	return fmt.Sprintf("MessageIdV5{segment=%d, id=%v, positions=%d}", id.segmentID, id.v4, len(id.positions))
}
