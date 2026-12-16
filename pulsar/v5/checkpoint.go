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
	"encoding/binary"
	"math"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

type checkpointKind uint8

const (
	// checkpointLatest is the zero value, so the zero Checkpoint is the latest one.
	checkpointLatest checkpointKind = iota
	checkpointEarliest
	checkpointPositions
)

// Wire type markers, as in Java V5's CheckpointV5.
const (
	checkpointTypeRegular  byte = 0
	checkpointTypeEarliest byte = 1
	checkpointTypeLatest   byte = 2
)

// Checkpoint is a position in a scalable topic across all of its segments, which a checkpoint
// consumer can start from. It is serializable with Bytes in a layout that is byte-compatible with
// Java V5's CheckpointV5. The zero Checkpoint is the latest one.
type Checkpoint struct {
	kind checkpointKind
	// positions maps each segment to its position, which is never nil; it is set only for
	// checkpointPositions and is never mutated.
	positions map[int64]pulsar.MessageID
}

// EarliestCheckpoint returns the checkpoint at the start of every segment of a topic.
func EarliestCheckpoint() Checkpoint { return Checkpoint{kind: checkpointEarliest} }

// LatestCheckpoint returns the checkpoint at the end of every segment of a topic.
func LatestCheckpoint() Checkpoint { return Checkpoint{} }

// newCheckpoint returns a checkpoint of the given per-segment positions, which it copies, without
// the nil ones: the positions of a checkpoint are never nil. A segment that it has no position for
// starts at the earliest message.
func newCheckpoint(positions map[int64]pulsar.MessageID) Checkpoint {
	cp := make(map[int64]pulsar.MessageID, len(positions))
	for seg, id := range positions {
		if id != nil {
			cp[seg] = id
		}
	}
	return Checkpoint{kind: checkpointPositions, positions: cp}
}

// latestOf returns the checkpoint at the end of each of the given segments. Unlike
// LatestCheckpoint, it has no position for any other segment.
func latestOf(segmentIDs []int64) Checkpoint {
	positions := make(map[int64]pulsar.MessageID, len(segmentIDs))
	for _, seg := range segmentIDs {
		positions[seg] = pulsar.LatestMessageID()
	}
	return Checkpoint{kind: checkpointPositions, positions: positions}
}

// startFor returns the position at which to start reading the segment; it is never nil.
func (c Checkpoint) startFor(segmentID int64) pulsar.MessageID {
	switch c.kind {
	case checkpointLatest:
		return pulsar.LatestMessageID()
	case checkpointEarliest:
		return pulsar.EarliestMessageID()
	}
	if id, ok := c.positions[segmentID]; ok && id != nil {
		return id
	}
	return pulsar.EarliestMessageID()
}

// isLatestID reports whether id is the v4 latest message id.
func isLatestID(id pulsar.MessageID) bool {
	return id != nil && id.LedgerID() == math.MaxInt64 && id.EntryID() == math.MaxInt64
}

// Bytes serializes the checkpoint. The entries of a position checkpoint are sorted by segment id.
func (c Checkpoint) Bytes() []byte {
	switch c.kind {
	case checkpointEarliest:
		return []byte{checkpointTypeEarliest}
	case checkpointLatest:
		return []byte{checkpointTypeLatest}
	}
	segs := make([]int64, 0, len(c.positions))
	for seg := range c.positions {
		segs = append(segs, seg)
	}
	slices.Sort(segs)
	buf := make([]byte, 0, 5+len(segs)*32)
	buf = append(buf, checkpointTypeRegular)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(segs)))
	for _, seg := range segs {
		buf = binary.BigEndian.AppendUint64(buf, uint64(seg))
		buf = appendBlock(buf, c.positions[seg].Serialize())
	}
	return buf
}

// ParseCheckpoint decodes bytes produced by Bytes or by Java V5's Checkpoint.toByteArray. Malformed
// input yields ErrInvalidConfiguration.
func ParseCheckpoint(b []byte) (Checkpoint, error) {
	r := idReader{b: b, label: "Checkpoint"}
	if r.remaining() < 1 {
		return Checkpoint{}, r.fail("empty", nil)
	}
	kind := r.b[0]
	r.b = r.b[1:]
	switch kind {
	case checkpointTypeEarliest:
		return EarliestCheckpoint(), nil
	case checkpointTypeLatest:
		return LatestCheckpoint(), nil
	case checkpointTypeRegular:
		return r.readPositions()
	}
	return Checkpoint{}, r.fail("unknown type "+strconv.Itoa(int(kind)), nil)
}

func (r *idReader) readPositions() (Checkpoint, error) {
	count, err := r.i32()
	if err != nil {
		return Checkpoint{}, err
	}
	if count < 0 {
		return Checkpoint{}, r.fail("bad entry count", nil)
	}
	// The count is not trusted to size the map: it grows as entries are read.
	positions := make(map[int64]pulsar.MessageID)
	for i := int32(0); i < count; i++ {
		seg, err := r.i64()
		if err != nil {
			return Checkpoint{}, err
		}
		raw, err := r.block("message id")
		if err != nil {
			return Checkpoint{}, err
		}
		id, err := decodeCheckpointID(raw)
		if err != nil {
			return Checkpoint{}, r.fail("bad message id", err)
		}
		positions[seg] = id
	}
	return Checkpoint{kind: checkpointPositions, positions: positions}, nil
}

// decodeCheckpointID preserves the first chunk id that pulsar.DeserializeMessageID discards.
func decodeCheckpointID(raw []byte) (pulsar.MessageID, error) {
	var id pb.MessageIdData
	if err := proto.Unmarshal(raw, &id); err != nil {
		return nil, err
	}
	return v5bridge.CheckpointMessageID(&id).(pulsar.MessageID), nil
}
