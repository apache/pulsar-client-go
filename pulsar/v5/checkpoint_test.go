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
	"encoding/hex"
	"encoding/json"
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

func TestZeroCheckpointIsLatest(t *testing.T) {
	assert.Equal(t, []byte{2}, Checkpoint{}.Bytes())
	assert.Equal(t, Checkpoint{}, LatestCheckpoint())
	got, err := ParseCheckpoint([]byte{2})
	require.NoError(t, err)
	assert.Equal(t, Checkpoint{}, got)
}

func TestCheckpointSentinels(t *testing.T) {
	assert.Equal(t, []byte{1}, EarliestCheckpoint().Bytes())
	got, err := ParseCheckpoint([]byte{1})
	require.NoError(t, err)
	assert.Equal(t, EarliestCheckpoint(), got)

	earliest := EarliestCheckpoint().startFor(5)
	assert.Equal(t, pulsar.EarliestMessageID().LedgerID(), earliest.LedgerID())
	assert.Equal(t, pulsar.EarliestMessageID().EntryID(), earliest.EntryID())
	assert.False(t, isLatestID(earliest))
	assert.True(t, isLatestID(LatestCheckpoint().startFor(5)))
}

func TestCheckpointRoundTrip(t *testing.T) {
	cp := newCheckpoint(map[int64]pulsar.MessageID{
		3: pulsar.NewMessageID(10, 20, -1, 0),
		7: batchV4ID(t, 11, 5, 2, 4),
		9: pulsar.NewMessageID(12, -1, -1, 0),
	})
	got, err := ParseCheckpoint(cp.Bytes())
	require.NoError(t, err)
	for _, seg := range []int64{3, 7, 9} {
		want, have := cp.startFor(seg), got.startFor(seg)
		assert.Equal(t, want.LedgerID(), have.LedgerID(), "segment %d", seg)
		assert.Equal(t, want.EntryID(), have.EntryID(), "segment %d", seg)
		assert.Equal(t, want.BatchIdx(), have.BatchIdx(), "segment %d", seg)
		assert.Equal(t, want.BatchSize(), have.BatchSize(), "segment %d", seg)
		assert.Equal(t, want.PartitionIdx(), have.PartitionIdx(), "segment %d", seg)
	}
	assert.Equal(t, int32(4), got.startFor(7).BatchSize())
	assert.Equal(t, pulsar.EarliestMessageID().LedgerID(), got.startFor(42).LedgerID())
}

func TestCheckpointChunkedMessageID(t *testing.T) {
	raw, err := proto.Marshal(&pb.MessageIdData{
		LedgerId: proto.Uint64(41), EntryId: proto.Uint64(9),
		FirstChunkMessageId: &pb.MessageIdData{LedgerId: proto.Uint64(41), EntryId: proto.Uint64(7)},
	})
	require.NoError(t, err)
	cp, err := ParseCheckpoint(cat([]byte{0}, be32(1), be64(3), be32(int32(len(raw))), raw))
	require.NoError(t, err)

	check := func(t *testing.T, cp Checkpoint) {
		t.Helper()
		var id pb.MessageIdData
		require.NoError(t, proto.Unmarshal(cp.startFor(3).Serialize(), &id))
		assert.Equal(t, uint64(41), id.GetLedgerId())
		assert.Equal(t, uint64(9), id.GetEntryId())
		require.NotNil(t, id.GetFirstChunkMessageId())
		assert.Equal(t, uint64(41), id.GetFirstChunkMessageId().GetLedgerId())
		assert.Equal(t, uint64(7), id.GetFirstChunkMessageId().GetEntryId())
	}
	check(t, cp)

	cc := startTestCheckpointConsumer(t, newFakeSegmentReaders(), cp, 3)
	snapshot := cc.Checkpoint()
	assert.NotSame(t, cp.startFor(3), snapshot.startFor(3))
	restored, err := ParseCheckpoint(snapshot.Bytes())
	require.NoError(t, err)
	check(t, restored)
}

func TestCheckpointBytesSortsEntries(t *testing.T) {
	id := pulsar.NewMessageID(1, 2, -1, 0)
	b := newCheckpoint(map[int64]pulsar.MessageID{9: id, 3: id, 7: id}).Bytes()
	require.Equal(t, byte(0), b[0])
	assert.Equal(t, be32(3), b[1:5])
	entry := 8 + 4 + len(id.Serialize())
	require.Len(t, b, 5+3*entry)
	for i, seg := range []int64{3, 7, 9} {
		off := 5 + i*entry
		assert.Equal(t, be64(seg), b[off:off+8], "entry %d", i)
	}
}

func TestEmptyCheckpointIsNotEarliest(t *testing.T) {
	cp := newCheckpoint(nil)
	assert.Equal(t, []byte{0, 0, 0, 0, 0}, cp.Bytes())
	got, err := ParseCheckpoint(cp.Bytes())
	require.NoError(t, err)
	assert.Equal(t, cp.Bytes(), got.Bytes())
	assert.Equal(t, EarliestCheckpoint().startFor(1).LedgerID(), got.startFor(1).LedgerID())
	assert.False(t, isLatestID(got.startFor(1)))
}

func TestLatestOf(t *testing.T) {
	cp := latestOf([]int64{2, 1})
	assert.True(t, isLatestID(cp.startFor(1)))
	assert.True(t, isLatestID(cp.startFor(2)))
	assert.False(t, isLatestID(cp.startFor(3)))
}

func TestNewCheckpointCopiesPositions(t *testing.T) {
	m := map[int64]pulsar.MessageID{1: pulsar.NewMessageID(1, 2, -1, 0)}
	cp := newCheckpoint(m)
	m[2] = pulsar.NewMessageID(3, 4, -1, 0)
	assert.Equal(t, newCheckpoint(map[int64]pulsar.MessageID{1: pulsar.NewMessageID(1, 2, -1, 0)}).Bytes(), cp.Bytes())
}

func TestCheckpointWithoutNilPositions(t *testing.T) {
	id := pulsar.NewMessageID(1, 2, -1, 0)
	cp := newCheckpoint(map[int64]pulsar.MessageID{1: id, 2: nil})
	assert.Equal(t, map[int64]pulsar.MessageID{1: id}, cp.positions)
	assert.Equal(t, newCheckpoint(map[int64]pulsar.MessageID{1: id}).Bytes(), cp.Bytes(), "Bytes does not panic")
	assert.Equal(t, EarliestCheckpoint().startFor(2), cp.startFor(2))
}

// malformedCheckpoints are inputs that Java rejects too, by name.
func malformedCheckpoints() map[string][]byte {
	v4b := pulsar.NewMessageID(10, 20, -1, 0).Serialize()
	return map[string][]byte{
		"nil":                nil,
		"empty":              {},
		"unknown type":       {9},
		"no count":           {0},
		"truncated count":    {0, 0, 0, 0},
		"count without data": {0, 0, 0, 0, 1},
		"negative count":     {0, 0xff, 0xff, 0xff, 0xff},
		"huge count":         {0, 0x7f, 0xff, 0xff, 0xff},
		"truncated entry id": cat([]byte{0}, be32(1), []byte{0, 0, 0}),
		"negative length":    cat([]byte{0}, be32(1), be64(3), be32(-1)),
		"length too large":   cat([]byte{0}, be32(1), be64(3), be32(100), v4b),
		"undecodable id":     cat([]byte{0}, be32(1), be64(3), be32(2), []byte{0xde, 0xad}),
	}
}

func TestParseCheckpointRejectsMalformed(t *testing.T) {
	for name, b := range malformedCheckpoints() {
		t.Run(name, func(t *testing.T) {
			_, err := ParseCheckpoint(b)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
			assert.Contains(t, err.Error(), "invalid Checkpoint data: ")
		})
	}
}

func TestParseCheckpointIsLenient(t *testing.T) {
	got, err := ParseCheckpoint([]byte{1, 0xaa})
	require.NoError(t, err)
	assert.Equal(t, EarliestCheckpoint(), got)

	cp := newCheckpoint(map[int64]pulsar.MessageID{3: pulsar.NewMessageID(10, 20, -1, 0)})
	got, err = ParseCheckpoint(append(cp.Bytes(), 0xaa))
	require.NoError(t, err)
	assert.Equal(t, cp.Bytes(), got.Bytes())

	first, second := pulsar.NewMessageID(1, 1, -1, 0), pulsar.NewMessageID(2, 2, -1, 0)
	dup := cat([]byte{0}, be32(2),
		be64(5), be32(int32(len(first.Serialize()))), first.Serialize(),
		be64(5), be32(int32(len(second.Serialize()))), second.Serialize())
	got, err = ParseCheckpoint(dup)
	require.NoError(t, err)
	assert.Equal(t, int64(2), got.startFor(5).LedgerID())
}

func FuzzParseCheckpoint(f *testing.F) {
	for _, b := range malformedCheckpoints() {
		f.Add(b)
	}
	for _, b := range goEncodedCheckpoints() {
		f.Add(b.Bytes())
	}
	vectors := loadCheckpointVectors(f)
	for _, j := range vectors.JavaEncoded {
		b, err := hex.DecodeString(j.Hex)
		require.NoError(f, err)
		f.Add(b)
	}
	for _, m := range vectors.Malformed {
		b, err := hex.DecodeString(m.Hex)
		require.NoError(f, err)
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		cp, err := ParseCheckpoint(b)
		if err != nil {
			return
		}
		again, err := ParseCheckpoint(cp.Bytes())
		require.NoError(t, err)
		assert.Equal(t, cp.Bytes(), again.Bytes())
	})
}

// checkpointVectors holds the Checkpoint codec fixtures that testdata/CheckpointVectors.java writes
// from Java V5's CheckpointV5.
type checkpointVectors struct {
	// JavaEncoded are checkpoints that Java encodes.
	JavaEncoded []struct {
		Name      string                `json:"name"`
		Hex       string                `json:"hex"`
		Kind      string                `json:"kind"`
		Positions map[string]v4IDVector `json:"positions"`
	} `json:"javaEncoded"`
	// GoEncoded are the bytes Bytes writes for the checkpoints of goEncodedCheckpoints, which Java
	// decoded.
	GoEncoded []struct {
		Name  string `json:"name"`
		Hex   string `json:"hex"`
		Equal bool   `json:"equal"`
	} `json:"goEncoded"`
	// Malformed are inputs that Java rejects.
	Malformed []struct {
		Name      string `json:"name"`
		Hex       string `json:"hex"`
		JavaError string `json:"javaError"`
	} `json:"malformed"`
}

func loadCheckpointVectors(t testing.TB) checkpointVectors {
	t.Helper()
	data, err := os.ReadFile("testdata/checkpoint_vectors.json")
	require.NoError(t, err)
	var v checkpointVectors
	require.NoError(t, json.Unmarshal(data, &v))
	require.NotEmpty(t, v.JavaEncoded)
	require.NotEmpty(t, v.GoEncoded)
	require.NotEmpty(t, v.Malformed)
	return v
}

// goEncodedCheckpoints are the checkpoints whose bytes CheckpointVectors.java decodes.
func goEncodedCheckpoints() map[string]Checkpoint {
	return map[string]Checkpoint{
		"earliest": EarliestCheckpoint(),
		"latest":   LatestCheckpoint(),
		"empty":    newCheckpoint(nil),
		"single":   newCheckpoint(map[int64]pulsar.MessageID{3: pulsar.NewMessageID(10, 20, -1, 0)}),
		"batched":  newCheckpoint(map[int64]pulsar.MessageID{3: pulsar.NewMessageID(10, 21, 4, 0)}),
		"three": newCheckpoint(map[int64]pulsar.MessageID{
			9: pulsar.NewMessageID(12, 1, 2, 0),
			3: pulsar.NewMessageID(10, 20, -1, 0),
			7: pulsar.NewMessageID(11, 5, -1, 0),
		}),
		"latestOf":    latestOf([]int64{1, 2}),
		"earliest id": newCheckpoint(map[int64]pulsar.MessageID{5: pulsar.EarliestMessageID()}),
		"entry unset": newCheckpoint(map[int64]pulsar.MessageID{6: pulsar.NewMessageID(10, -1, -1, 0)}),
	}
}

// TestCheckpointDecodesJavaVectors decodes checkpoints that Java V5 encoded.
func TestCheckpointDecodesJavaVectors(t *testing.T) {
	for _, v := range loadCheckpointVectors(t).JavaEncoded {
		t.Run(v.Name, func(t *testing.T) {
			b, err := hex.DecodeString(v.Hex)
			require.NoError(t, err)
			cp, err := ParseCheckpoint(b)
			require.NoError(t, err)
			switch v.Kind {
			case "earliest":
				assert.Equal(t, EarliestCheckpoint(), cp)
			case "latest":
				assert.Equal(t, LatestCheckpoint(), cp)
			default:
				require.Equal(t, "positions", v.Kind)
				assert.Equal(t, checkpointPositions, cp.kind)
				assert.Len(t, cp.positions, len(v.Positions))
				for seg, want := range v.Positions {
					id, err := strconv.ParseInt(seg, 10, 64)
					require.NoError(t, err)
					assertV4ID(t, want, cp.positions[id], "position of segment "+seg)
				}
			}
		})
	}
}

// TestCheckpointJavaDecodesGoVectors checks that Bytes still writes the bytes that Java V5 decoded
// to the matching Java checkpoints.
func TestCheckpointJavaDecodesGoVectors(t *testing.T) {
	cps := goEncodedCheckpoints()
	vectors := loadCheckpointVectors(t).GoEncoded
	require.Len(t, vectors, len(cps))
	for _, v := range vectors {
		cp, ok := cps[v.Name]
		require.True(t, ok, "no Go checkpoint for the vector %s", v.Name)
		assert.Equal(t, v.Hex, hex.EncodeToString(cp.Bytes()), "%s: regenerate the vectors", v.Name)
		assert.True(t, v.Equal, "Java decodes %s to its checkpoint", v.Name)
	}
}

// TestCheckpointRejectsJavaMalformed checks that Go rejects what Java rejects.
func TestCheckpointRejectsJavaMalformed(t *testing.T) {
	for _, m := range loadCheckpointVectors(t).Malformed {
		t.Run(m.Name, func(t *testing.T) {
			b, err := hex.DecodeString(m.Hex)
			require.NoError(t, err)
			_, err = ParseCheckpoint(b)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
			assert.Contains(t, err.Error(), "invalid Checkpoint data: ")
			assert.NotEmpty(t, m.JavaError)
		})
	}
}
