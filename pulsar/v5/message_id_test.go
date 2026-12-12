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
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func be64(v int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b
}

func be32(v int32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(v))
	return b
}

func cat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func TestMessageIDRoundTrip(t *testing.T) {
	topic := "persistent://t/n/parent"
	id := MessageID{
		segmentID: 7,
		v4:        pulsar.NewMessageID(1, 2, -1, -1),
		positions: map[int64]pulsar.MessageID{
			3: pulsar.NewMessageID(3, 4, -1, -1),
			5: pulsar.NewMessageID(5, 6, -1, -1),
		},
		parentTopic: &topic,
		multiTopic: map[string]map[int64]pulsar.MessageID{
			"topic-a": {9: pulsar.NewMessageID(9, 10, -1, -1)},
		},
	}
	got, err := ParseMessageID(id.Bytes())
	require.NoError(t, err)
	assert.Equal(t, int64(7), got.segmentID)
	assert.Equal(t, int64(1), got.v4.LedgerID())
	assert.Equal(t, int64(2), got.v4.EntryID())
	require.Len(t, got.positions, 2)
	assert.Equal(t, int64(4), got.positions[3].EntryID())
	assert.Equal(t, int64(5), got.positions[5].LedgerID())
	require.NotNil(t, got.parentTopic)
	assert.Equal(t, topic, *got.parentTopic)
	require.Len(t, got.multiTopic, 1)
	require.Len(t, got.multiTopic["topic-a"], 1)
	assert.Equal(t, int64(10), got.multiTopic["topic-a"][9].EntryID())
}

func TestMessageIDGoldenLayout(t *testing.T) {
	v4b := pulsar.NewMessageID(10, 20, -1, -1).Serialize()
	want := cat(be64(1), be32(int32(len(v4b))), v4b, be32(0), be32(-1), be32(-1))
	assert.Equal(t, want, newMessageID(1, pulsar.NewMessageID(10, 20, -1, -1)).Bytes())
}

func TestMessageIDReadsThreeSectionForm(t *testing.T) {
	v4b := pulsar.NewMessageID(10, 20, -1, -1).Serialize()
	got, err := ParseMessageID(cat(be64(4), be32(int32(len(v4b))), v4b, be32(0)))
	require.NoError(t, err)
	assert.Equal(t, int64(4), got.segmentID)
	assert.Nil(t, got.parentTopic)
	assert.Nil(t, got.multiTopic)
	assert.Empty(t, got.positions)
}

func TestMessageIDSentinels(t *testing.T) {
	for _, tc := range []struct {
		id MessageID
		v4 pulsar.MessageID
	}{
		{EarliestMessageID(), pulsar.EarliestMessageID()},
		{LatestMessageID(), pulsar.LatestMessageID()},
	} {
		got, err := ParseMessageID(tc.id.Bytes())
		require.NoError(t, err)
		assert.Equal(t, int64(-1), got.segmentID)
		assert.Equal(t, tc.v4.LedgerID(), got.v4.LedgerID())
		assert.Equal(t, tc.v4.EntryID(), got.v4.EntryID())
	}
}

func TestParseMessageIDRejectsMalformed(t *testing.T) {
	v4b := pulsar.NewMessageID(10, 20, -1, -1).Serialize()
	head := cat(be64(1), be32(int32(len(v4b))), v4b)
	cases := map[string][]byte{
		"nil":                nil,
		"short":              {1, 2, 3},
		"v4 length too big":  cat(be64(1), be32(int32(len(v4b)+100)), v4b),
		"negative v4 length": cat(be64(1), be32(-1), v4b),
		"count -2":           cat(head, be32(-2)),
		"truncated vector":   cat(head, be32(2), be64(3), be32(50)),
		"parent length -5":   cat(head, be32(0), be32(-5)),
		"parent too long":    cat(head, be32(0), be32(10), []byte("ab")),
		"topic count -2":     cat(head, be32(0), be32(-1), be32(-2)),
		"truncated topics":   cat(head, be32(0), be32(-1), be32(1), be32(100)),
		"partial int":        cat(head, []byte{0, 0}),
	}
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseMessageID(b)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
		})
	}
}

func TestMessageIDCompare(t *testing.T) {
	a := newMessageID(1, pulsar.NewMessageID(5, 9, -1, -1))
	b := newMessageID(2, pulsar.NewMessageID(1, 1, -1, -1))
	assert.Equal(t, -1, a.Compare(b))
	assert.Equal(t, 1, b.Compare(a))

	c := newMessageID(1, pulsar.NewMessageID(5, 10, -1, -1))
	assert.Equal(t, -1, a.Compare(c))
	assert.Equal(t, 1, c.Compare(a))
	assert.Equal(t, 0, a.Compare(a))

	d := newMessageID(1, pulsar.NewMessageID(5, 9, 3, -1))
	assert.Equal(t, -1, a.Compare(d))
}

func TestMessageIDString(t *testing.T) {
	id := newMessageID(1, pulsar.NewMessageID(10, 20, -1, -1))
	assert.Equal(t, "MessageIdV5{segment=1, id=10:20:-1, positions=0}", id.String())
}

// TestZeroMessageID covers the zero MessageID, which identifies no message: two zero ids compare
// equal, a zero id sorts before every other id, and it prints without panicking.
func TestZeroMessageID(t *testing.T) {
	var zero MessageID
	assert.Equal(t, 0, zero.Compare(MessageID{}))
	for _, id := range []MessageID{
		EarliestMessageID(),
		LatestMessageID(),
		newMessageID(0, pulsar.NewMessageID(0, 0, -1, 0)),
		newMessageID(-5, pulsar.NewMessageID(1, 1, -1, 0)),
	} {
		assert.Equal(t, -1, zero.Compare(id), id.String())
		assert.Equal(t, 1, id.Compare(zero), id.String())
	}
	assert.Equal(t, "MessageIdV5{}", zero.String())
}

// v4IDVector is a v4 message id of message_id_vectors.json.
type v4IDVector struct {
	Ledger     int64 `json:"ledger"`
	Entry      int64 `json:"entry"`
	Partition  int32 `json:"partition"`
	BatchIndex int32 `json:"batchIndex"`
	BatchSize  int32 `json:"batchSize"`
}

// messageIDVectors holds the MessageID codec fixtures that testdata/MessageIdVectors.java writes
// from Java V5's MessageIdV5.
type messageIDVectors struct {
	// JavaEncoded are ids that Java encodes, as a Java V5 consumer returns them.
	JavaEncoded []struct {
		Name        string                          `json:"name"`
		Hex         string                          `json:"hex"`
		Segment     int64                           `json:"segment"`
		V4          v4IDVector                      `json:"v4"`
		Positions   map[int64]v4IDVector            `json:"positions"`
		ParentTopic *string                         `json:"parentTopic"`
		MultiTopic  map[string]map[int64]v4IDVector `json:"multiTopic"`
	} `json:"javaEncoded"`
	// GoEncoded are the bytes Bytes writes for the ids of goEncodedIDs, which Java decoded.
	GoEncoded []struct {
		Name             string `json:"name"`
		Hex              string `json:"hex"`
		JavaDecodesEqual bool   `json:"javaDecodesEqual"`
	} `json:"goEncoded"`
}

func loadMessageIDVectors(t *testing.T) messageIDVectors {
	t.Helper()
	data, err := os.ReadFile("testdata/message_id_vectors.json")
	require.NoError(t, err)
	var v messageIDVectors
	require.NoError(t, json.Unmarshal(data, &v))
	require.NotEmpty(t, v.JavaEncoded)
	require.NotEmpty(t, v.GoEncoded)
	return v
}

// javaEncodedID returns the id of the Java-encoded vector name, decoded.
func (v messageIDVectors) javaEncodedID(t *testing.T, name string) MessageID {
	t.Helper()
	for _, j := range v.JavaEncoded {
		if j.Name == name {
			b, err := hex.DecodeString(j.Hex)
			require.NoError(t, err)
			id, err := ParseMessageID(b)
			require.NoError(t, err, name)
			return id
		}
	}
	require.FailNow(t, "no Java-encoded MessageID vector "+name)
	return MessageID{}
}

func assertV4ID(t *testing.T, want v4IDVector, got pulsar.MessageID, msg string) {
	t.Helper()
	require.NotNil(t, got, msg)
	assert.Equal(t, want, v4IDVector{Ledger: got.LedgerID(), Entry: got.EntryID(), Partition: got.PartitionIdx(),
		BatchIndex: got.BatchIdx(), BatchSize: got.BatchSize()}, msg)
}

// TestMessageIDDecodesJavaVectors decodes ids that Java V5 encoded.
func TestMessageIDDecodesJavaVectors(t *testing.T) {
	for _, v := range loadMessageIDVectors(t).JavaEncoded {
		t.Run(v.Name, func(t *testing.T) {
			b, err := hex.DecodeString(v.Hex)
			require.NoError(t, err)
			id, err := ParseMessageID(b)
			require.NoError(t, err)
			assert.Equal(t, v.Segment, id.segmentID)
			assertV4ID(t, v.V4, id.v4, "v4 id")
			assert.Len(t, id.positions, len(v.Positions))
			for seg, want := range v.Positions {
				assertV4ID(t, want, id.positions[seg], "position of segment")
			}
			assert.Equal(t, v.ParentTopic, id.parentTopic)
			if v.MultiTopic == nil {
				assert.Nil(t, id.multiTopic)
			}
			assert.Len(t, id.multiTopic, len(v.MultiTopic))
			for topic, vec := range v.MultiTopic {
				assert.Len(t, id.multiTopic[topic], len(vec), topic)
				for seg, want := range vec {
					assertV4ID(t, want, id.multiTopic[topic][seg], topic)
				}
			}
		})
	}
}

// goEncodedIDs are the ids whose bytes MessageIdVectors.java decodes; their maps have one entry at
// most, so that their bytes do not depend on map order.
func goEncodedIDs() map[string]MessageID {
	parent := "topic://public/default/a"
	return map[string]MessageID{
		"plain":   newMessageID(3, pulsar.NewMessageID(10, 20, -1, 0)),
		"batched": newMessageID(3, pulsar.NewMessageID(10, 21, 4, 0)),
		"vectors": {
			segmentID:   7,
			v4:          pulsar.NewMessageID(12, 5, -1, 0),
			positions:   map[int64]pulsar.MessageID{7: pulsar.NewMessageID(12, 5, -1, 0)},
			parentTopic: &parent,
			multiTopic: map[string]map[int64]pulsar.MessageID{
				parent: {7: pulsar.NewMessageID(12, 5, -1, 0)},
			},
		},
		"earliest": EarliestMessageID(),
		"latest":   LatestMessageID(),
	}
}

// TestMessageIDJavaDecodesGoVectors checks that Bytes still writes the bytes that Java V5 decoded
// to the matching Java ids.
func TestMessageIDJavaDecodesGoVectors(t *testing.T) {
	ids := goEncodedIDs()
	vectors := loadMessageIDVectors(t).GoEncoded
	require.Len(t, vectors, len(ids))
	for _, v := range vectors {
		id, ok := ids[v.Name]
		require.True(t, ok, "no Go id for the vector %s", v.Name)
		assert.Equal(t, v.Hex, hex.EncodeToString(id.Bytes()), "%s: regenerate the vectors", v.Name)
		assert.True(t, v.JavaDecodesEqual, "Java decodes %s to its id", v.Name)
	}
}

func TestStreamMessageIDRoundTripsPositions(t *testing.T) {
	a := pulsar.NewMessageID(11, 2, -1, 0)
	b := pulsar.NewMessageID(22, 3, 1, 0)
	positions := map[int64]pulsar.MessageID{1: b, 2: a}
	id := newStreamMessageID(2, a, positions)
	assert.Equal(t, int64(2), id.segment())
	assert.Equal(t, a, id.v4ID())

	got, err := ParseMessageID(id.Bytes())
	require.NoError(t, err)
	assert.Equal(t, int64(2), got.segment())
	require.Len(t, got.positions, len(positions))
	for seg, want := range positions {
		p := got.positions[seg]
		require.NotNil(t, p, "segment %d", seg)
		assert.Equal(t, want.LedgerID(), p.LedgerID(), "segment %d", seg)
		assert.Equal(t, want.EntryID(), p.EntryID(), "segment %d", seg)
		assert.Equal(t, want.BatchIdx(), p.BatchIdx(), "segment %d", seg)
	}
}

// TestParseMessageIDRejectsPartialSections is Java's
// testFromByteArrayReadsOlderEncodingsAndRejectsOtherPrefixes: of the prefixes of an id with all five
// sections set, only those that end exactly after section 2, 3 or 4, as older encodings do, decode,
// with the later sections absent.
func TestParseMessageIDRejectsPartialSections(t *testing.T) {
	parent := "topic://public/ns/b"
	v4 := pulsar.NewMessageID(22, 3, -1, 0)
	id := MessageID{
		segmentID:   2,
		v4:          v4,
		positions:   map[int64]pulsar.MessageID{1: pulsar.NewMessageID(21, 4, -1, 0), 2: v4},
		parentTopic: &parent,
		multiTopic: map[string]map[int64]pulsar.MessageID{
			"topic://public/ns/a": {1: pulsar.NewMessageID(11, 5, -1, 0)},
			parent:                {1: pulsar.NewMessageID(21, 4, -1, 0), 2: v4},
		},
	}
	b := id.Bytes()
	end2 := 8 + 4 + len(v4.Serialize())
	end3 := end2 + len(appendSegmentVector(nil, id.positions))
	end4 := end3 + 4 + len(parent)
	require.Less(t, end4, len(b))

	for n := 0; n < len(b); n++ {
		got, err := ParseMessageID(b[:n])
		switch n {
		case end2, end3, end4:
			require.NoError(t, err, "prefix of %d bytes", n)
			assert.Equal(t, int64(2), got.segmentID)
			assert.Equal(t, positionOf(v4), positionOf(got.v4))
			assert.Nil(t, got.multiTopic, "prefix of %d bytes", n)
		default:
			assert.ErrorIs(t, err, ErrInvalidConfiguration, "prefix of %d bytes", n)
		}
		switch n {
		case end2:
			assert.Nil(t, got.positions)
			assert.Nil(t, got.parentTopic)
		case end3:
			assert.Len(t, got.positions, 2)
			assert.Nil(t, got.parentTopic)
		case end4:
			assert.Len(t, got.positions, 2)
			require.NotNil(t, got.parentTopic)
			assert.Equal(t, parent, *got.parentTopic)
		}
	}

	got, err := ParseMessageID(b)
	require.NoError(t, err)
	assert.Len(t, got.positions, 2)
	require.NotNil(t, got.parentTopic)
	assert.Equal(t, parent, *got.parentTopic)
	assert.Len(t, got.multiTopic, 2)
}
