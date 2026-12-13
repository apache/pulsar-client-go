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
	"bytes"
	"math/big"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const avroAllTypesDef = `{"type":"record","name":"All","namespace":"t","fields":[
 {"name":"i","type":"int"},
 {"name":"l","type":"long"},
 {"name":"f","type":"float"},
 {"name":"d","type":"double"},
 {"name":"b","type":"boolean"},
 {"name":"s","type":"string"},
 {"name":"by","type":"bytes"},
 {"name":"e","type":{"type":"enum","name":"Color","symbols":["RED","GREEN"]}},
 {"name":"fx","type":{"type":"fixed","name":"Quad","size":4}},
 {"name":"arr","type":{"type":"array","items":"string"}},
 {"name":"m","type":{"type":"map","values":"long"}},
 {"name":"in","type":{"type":"record","name":"Inner","fields":[{"name":"a","type":"int"}]}},
 {"name":"u1","type":["null","string"]},
 {"name":"u2","type":["null","string"]},
 {"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}},
 {"name":"dt","type":{"type":"int","logicalType":"date"}},
 {"name":"tm","type":{"type":"int","logicalType":"time-millis"}},
 {"name":"tu","type":{"type":"long","logicalType":"time-micros"}},
 {"name":"lts","type":{"type":"long","logicalType":"local-timestamp-millis"}},
 {"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}},
 {"name":"decf","type":{"type":"fixed","name":"DecF","size":4,"logicalType":"decimal","precision":6,"scale":2}},
 {"name":"recs","type":{"type":"array","items":"Inner"}},
 {"name":"mrec","type":{"type":"map","values":"Inner"}},
 {"name":"urec","type":["null","Inner"]}
]}`

func marshalAvro(t *testing.T, def string, v any) []byte {
	t.Helper()
	schema, err := avro.Parse(def)
	require.NoError(t, err)
	b, err := avro.Marshal(schema, v)
	require.NoError(t, err)
	return b
}

func TestGenericDecodeAvroRecord(t *testing.T) {
	ts := time.UnixMilli(1700000000123).UTC()
	payload := marshalAvro(t, avroAllTypesDef, map[string]any{
		"i": 7, "l": int64(8), "f": float32(1.5), "d": 2.5, "b": true, "s": "str",
		"by": []byte{1, 2}, "e": "GREEN", "fx": [4]byte{9, 8, 7, 6},
		"arr": []string{"x", "y"}, "m": map[string]int64{"k": 5},
		"in": map[string]any{"a": 3}, "u1": "x", "u2": nil,
		"ts": ts, "dt": time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC),
		"tm": 1500 * time.Millisecond, "tu": 2500 * time.Microsecond,
		"lts": int64(1700000000123), "dec": big.NewRat(12345, 100), "decf": big.NewRat(-250, 100),
		"recs": []map[string]any{{"a": 1}, {"a": 2}},
		"mrec": map[string]map[string]any{"z": {"a": 4}},
		"urec": map[string]any{"t.Inner": map[string]any{"a": 6}},
	})
	rec, err := decodeWith(t, writerSchema{typ: internal.AVRO, data: []byte(avroAllTypesDef)}, payload, nil)
	require.NoError(t, err)
	assert.Equal(t, SchemaTypeAvro, rec.SchemaType())
	assert.Nil(t, rec.NativeObject())

	names := []string{"i", "l", "f", "d", "b", "s", "by", "e", "fx", "arr", "m", "in", "u1", "u2",
		"ts", "dt", "tm", "tu", "lts", "dec", "decf", "recs", "mrec", "urec"}
	fields := rec.Fields()
	require.Len(t, fields, len(names))
	for i, n := range names {
		assert.Equal(t, Field{Name: n, Index: i}, fields[i])
	}

	want := map[string]any{
		"i": int32(7), "l": int64(8), "f": float32(1.5), "d": 2.5, "b": true, "s": "str",
		"by": []byte{1, 2}, "e": "GREEN", "fx": []byte{9, 8, 7, 6},
		"arr": []any{"x", "y"}, "m": map[string]any{"k": int64(5)},
		"u1": "x", "ts": ts, "dt": time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC),
		"tm": 1500 * time.Millisecond, "tu": 2500 * time.Microsecond, "lts": ts, // the raw long is the wall clock
	}
	for n, w := range want {
		v, ok := rec.Field(n)
		assert.True(t, ok, n)
		assert.Equal(t, w, v, n)
	}
	for n, w := range map[string]*big.Rat{"dec": big.NewRat(12345, 100), "decf": big.NewRat(-250, 100)} {
		v, ok := rec.Field(n)
		require.True(t, ok, n)
		r, isRat := v.(*big.Rat)
		require.True(t, isRat, "%s is %T", n, v)
		assert.Zero(t, w.Cmp(r), n)
	}

	in, _ := rec.Field("in")
	inner, ok := in.(*GenericRecord)
	require.True(t, ok)
	assert.Equal(t, SchemaTypeAvro, inner.SchemaType())
	assert.Equal(t, []Field{{Name: "a", Index: 0}}, inner.Fields())
	assert.Equal(t, int32(3), mustField(t, inner, "a"))

	v, ok := rec.Field("u2")
	assert.True(t, ok)
	assert.Nil(t, v)
	v, ok = rec.Field("nope")
	assert.False(t, ok)
	assert.Nil(t, v)

	recs, _ := rec.Field("recs")
	require.Len(t, recs, 2)
	assert.Equal(t, int32(2), mustField(t, recs.([]any)[1].(*GenericRecord), "a"))
	mrec, _ := rec.Field("mrec")
	assert.Equal(t, int32(4), mustField(t, mrec.(map[string]any)["z"].(*GenericRecord), "a"))
	urec, _ := rec.Field("urec")
	assert.Equal(t, int32(6), mustField(t, urec.(*GenericRecord), "a"))
}

func mustField(t *testing.T, r *GenericRecord, name string) any {
	t.Helper()
	v, ok := r.Field(name)
	require.True(t, ok, name)
	return v
}

func TestGenericDecodeAvroNullType(t *testing.T) {
	// A null outside a union reads no bytes and is nil, as a field, an array item or a map value.
	def := `{"type":"record","name":"R","fields":[
 {"name":"n","type":"null"},
 {"name":"s","type":"string"},
 {"name":"an","type":{"type":"array","items":"null"}},
 {"name":"mn","type":{"type":"map","values":"null"}}
]}`
	payload := marshalAvro(t, def, map[string]any{
		"n": nil, "s": "after", "an": []any{nil, nil}, "mn": map[string]any{"k": nil},
	})
	rec, err := decodeWith(t, writerSchema{typ: internal.AVRO, data: []byte(def)}, payload, nil)
	require.NoError(t, err)
	assert.Nil(t, mustField(t, rec, "n"))
	assert.Equal(t, "after", mustField(t, rec, "s"))
	assert.Equal(t, []any{nil, nil}, mustField(t, rec, "an"))
	assert.Equal(t, map[string]any{"k": nil}, mustField(t, rec, "mn"))
}

func TestGenericDecodeAvroNonRecord(t *testing.T) {
	payload := marshalAvro(t, `"string"`, "hi")
	rec, err := decodeWith(t, writerSchema{typ: internal.AVRO, data: []byte(`"string"`)}, payload, nil)
	require.NoError(t, err)
	assert.Equal(t, SchemaTypeAvro, rec.SchemaType())
	assert.Equal(t, "hi", rec.NativeObject())
	assert.Nil(t, rec.Fields())

	payload = marshalAvro(t, `"int"`, 5)
	rec, err = decodeWith(t, writerSchema{typ: internal.AVRO, data: []byte(`"int"`)}, payload, nil)
	require.NoError(t, err)
	assert.Equal(t, int32(5), rec.NativeObject())
}

func TestGenericDecodeAvroRedefinedRecordName(t *testing.T) {
	v1 := `{"type":"record","name":"Pojo","fields":[{"name":"id","type":"int"}]}`
	v2 := `{"type":"record","name":"Pojo","fields":[{"name":"id","type":"int"},{"name":"note","type":"string"}]}`
	p1 := marshalAvro(t, v1, map[string]any{"id": 1})
	p2 := marshalAvro(t, v2, map[string]any{"id": 2, "note": "n"})
	for range 2 {
		dec1, err := newAvroDecoder([]byte(v1))
		require.NoError(t, err)
		dec2, err := newAvroDecoder([]byte(v2))
		require.NoError(t, err)

		r1, err := dec1(p1, nil)
		require.NoError(t, err)
		assert.Len(t, r1.Fields(), 1)
		assert.Equal(t, int32(1), mustField(t, r1, "id"))

		r2, err := dec2(p2, nil)
		require.NoError(t, err)
		assert.Len(t, r2.Fields(), 2)
		assert.Equal(t, "n", mustField(t, r2, "note"))
	}
}

func TestGenericDecodeAvroMalformed(t *testing.T) {
	_, err := newAvroDecoder([]byte(`{"type":"record"`))
	assert.Error(t, err)

	def := `{"type":"record","name":"R","fields":[{"name":"s","type":"string"},` +
		`{"name":"a","type":{"type":"array","items":"long"}}]}`
	payload := marshalAvro(t, def, map[string]any{"s": "hello", "a": []int64{1, 2, 3}})
	dec, err := newAvroDecoder([]byte(def))
	require.NoError(t, err)
	for n := 0; n < len(payload); n++ {
		_, err := dec(payload[:n], nil)
		assert.Error(t, err, "truncated to %d bytes", n)
	}
	_, err = dec(payload, nil)
	assert.NoError(t, err)

	// A union index past the branches.
	udec, err := newAvroDecoder([]byte(`["null","string"]`))
	require.NoError(t, err)
	_, err = udec([]byte{0x0a}, nil)
	assert.Error(t, err)
}

func TestGenericDecodeKeyValueWithAvroValue(t *testing.T) {
	def := `{"type":"record","name":"V","fields":[{"name":"n","type":"int"}]}`
	ws := writerSchema{
		typ:  internal.KeyValue,
		data: append(lp(nil), lp([]byte(def))...),
		props: map[string]string{
			"key.schema.type":   "STRING",
			"value.schema.type": "AVRO",
		},
	}
	payload := append(lp([]byte("k")), lp(marshalAvro(t, def, map[string]any{"n": 9}))...)
	rec, err := decodeWith(t, ws, payload, nil)
	require.NoError(t, err)
	kv, ok := rec.NativeObject().(KeyValue[any, any])
	require.True(t, ok)
	assert.Equal(t, "k", kv.Key)
	val, ok := kv.Value.(*GenericRecord)
	require.True(t, ok)
	assert.Equal(t, int32(9), mustField(t, val, "n"))
}

// TestGenericDecodeAvroDepthLimit uses a recursive record. Each level is a union and a record, so
// a payload of n branch-1 bytes and one branch-0 byte walks 2n+2 levels: 4999 levels decode and
// 5000 exceed the limit of 10000.
func TestGenericDecodeAvroDepthLimit(t *testing.T) {
	def := `{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]}]}`
	dec, err := newAvroDecoder([]byte(def))
	require.NoError(t, err)
	payload := func(n int) []byte {
		return append(bytes.Repeat([]byte{0x02}, n), 0x00)
	}

	rec, err := dec(payload(4999), nil)
	require.NoError(t, err)
	assert.Equal(t, SchemaTypeAvro, rec.SchemaType())

	_, err = dec(payload(5000), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AVRO")
	assert.Contains(t, err.Error(), "too deep")

	_, err = dec(payload(2_000_000), nil)
	assert.Error(t, err)
}
