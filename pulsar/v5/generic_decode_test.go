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
	"errors"
	"math"
	"testing"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func decodeWith(t *testing.T, ws writerSchema, payload, key []byte) (*GenericRecord, error) {
	t.Helper()
	dec, err := newGenericDecoder(ws)
	require.NoError(t, err)
	return dec(payload, key)
}

func lp(b []byte) []byte { return append(be32(int32(len(b))), b...) }

func TestGenericDecodePrimitives(t *testing.T) {
	cases := []struct {
		name    string
		typ     internal.SchemaType
		want    SchemaType
		payload []byte
		value   any
		bad     []byte // wrong length, nil for variable-size types
	}{
		{"string", internal.STRING, SchemaTypeString, []byte("héllo"), "héllo", nil},
		{"bool", internal.BOOLEAN, SchemaTypeBool, []byte{1}, true, []byte{1, 1}},
		{"int8", internal.INT8, SchemaTypeInt8, []byte{0xfe}, int8(-2), []byte{}},
		{"int16", internal.INT16, SchemaTypeInt16, []byte{0xff, 0xfe}, int16(-2), []byte{1}},
		{"int32", internal.INT32, SchemaTypeInt32, []byte{0, 0, 1, 0}, int32(256), []byte{1, 2, 3}},
		{"int64", internal.INT64, SchemaTypeInt64, []byte{0, 0, 0, 0, 0, 0, 1, 0}, int64(256), []byte{1}},
		{"float", internal.FLOAT, SchemaTypeFloat32,
			binary.BigEndian.AppendUint32(nil, math.Float32bits(1.5)), float32(1.5), []byte{1}},
		{"double", internal.DOUBLE, SchemaTypeFloat64,
			binary.BigEndian.AppendUint64(nil, math.Float64bits(-2.25)), float64(-2.25), []byte{1, 2}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec, err := decodeWith(t, writerSchema{typ: c.typ}, c.payload, nil)
			require.NoError(t, err)
			assert.Equal(t, c.want, rec.SchemaType())
			assert.Equal(t, c.value, rec.NativeObject())
			assert.Nil(t, rec.Fields())
			v, ok := rec.Field("x")
			assert.Nil(t, v)
			assert.False(t, ok)
			if c.bad != nil {
				_, err := decodeWith(t, writerSchema{typ: c.typ}, c.bad, nil)
				assert.Error(t, err)
			}
		})
	}
}

func TestGenericDecodeBytesAndNone(t *testing.T) {
	// BYTES and NONE share wire value 0.
	for _, typ := range []internal.SchemaType{internal.NONE, internal.BYTES} {
		rec, err := decodeWith(t, writerSchema{typ: typ}, []byte{1, 2, 3}, nil)
		require.NoError(t, err)
		assert.Equal(t, SchemaTypeBytes, rec.SchemaType())
		assert.Equal(t, []byte{1, 2, 3}, rec.NativeObject())
	}
}

func TestGenericDecodeUnsupportedTypes(t *testing.T) {
	for _, typ := range []internal.SchemaType{internal.PROTOBUF, 12, 19, 99} {
		_, err := newGenericDecoder(writerSchema{typ: typ})
		assert.True(t, errors.Is(err, ErrNotSupported), "type %d: %v", typ, err)
	}
}

// kvSchema is a KEY_VALUE writer schema whose sides carry no schema data.
func kvSchema(props map[string]string) writerSchema {
	return writerSchema{typ: internal.KeyValue, data: append(lp(nil), lp(nil)...), props: props}
}

var stringInt32Props = map[string]string{
	"key.schema.type":   "STRING",
	"value.schema.type": "INT32",
}

func TestGenericDecodeKeyValueInline(t *testing.T) {
	ws := kvSchema(stringInt32Props)
	rec, err := decodeWith(t, ws, append(lp([]byte("k")), lp([]byte{0, 0, 0, 7})...), nil)
	require.NoError(t, err)
	assert.Equal(t, SchemaTypeKeyValue, rec.SchemaType())
	assert.Equal(t, KeyValue[any, any]{Key: "k", Value: int32(7)}, rec.NativeObject())

	rec, err = decodeWith(t, ws, append(be32(-1), lp([]byte{0, 0, 0, 7})...), nil)
	require.NoError(t, err)
	assert.Equal(t, KeyValue[any, any]{Key: nil, Value: int32(7)}, rec.NativeObject())

	rec, err = decodeWith(t, ws, append(lp([]byte("k")), be32(-1)...), nil)
	require.NoError(t, err)
	assert.Equal(t, KeyValue[any, any]{Key: "k", Value: nil}, rec.NativeObject())
}

func TestGenericDecodeKeyValueSeparated(t *testing.T) {
	props := map[string]string{
		"key.schema.type":   "STRING",
		"value.schema.type": "INT32",
		"kv.encoding.type":  "SEPARATED",
	}
	ws := kvSchema(props)
	rec, err := decodeWith(t, ws, []byte{0, 0, 0, 7}, []byte("k"))
	require.NoError(t, err)
	assert.Equal(t, KeyValue[any, any]{Key: "k", Value: int32(7)}, rec.NativeObject())

	rec, err = decodeWith(t, ws, []byte{0, 0, 0, 7}, nil)
	require.NoError(t, err)
	assert.Equal(t, KeyValue[any, any]{Key: nil, Value: int32(7)}, rec.NativeObject())

	// An empty key is a key: Java's KeyValue.of("", v).
	rec, err = decodeWith(t, ws, []byte{0, 0, 0, 7}, []byte{})
	require.NoError(t, err)
	assert.Equal(t, KeyValue[any, any]{Key: "", Value: int32(7)}, rec.NativeObject())
}

func TestGenericDecodeKeyValueDefaults(t *testing.T) {
	// No encoding type means INLINE and no side type means BYTES.
	rec, err := decodeWith(t, kvSchema(nil), append(lp([]byte("a")), lp([]byte("b"))...), nil)
	require.NoError(t, err)
	assert.Equal(t, KeyValue[any, any]{Key: []byte("a"), Value: []byte("b")}, rec.NativeObject())
}

func TestGenericDecodeKeyValueSideProperties(t *testing.T) {
	// Unsupported and unknown side types fail, and so do bad side properties.
	for _, name := range []string{"DATE", "PROTOBUF", "NOPE"} {
		_, err := newGenericDecoder(kvSchema(map[string]string{"key.schema.type": name}))
		require.Error(t, err, name)
		assert.Equal(t, name != "NOPE", errors.Is(err, ErrNotSupported), name)
	}
	_, err := newGenericDecoder(kvSchema(map[string]string{"key.schema.properties": "{"}))
	assert.Error(t, err)
	_, err = newGenericDecoder(kvSchema(map[string]string{"kv.encoding.type": "WEIRD"}))
	assert.Error(t, err)
}

func TestGenericDecodeKeyValueMalformed(t *testing.T) {
	// Truncated schema data.
	for _, data := range [][]byte{nil, {0, 0}, be32(5), append(lp([]byte("a")), 0, 0), be32(-1)} {
		_, err := newGenericDecoder(writerSchema{typ: internal.KeyValue, data: data})
		assert.Error(t, err, "%v", data)
	}
	// Truncated payloads.
	ws := kvSchema(stringInt32Props)
	k := lp([]byte("k"))
	for _, p := range [][]byte{nil, {0, 0}, be32(9), append(k, 0), append(k, be32(-2)...), append(k, be32(9)...)} {
		_, err := decodeWith(t, ws, p, nil)
		assert.Error(t, err, "%v", p)
	}
	// A side that does not decode.
	_, err := decodeWith(t, ws, append(lp([]byte("k")), lp([]byte{1})...), nil)
	assert.Error(t, err)
}

func TestSchemaTypeString(t *testing.T) {
	want := map[SchemaType]string{
		SchemaTypeBytes: "BYTES", SchemaTypeString: "STRING", SchemaTypeBool: "BOOLEAN",
		SchemaTypeInt8: "INT8", SchemaTypeInt16: "INT16", SchemaTypeInt32: "INT32", SchemaTypeInt64: "INT64",
		SchemaTypeFloat32: "FLOAT", SchemaTypeFloat64: "DOUBLE", SchemaTypeJSON: "JSON", SchemaTypeAvro: "AVRO",
		SchemaTypeProtoNative: "PROTOBUF_NATIVE", SchemaTypeKeyValue: "KEY_VALUE",
		SchemaType(99): "SchemaType(99)", SchemaType(0): "SchemaType(0)",
	}
	for typ, s := range want {
		assert.Equal(t, s, typ.String())
	}
	assert.Equal(t, SchemaType(1), SchemaTypeBytes)
}

func TestGenericRecordFieldsIsACopy(t *testing.T) {
	rec := newRecord(SchemaTypeAvro, []Field{{"a", 0}, {"b", 1}}, map[string]any{"a": 1, "b": 2})
	rec.Fields()[0].Name = "changed"
	assert.Equal(t, []Field{{"a", 0}, {"b", 1}}, rec.Fields())
	v, ok := rec.Field("b")
	assert.True(t, ok)
	assert.Equal(t, 2, v)
	_, ok = rec.Field("c")
	assert.False(t, ok)
	assert.Nil(t, rec.NativeObject())
}
