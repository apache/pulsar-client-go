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
	"strings"
	"testing"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const jsonDef = `{"type":"record","name":"J","fields":[
 {"name":"id","type":"int"},{"name":"name","type":"string"},
 {"name":"inner","type":{"type":"record","name":"In","fields":[{"name":"a","type":"int"}]}},
 {"name":"missing","type":"string"}]}`

func jsonSchema(def string) writerSchema {
	return writerSchema{typ: internal.JSON, data: []byte(def)}
}

func TestGenericDecodeJSONRecord(t *testing.T) {
	payload := `{"name":"n","id":3,"inner":{"b":2,"a":1},"extra":true,"f":1.5,` +
		`"arr":[1,"a",null,{"k":1}],"nul":null,"big":1e3}`
	rec, err := decodeWith(t, jsonSchema(jsonDef), []byte(payload), nil)
	require.NoError(t, err)
	assert.Equal(t, SchemaTypeJSON, rec.SchemaType())
	assert.Nil(t, rec.NativeObject())
	assert.Equal(t, []Field{{"id", 0}, {"name", 1}, {"inner", 2}, {"missing", 3}}, rec.Fields())

	assert.Equal(t, int64(3), mustField(t, rec, "id"))
	assert.Equal(t, "n", mustField(t, rec, "name"))
	assert.Equal(t, true, mustField(t, rec, "extra"))
	assert.Equal(t, 1.5, mustField(t, rec, "f"))
	assert.Equal(t, 1000.0, mustField(t, rec, "big"))
	assert.Nil(t, mustField(t, rec, "nul"))

	inner, ok := mustField(t, rec, "inner").(*GenericRecord)
	require.True(t, ok)
	assert.Equal(t, SchemaTypeJSON, inner.SchemaType())
	assert.Equal(t, []Field{{"b", 0}, {"a", 1}}, inner.Fields())
	assert.Equal(t, int64(1), mustField(t, inner, "a"))

	arr := mustField(t, rec, "arr").([]any)
	require.Len(t, arr, 4)
	assert.Equal(t, int64(1), arr[0])
	assert.Equal(t, "a", arr[1])
	assert.Nil(t, arr[2])
	assert.Equal(t, int64(1), mustField(t, arr[3].(*GenericRecord), "k"))

	v, ok := rec.Field("missing")
	assert.False(t, ok)
	assert.Nil(t, v)
}

func TestGenericDecodeJSONWithoutRecordDefinition(t *testing.T) {
	for _, def := range []string{`"string"`, `not avro`, ""} {
		rec, err := decodeWith(t, jsonSchema(def), []byte(`{"z":1,"a":2,"m":3}`), nil)
		require.NoError(t, err, def)
		assert.Equal(t, []Field{{"z", 0}, {"a", 1}, {"m", 2}}, rec.Fields(), def)
		assert.Equal(t, int64(2), mustField(t, rec, "a"))
	}
}

func TestGenericDecodeJSONNonObjectRoot(t *testing.T) {
	rec, err := decodeWith(t, jsonSchema(jsonDef), []byte(`"hi"`), nil)
	require.NoError(t, err)
	assert.Equal(t, SchemaTypeJSON, rec.SchemaType())
	assert.Equal(t, "hi", rec.NativeObject())
	assert.Nil(t, rec.Fields())

	rec, err = decodeWith(t, jsonSchema(jsonDef), []byte(`5`), nil)
	require.NoError(t, err)
	assert.Equal(t, int64(5), rec.NativeObject())
}

func TestGenericDecodeJSONMalformed(t *testing.T) {
	dec, err := newJSONDecoder([]byte(jsonDef))
	require.NoError(t, err)
	for _, p := range []string{`{"a":`, ``, `{"a":1} x`, `[1,`, `{"a" 1}`} {
		_, err := dec([]byte(p), nil)
		assert.Error(t, err, p)
	}
}

func TestGenericDecodeKeyValueWithJSONSide(t *testing.T) {
	ws := writerSchema{
		typ:  internal.KeyValue,
		data: append(lp([]byte(jsonDef)), lp(nil)...),
		props: map[string]string{
			"key.schema.type":   "JSON",
			"value.schema.type": "INT32",
		},
	}
	payload := append(lp([]byte(`{"id":1}`)), lp(be32(4))...)
	rec, err := decodeWith(t, ws, payload, nil)
	require.NoError(t, err)
	kv := rec.NativeObject().(KeyValue[any, any])
	assert.Equal(t, int64(1), mustField(t, kv.Key.(*GenericRecord), "id"))
	assert.Equal(t, int32(4), kv.Value)
}

func TestGenericDecodeJSONDepthLimit(t *testing.T) {
	nested := func(n int) []byte {
		return []byte(strings.Repeat("[", n) + strings.Repeat("]", n))
	}
	dec, err := newJSONDecoder(nil)
	require.NoError(t, err)

	rec, err := dec(nested(10000), nil)
	require.NoError(t, err)
	assert.Equal(t, SchemaTypeJSON, rec.SchemaType())

	_, err = dec(nested(10001), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "JSON")

	// Unterminated and object nesting are rejected too, without exhausting the stack.
	_, err = dec([]byte(strings.Repeat("[", 5_000_000)), nil)
	assert.Error(t, err)
	_, err = dec([]byte(strings.Repeat(`{"a":`, 10001)), nil)
	assert.Error(t, err)
}
