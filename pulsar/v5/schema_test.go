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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	pb "github.com/apache/pulsar-client-go/integration-tests/pb"
	"github.com/apache/pulsar-client-go/pulsar"
)

type schemaTestJSON struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

const schemaTestAvroDef = "{\"type\":\"record\",\"name\":\"Example\",\"namespace\":\"test\"," +
	"\"fields\":[{\"name\":\"ID\",\"type\":\"int\"},{\"name\":\"Name\",\"type\":\"string\"}]}"

func roundTrip[T any](t *testing.T, s *Schema[T], want T, wantType pulsar.SchemaType, eq func(a, b T) bool) {
	t.Helper()
	assert.Equal(t, wantType, s.v4Schema().GetSchemaInfo().Type)
	b, err := s.encode(want)
	require.NoError(t, err)
	got, err := s.decode(b)
	require.NoError(t, err)
	assert.True(t, eq(want, got), "got %v want %v", got, want)
}

func TestIntegerSchemasUseJavaByteOrder(t *testing.T) {
	check := func(t *testing.T, enc func() ([]byte, error), want []byte, dec func(b []byte) error) {
		t.Helper()
		b, err := enc()
		require.NoError(t, err)
		assert.Equal(t, want, b)
		require.NoError(t, dec(b))
		assert.Error(t, dec(want[:len(want)-1]))
		assert.Error(t, dec(append(bytes.Clone(want), 0)))
	}
	t.Run("int16", func(t *testing.T) {
		s := Int16Schema()
		check(t, func() ([]byte, error) { return s.encode(0x0102) }, []byte{1, 2}, func(b []byte) error {
			v, err := s.decode(b)
			if err == nil {
				assert.Equal(t, int16(0x0102), v)
			}
			return err
		})
		b, err := s.encode(-2)
		require.NoError(t, err)
		assert.Equal(t, []byte{0xff, 0xfe}, b)
	})
	t.Run("int32", func(t *testing.T) {
		s := Int32Schema()
		check(t, func() ([]byte, error) { return s.encode(0x01020304) }, []byte{1, 2, 3, 4}, func(b []byte) error {
			v, err := s.decode(b)
			if err == nil {
				assert.Equal(t, int32(0x01020304), v)
			}
			return err
		})
	})
	t.Run("int64", func(t *testing.T) {
		s := Int64Schema()
		check(t, func() ([]byte, error) { return s.encode(0x0102030405060708) },
			[]byte{1, 2, 3, 4, 5, 6, 7, 8}, func(b []byte) error {
				v, err := s.decode(b)
				if err == nil {
					assert.Equal(t, int64(0x0102030405060708), v)
				}
				return err
			})
	})
}

func TestBoolSchema(t *testing.T) {
	s := BoolSchema()
	b, err := s.encode(true)
	require.NoError(t, err)
	assert.Equal(t, []byte{1}, b)
	b, err = s.encode(false)
	require.NoError(t, err)
	assert.Equal(t, []byte{0}, b)
	v, err := s.decode([]byte{2})
	require.NoError(t, err)
	assert.True(t, v)
	_, err = s.decode([]byte{})
	assert.Error(t, err)
	_, err = s.decode([]byte{1, 0})
	assert.Error(t, err)
	info := s.v4Schema().GetSchemaInfo()
	assert.Equal(t, pulsar.BOOLEAN, info.Type)
	assert.Equal(t, "Boolean", info.Name)
}

func TestSchemaRoundTrip(t *testing.T) {
	t.Run("int8", func(t *testing.T) {
		roundTrip(t, Int8Schema(), int8(-5), pulsar.INT8, func(a, b int8) bool { return a == b })
	})
	t.Run("int16", func(t *testing.T) {
		roundTrip(t, Int16Schema(), int16(-300), pulsar.INT16, func(a, b int16) bool { return a == b })
	})
	t.Run("int32", func(t *testing.T) {
		roundTrip(t, Int32Schema(), int32(-70000), pulsar.INT32, func(a, b int32) bool { return a == b })
	})
	t.Run("int64", func(t *testing.T) {
		roundTrip(t, Int64Schema(), int64(1<<40), pulsar.INT64, func(a, b int64) bool { return a == b })
	})
	t.Run("bool", func(t *testing.T) {
		roundTrip(t, BoolSchema(), true, pulsar.BOOLEAN, func(a, b bool) bool { return a == b })
	})
	t.Run("float32", func(t *testing.T) {
		roundTrip(t, Float32Schema(), float32(1.25), pulsar.FLOAT, func(a, b float32) bool { return a == b })
	})
	t.Run("string", func(t *testing.T) {
		roundTrip(t, StringSchema(), "héllo", pulsar.STRING, func(a, b string) bool { return a == b })
	})
	t.Run("float64", func(t *testing.T) {
		roundTrip(t, Float64Schema(), 3.5, pulsar.DOUBLE, func(a, b float64) bool { return a == b })
	})
	t.Run("bytes", func(t *testing.T) {
		roundTrip(t, BytesSchema(), []byte{1, 2}, pulsar.BYTES, bytes.Equal)
	})
	t.Run("json", func(t *testing.T) {
		s, err := JSONSchema[schemaTestJSON](schemaTestAvroDef)
		require.NoError(t, err)
		roundTrip(t, s, schemaTestJSON{ID: 7, Name: "x"}, pulsar.JSON,
			func(a, b schemaTestJSON) bool { return a == b })
	})
	t.Run("avro", func(t *testing.T) {
		s, err := AvroSchema[schemaTestJSON](schemaTestAvroDef)
		require.NoError(t, err)
		roundTrip(t, s, schemaTestJSON{ID: 7, Name: "x"}, pulsar.AVRO,
			func(a, b schemaTestJSON) bool { return a == b })
	})
	t.Run("protoNative", func(t *testing.T) {
		s, err := ProtoNativeSchema[*pb.Test]()
		require.NoError(t, err)
		roundTrip(t, s, &pb.Test{Num: 1, Msf: "Pulsar"}, pulsar.ProtoNative,
			func(a, b *pb.Test) bool { return proto.Equal(a, b) })
	})
	t.Run("protobuf", func(t *testing.T) {
		s, err := ProtobufSchema[*pb.Test](schemaTestProtoDef)
		require.NoError(t, err)
		roundTrip(t, s, &pb.Test{Num: 1, Msf: "Pulsar"}, pulsar.PROTOBUF,
			func(a, b *pb.Test) bool { return proto.Equal(a, b) })
	})
}

// TestBytesSchemaEncodeCopies covers the payload that BytesSchema encodes: it is a copy, which the
// caller's later writes to its slice do not change; nil stays nil.
func TestBytesSchemaEncodeCopies(t *testing.T) {
	s := BytesSchema()
	v := []byte{1, 2, 3}
	b, err := s.encode(v)
	require.NoError(t, err)
	assert.Equal(t, []byte{1, 2, 3}, b)
	v[0] = 9
	assert.Equal(t, []byte{1, 2, 3}, b, "the payload does not share the caller's array")

	b, err = s.encode(nil)
	require.NoError(t, err)
	assert.Nil(t, b)
	b, err = s.encode([]byte{})
	require.NoError(t, err)
	assert.Equal(t, []byte{}, b, "an empty value stays empty, not nil")
}

const schemaTestProtoDef = "{\"type\":\"record\",\"name\":\"Example\",\"namespace\":\"test\"," +
	"\"fields\":[{\"name\":\"num\",\"type\":\"int\"},{\"name\":\"msf\",\"type\":\"string\"}]}"

// valueProtoMessage satisfies proto.Message with a struct type, which a protobuf schema rejects:
// it decodes into a new message of the type that T points to.
type valueProtoMessage struct{ *pb.Test }

// TestSchemaConstructorsRejectBadDefinitions covers the constructors that take a definition or a
// message type: a bad one fails with ErrInvalidConfiguration instead of exiting the process.
func TestSchemaConstructorsRejectBadDefinitions(t *testing.T) {
	const bad = "{not a schema"
	_, err := JSONSchema[schemaTestJSON](bad)
	assert.ErrorIs(t, err, ErrInvalidConfiguration, "JSON")
	_, err = AvroSchema[schemaTestJSON](bad)
	assert.ErrorIs(t, err, ErrInvalidConfiguration, "Avro")
	_, err = ProtobufSchema[*pb.Test](bad)
	assert.ErrorIs(t, err, ErrInvalidConfiguration, "Protobuf")
	assert.NotPanics(t, func() {
		_, err = ProtoNativeSchema[valueProtoMessage]()
	})
	assert.ErrorIs(t, err, ErrInvalidConfiguration, "ProtoNative of a type that is not a pointer")
}

// TestProtoNativeSchemaMatchesV4 checks that the definition ProtoNativeSchema registers is the one
// v4 builds for the same message. The descriptors may come in any order.
func TestProtoNativeSchemaMatchesV4(t *testing.T) {
	s, err := ProtoNativeSchema[*pb.Test]()
	require.NoError(t, err)
	got := protoNativeData(t, s.v4Schema())
	want := protoNativeData(t, pulsar.NewProtoNativeSchemaWithMessage(&pb.Test{}, nil))
	assert.Equal(t, want.RootMessageTypeName, got.RootMessageTypeName)
	assert.Equal(t, want.RootFileDescriptorName, got.RootFileDescriptorName)
	assert.ElementsMatch(t, protoFiles(t, want.FileDescriptorSet), protoFiles(t, got.FileDescriptorSet))
}

func protoNativeData(t *testing.T, s pulsar.Schema) pulsar.ProtoNativeSchemaData {
	t.Helper()
	info := s.GetSchemaInfo()
	require.Equal(t, pulsar.ProtoNative, info.Type)
	var data pulsar.ProtoNativeSchemaData
	require.NoError(t, json.Unmarshal([]byte(info.Schema), &data))
	return data
}

// protoFiles returns the serialized file descriptors of a FileDescriptorSet.
func protoFiles(t *testing.T, set []byte) []string {
	t.Helper()
	var fds descriptorpb.FileDescriptorSet
	require.NoError(t, proto.Unmarshal(set, &fds))
	files := make([]string, 0, len(fds.File))
	for _, f := range fds.File {
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(f)
		require.NoError(t, err)
		files = append(files, string(b))
	}
	return files
}
