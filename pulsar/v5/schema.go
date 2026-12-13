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
	"fmt"
	"maps"
	"reflect"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/apache/pulsar-client-go/pulsar"
)

// Schema describes how values of type T are encoded and decoded, and which
// schema is registered with the broker. It can only be created through the
// constructors in this package.
type Schema[T any] struct {
	v4    pulsar.Schema
	encFn func(T) ([]byte, error)
	decFn func([]byte) (T, error)
	// decMsgFn, when set, decodes a received message instead of decFn, for a schema that needs more
	// than the payload. Only AutoConsumeSchema sets it.
	decMsgFn func(*Message[T]) (T, error)
	// consumeOnly marks a schema that NewProducer refuses.
	consumeOnly bool
}

func (s *Schema[T]) v4Schema() pulsar.Schema { return s.v4 }

func (s *Schema[T]) encode(v T) ([]byte, error) { return s.encFn(v) }

func (s *Schema[T]) decode(b []byte) (T, error) { return s.decFn(b) }

// newReflectSchema builds a schema whose codec delegates to the v4 schema,
// passing a pointer to T when decoding.
func newReflectSchema[T any](v4 pulsar.Schema) *Schema[T] {
	return &Schema[T]{
		v4: v4,
		encFn: func(v T) ([]byte, error) {
			return v4.Encode(v)
		},
		decFn: func(b []byte) (T, error) {
			var v T
			err := v4.Decode(b, &v)
			return v, err
		},
	}
}

// BytesSchema passes payloads through unchanged. A value to publish is copied, so the caller may
// reuse its slice as soon as Send or SendAsync returns. Like Java's Schema.BYTES, it sends no
// schema info to the broker, so it is not checked against the schema registered on the topic.
func BytesSchema() *Schema[[]byte] {
	return &Schema[[]byte]{
		v4: pulsar.NewBytesSchema(nil),
		// A send can outlive the call that made it, when its ctx ends or it times out while a
		// segment producer still has it, so the payload must not share the caller's array.
		encFn: func(v []byte) ([]byte, error) { return bytes.Clone(v), nil },
		decFn: func(b []byte) ([]byte, error) { return b, nil },
	}
}

// StringSchema encodes strings as UTF-8.
func StringSchema() *Schema[string] {
	return &Schema[string]{
		v4:    pulsar.NewStringSchema(nil),
		encFn: func(v string) ([]byte, error) { return []byte(v), nil },
		decFn: func(b []byte) (string, error) { return string(b), nil },
	}
}

// BoolSchema encodes bool values as a single byte, like Java's BooleanSchema.
func BoolSchema() *Schema[bool] {
	return &Schema[bool]{
		v4:    newV4InfoSchema("Boolean", pulsar.BOOLEAN),
		encFn: func(v bool) ([]byte, error) { return encodeBool(v), nil },
		decFn: decodeBool,
	}
}

// Int8Schema encodes int8 values.
func Int8Schema() *Schema[int8] { return newReflectSchema[int8](pulsar.NewInt8Schema(nil)) }

// Int16Schema encodes int16 values as 2 big-endian bytes, like Java.
func Int16Schema() *Schema[int16] {
	return &Schema[int16]{
		v4:    pulsar.NewInt16Schema(nil),
		encFn: func(v int16) ([]byte, error) { return encodeInt16(v), nil },
		decFn: decodeInt16,
	}
}

// Int32Schema encodes int32 values as 4 big-endian bytes, like Java.
func Int32Schema() *Schema[int32] {
	return &Schema[int32]{
		v4:    pulsar.NewInt32Schema(nil),
		encFn: func(v int32) ([]byte, error) { return encodeInt32(v), nil },
		decFn: decodeInt32,
	}
}

// Int64Schema encodes int64 values as 8 big-endian bytes, like Java.
func Int64Schema() *Schema[int64] {
	return &Schema[int64]{
		v4:    pulsar.NewInt64Schema(nil),
		encFn: func(v int64) ([]byte, error) { return encodeInt64(v), nil },
		decFn: decodeInt64,
	}
}

// Float32Schema encodes float32 values.
func Float32Schema() *Schema[float32] { return newReflectSchema[float32](pulsar.NewFloatSchema(nil)) }

// Float64Schema encodes float64 values.
func Float64Schema() *Schema[float64] { return newReflectSchema[float64](pulsar.NewDoubleSchema(nil)) }

// JSONSchema encodes values of type T as JSON, registering the given Avro
// schema definition with the broker. It fails with ErrInvalidConfiguration if
// the definition is not a valid Avro schema.
func JSONSchema[T any](avroSchemaDef string) (*Schema[T], error) {
	v4, err := pulsar.NewJSONSchemaWithValidation(avroSchemaDef, nil)
	if err != nil {
		return nil, newError(CategoryInvalidConfiguration, "invalid JSON schema definition", err)
	}
	return newReflectSchema[T](v4), nil
}

// AvroSchema encodes values of type T as Avro using the given schema
// definition. It fails with ErrInvalidConfiguration if the definition is not a
// valid Avro schema.
func AvroSchema[T any](avroSchemaDef string) (*Schema[T], error) {
	v4, err := pulsar.NewAvroSchemaWithValidation(avroSchemaDef, nil)
	if err != nil {
		return nil, newError(CategoryInvalidConfiguration, "invalid Avro schema definition", err)
	}
	return newReflectSchema[T](v4), nil
}

// ProtobufSchema encodes protobuf messages, registering the given Avro schema
// definition with the broker. T must be a pointer to a generated message type.
// It fails with ErrInvalidConfiguration if the definition is not a valid Avro
// schema.
func ProtobufSchema[T proto.Message](avroSchemaDef string) (*Schema[T], error) {
	v4, err := pulsar.NewProtoSchemaWithValidation(avroSchemaDef, nil)
	if err != nil {
		return nil, newError(CategoryInvalidConfiguration, "invalid protobuf schema definition", err)
	}
	return newProtoSchema[T](v4), nil
}

// ProtoNativeSchema encodes protobuf messages and registers the native
// protobuf descriptor with the broker. T must be a pointer to a generated
// message type; it fails with ErrInvalidConfiguration otherwise.
func ProtoNativeSchema[T proto.Message]() (*Schema[T], error) {
	zero, err := newProtoMessage[T]()
	if err != nil {
		return nil, newError(CategoryInvalidConfiguration, "invalid protobuf message type", err)
	}
	def, err := protoNativeSchemaDef(zero)
	if err != nil {
		return nil, newError(CategoryInvalidConfiguration, "cannot describe the protobuf message type", err)
	}
	v4, err := pulsar.NewSchema(pulsar.ProtoNative, []byte(def), nil)
	if err != nil {
		return nil, newError(CategoryInvalidConfiguration, "invalid protobuf native schema", err)
	}
	return newProtoSchema[T](v4), nil
}

// protoNativeSchemaDef returns the schema definition that v4's
// NewProtoNativeSchemaWithMessage registers for m: the descriptors of the file
// of m and of the files it imports, with the names of m and of its file. v4
// exits the process when it cannot build the definition, so it is built here,
// where a failure is returned.
func protoNativeSchemaDef(m proto.Message) (string, error) {
	desc := m.ProtoReflect().Descriptor()
	files := make(map[string]*descriptorpb.FileDescriptorProto)
	collectFileDescriptors(desc.ParentFile(), files)
	set, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: slices.Collect(maps.Values(files))})
	if err != nil {
		return "", err
	}
	def, err := json.Marshal(pulsar.ProtoNativeSchemaData{
		FileDescriptorSet:      set,
		RootMessageTypeName:    string(desc.FullName()),
		RootFileDescriptorName: desc.ParentFile().Path(),
	})
	if err != nil {
		return "", err
	}
	return string(def), nil
}

// collectFileDescriptors adds the descriptor of f and of every file it
// imports, directly or not, to files, by path.
func collectFileDescriptors(f protoreflect.FileDescriptor, files map[string]*descriptorpb.FileDescriptorProto) {
	if _, ok := files[f.Path()]; ok {
		return
	}
	files[f.Path()] = protodesc.ToFileDescriptorProto(f)
	for i := 0; i < f.Imports().Len(); i++ {
		collectFileDescriptors(f.Imports().Get(i).FileDescriptor, files)
	}
}

func newProtoSchema[T proto.Message](v4 pulsar.Schema) *Schema[T] {
	return &Schema[T]{
		v4: v4,
		encFn: func(v T) ([]byte, error) {
			return proto.Marshal(v)
		},
		decFn: func(b []byte) (T, error) {
			m, err := newProtoMessage[T]()
			if err != nil {
				return m, err
			}
			if err := proto.Unmarshal(b, m); err != nil {
				var zero T
				return zero, err
			}
			return m, nil
		},
	}
}

// newProtoMessage allocates a new message of the element type of the pointer
// type T.
func newProtoMessage[T proto.Message]() (T, error) {
	var zero T
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Ptr {
		return zero, fmt.Errorf("pulsarv5: protobuf schema type %v must be a pointer to a message type", t)
	}
	m, ok := reflect.New(t.Elem()).Interface().(T)
	if !ok {
		return zero, fmt.Errorf("pulsarv5: cannot allocate protobuf message of type %v", t)
	}
	return m, nil
}
