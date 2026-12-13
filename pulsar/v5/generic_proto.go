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
	"encoding/json"
	"fmt"

	"github.com/apache/pulsar-client-go/pulsar"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// newProtoNativeDecoder builds the decoder of a PROTOBUF_NATIVE writer schema definition: the
// JSON of pulsar.ProtoNativeSchemaData. The message type is built once, from the definition's
// file descriptor set.
func newProtoNativeDecoder(def []byte) (genericDecoder, error) {
	var data pulsar.ProtoNativeSchemaData
	if err := json.Unmarshal(def, &data); err != nil {
		return nil, fmt.Errorf("invalid PROTOBUF_NATIVE schema definition: %w", err)
	}
	set := &descriptorpb.FileDescriptorSet{}
	if err := proto.Unmarshal(data.FileDescriptorSet, set); err != nil {
		return nil, fmt.Errorf("invalid PROTOBUF_NATIVE file descriptor set: %w", err)
	}
	files, err := protodesc.NewFiles(set)
	if err != nil {
		return nil, fmt.Errorf("invalid PROTOBUF_NATIVE file descriptor set: %w", err)
	}
	d, err := files.FindDescriptorByName(protoreflect.FullName(data.RootMessageTypeName))
	if err != nil {
		return nil, fmt.Errorf("PROTOBUF_NATIVE root message %q not found: %w", data.RootMessageTypeName, err)
	}
	md, ok := d.(protoreflect.MessageDescriptor)
	if !ok {
		return nil, fmt.Errorf("PROTOBUF_NATIVE root %q is not a message", data.RootMessageTypeName)
	}
	typ := dynamicpb.NewMessageType(md)
	return func(payload, _ []byte) (*GenericRecord, error) {
		msg := typ.New().Interface()
		if err := proto.Unmarshal(payload, msg); err != nil {
			return nil, fmt.Errorf("invalid PROTOBUF_NATIVE payload: %w", err)
		}
		return protoMessageRecord(msg.ProtoReflect()), nil
	}, nil
}

// protoMessageRecord converts a message into a record whose fields are in declaration order.
// The recursion is bounded by proto.Unmarshal's default recursion limit, which already rejected
// a message nested deeper than that.
func protoMessageRecord(m protoreflect.Message) *GenericRecord {
	fds := m.Descriptor().Fields()
	fields := make([]Field, fds.Len())
	values := make(map[string]any, fds.Len())
	for i := 0; i < fds.Len(); i++ {
		fd := fds.Get(i)
		name := string(fd.Name())
		fields[i] = Field{Name: name, Index: i}
		switch {
		case fd.IsMap():
			values[name] = protoMapValue(m.Get(fd).Map(), fd)
		case fd.IsList():
			list := m.Get(fd).List()
			out := make([]any, list.Len())
			for j := range out {
				out[j] = protoValue(list.Get(j), fd)
			}
			values[name] = out
		case fd.Message() != nil && !m.Has(fd):
			values[name] = nil
		default:
			values[name] = protoValue(m.Get(fd), fd)
		}
	}
	return newRecord(SchemaTypeProtoNative, fields, values)
}

func protoMapValue(m protoreflect.Map, fd protoreflect.FieldDescriptor) map[any]any {
	out := make(map[any]any, m.Len())
	m.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		out[protoValue(k.Value(), fd.MapKey())] = protoValue(v, fd.MapValue())
		return true
	})
	return out
}

// protoValue converts a singular value of the field (or map key or value) fd.
func protoValue(v protoreflect.Value, fd protoreflect.FieldDescriptor) any {
	switch fd.Kind() {
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			return string(ev.Name())
		}
		return int32(v.Enum())
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return protoMessageRecord(v.Message())
	case protoreflect.BytesKind:
		return append([]byte(nil), v.Bytes()...)
	default:
		return v.Interface()
	}
}
