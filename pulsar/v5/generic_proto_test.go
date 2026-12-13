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
	"testing"

	pb "github.com/apache/pulsar-client-go/integration-tests/pb"
	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

func protoNativeDef(t *testing.T, set *descriptorpb.FileDescriptorSet, root, file string) []byte {
	t.Helper()
	b, err := proto.Marshal(set)
	require.NoError(t, err)
	def, err := json.Marshal(pulsar.ProtoNativeSchemaData{
		FileDescriptorSet: b, RootMessageTypeName: root, RootFileDescriptorName: file,
	})
	require.NoError(t, err)
	return def
}

func TestGenericDecodeProtoNative(t *testing.T) {
	s, err := ProtoNativeSchema[*pb.Test]()
	require.NoError(t, err)
	dec, err := newProtoNativeDecoder([]byte(s.v4Schema().GetSchemaInfo().Schema))
	require.NoError(t, err)

	payload, err := proto.Marshal(&pb.Test{
		Num: 1, Msf: "m",
		Foo:       &pb.Foo{Name: "f", Value: 2, Names: []string{"a", "b"}},
		HiContent: &pb.HiContent{Id: 3, Content: "c"},
	})
	require.NoError(t, err)
	rec, err := dec(payload, nil)
	require.NoError(t, err)

	require.Equal(t, SchemaTypeProtoNative, rec.SchemaType())
	require.Equal(t, []Field{{"num", 0}, {"msf", 1}, {"foo", 2}, {"hiContent", 3}}, rec.Fields())
	v, ok := rec.Field("num")
	require.True(t, ok)
	require.Equal(t, int32(1), v)
	v, _ = rec.Field("foo")
	foo, ok := v.(*GenericRecord)
	require.True(t, ok)
	names, _ := foo.Field("names")
	require.Equal(t, []any{"a", "b"}, names)
	v, _ = rec.Field("hiContent")
	hi, ok := v.(*GenericRecord)
	require.True(t, ok)
	id, _ := hi.Field("id")
	content, _ := hi.Field("content")
	require.Equal(t, int32(3), id)
	require.Equal(t, "c", content)
}

func kindsFileSet() *descriptorpb.FileDescriptorSet {
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	rep := descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	f := func(name string, num int32, typ descriptorpb.FieldDescriptorProto_Type,
		label *descriptorpb.FieldDescriptorProto_Label, typeName string) *descriptorpb.FieldDescriptorProto {
		fd := &descriptorpb.FieldDescriptorProto{
			Name: proto.String(name), Number: proto.Int32(num), Type: typ.Enum(), Label: label,
		}
		if typeName != "" {
			fd.TypeName = proto.String(typeName)
		}
		return fd
	}
	return &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{{
		Name:    proto.String("kinds.proto"),
		Package: proto.String("k"),
		Syntax:  proto.String("proto3"),
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name: proto.String("Color"),
			Value: []*descriptorpb.EnumValueDescriptorProto{
				{Name: proto.String("RED"), Number: proto.Int32(0)},
				{Name: proto.String("GREEN"), Number: proto.Int32(1)},
			},
		}},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Item"), Field: []*descriptorpb.FieldDescriptorProto{
				f("id", 1, descriptorpb.FieldDescriptorProto_TYPE_SINT64, opt, ""),
			}},
			{
				Name: proto.String("Root"),
				Field: []*descriptorpb.FieldDescriptorProto{
					f("color", 1, descriptorpb.FieldDescriptorProto_TYPE_ENUM, opt, ".k.Color"),
					f("other", 2, descriptorpb.FieldDescriptorProto_TYPE_ENUM, opt, ".k.Color"),
					f("counts", 3, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, rep, ".k.Root.CountsEntry"),
					f("items", 4, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, rep, ".k.Item"),
					f("big", 5, descriptorpb.FieldDescriptorProto_TYPE_UINT64, opt, ""),
					f("data", 6, descriptorpb.FieldDescriptorProto_TYPE_BYTES, opt, ""),
					f("unset", 7, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, opt, ".k.Item"),
					f("flags", 8, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, rep, ".k.Root.FlagsEntry"),
					f("ratio", 9, descriptorpb.FieldDescriptorProto_TYPE_FLOAT, opt, ""),
					f("missing", 10, descriptorpb.FieldDescriptorProto_TYPE_INT32, opt, ""),
				},
				NestedType: []*descriptorpb.DescriptorProto{
					{
						Name:    proto.String("CountsEntry"),
						Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
						Field: []*descriptorpb.FieldDescriptorProto{
							f("key", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, opt, ""),
							f("value", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, opt, ""),
						},
					},
					{
						Name:    proto.String("FlagsEntry"),
						Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
						Field: []*descriptorpb.FieldDescriptorProto{
							f("key", 1, descriptorpb.FieldDescriptorProto_TYPE_UINT64, opt, ""),
							f("value", 2, descriptorpb.FieldDescriptorProto_TYPE_BOOL, opt, ""),
						},
					},
				},
			},
		},
	}}}
}

func TestGenericDecodeProtoNativeKinds(t *testing.T) {
	set := kindsFileSet()
	files, err := protodesc.NewFiles(set)
	require.NoError(t, err)
	d, err := files.FindDescriptorByName("k.Root")
	require.NoError(t, err)
	md := d.(protoreflect.MessageDescriptor)
	itemD := md.Fields().ByName("items").Message()

	msg := dynamicpb.NewMessage(md)
	msg.Set(md.Fields().ByName("color"), protoreflect.ValueOfEnum(1))
	msg.Set(md.Fields().ByName("other"), protoreflect.ValueOfEnum(7))
	counts := msg.Mutable(md.Fields().ByName("counts")).Map()
	counts.Set(protoreflect.ValueOfString("k").MapKey(), protoreflect.ValueOfInt64(1))
	flags := msg.Mutable(md.Fields().ByName("flags")).Map()
	flags.Set(protoreflect.ValueOfUint64(9).MapKey(), protoreflect.ValueOfBool(true))
	items := msg.Mutable(md.Fields().ByName("items")).List()
	for _, id := range []int64{5, 6} {
		it := dynamicpb.NewMessage(itemD)
		it.Set(itemD.Fields().ByName("id"), protoreflect.ValueOfInt64(id))
		items.Append(protoreflect.ValueOfMessage(it))
	}
	msg.Set(md.Fields().ByName("big"), protoreflect.ValueOfUint64(1<<63))
	msg.Set(md.Fields().ByName("data"), protoreflect.ValueOfBytes([]byte{1, 2}))
	msg.Set(md.Fields().ByName("ratio"), protoreflect.ValueOfFloat32(1.5))
	payload, err := proto.Marshal(msg)
	require.NoError(t, err)

	dec, err := newProtoNativeDecoder(protoNativeDef(t, set, "k.Root", "kinds.proto"))
	require.NoError(t, err)
	rec, err := dec(payload, nil)
	require.NoError(t, err)

	get := func(name string) any {
		v, ok := rec.Field(name)
		require.True(t, ok, name)
		return v
	}
	require.Len(t, rec.Fields(), 10)
	require.Equal(t, "GREEN", get("color"))
	require.Equal(t, int32(7), get("other"))
	require.Equal(t, map[any]any{"k": int64(1)}, get("counts"))
	require.Equal(t, map[any]any{uint64(9): true}, get("flags"))
	require.Equal(t, uint64(1<<63), get("big"))
	require.Equal(t, []byte{1, 2}, get("data"))
	require.Equal(t, float32(1.5), get("ratio"))
	require.Equal(t, int32(0), get("missing"))
	require.Nil(t, get("unset"))
	list, ok := get("items").([]any)
	require.True(t, ok)
	require.Len(t, list, 2)
	for i, want := range []int64{5, 6} {
		r, ok := list[i].(*GenericRecord)
		require.True(t, ok)
		id, _ := r.Field("id")
		require.Equal(t, want, id)
	}
}

func TestGenericDecodeProtoNativeBadDefinition(t *testing.T) {
	_, err := newProtoNativeDecoder([]byte("{not json"))
	require.Error(t, err)

	bad, err := json.Marshal(pulsar.ProtoNativeSchemaData{
		FileDescriptorSet: []byte{0xff, 0xff, 0xff}, RootMessageTypeName: "k.Root",
	})
	require.NoError(t, err)
	_, err = newProtoNativeDecoder(bad)
	require.Error(t, err)

	_, err = newProtoNativeDecoder(protoNativeDef(t, kindsFileSet(), "k.Nope", "kinds.proto"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "k.Nope")

	dec, err := newProtoNativeDecoder(protoNativeDef(t, kindsFileSet(), "k.Root", "kinds.proto"))
	require.NoError(t, err)
	_, err = dec([]byte{0x0a, 0x05, 'a'}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid PROTOBUF_NATIVE payload")
}
