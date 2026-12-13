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

import "fmt"

// SchemaType identifies the kind of schema a message was written with. The zero value is
// invalid.
type SchemaType int

// The schema types a generic consumer can report.
const (
	// SchemaTypeBytes is a raw byte payload.
	SchemaTypeBytes SchemaType = iota + 1
	// SchemaTypeString is a UTF-8 string.
	SchemaTypeString
	// SchemaTypeBool is a boolean.
	SchemaTypeBool
	// SchemaTypeInt8 is an 8-bit integer.
	SchemaTypeInt8
	// SchemaTypeInt16 is a 16-bit integer.
	SchemaTypeInt16
	// SchemaTypeInt32 is a 32-bit integer.
	SchemaTypeInt32
	// SchemaTypeInt64 is a 64-bit integer.
	SchemaTypeInt64
	// SchemaTypeFloat32 is a 32-bit IEEE 754 float.
	SchemaTypeFloat32
	// SchemaTypeFloat64 is a 64-bit IEEE 754 float.
	SchemaTypeFloat64
	// SchemaTypeJSON is a JSON document described by an Avro schema.
	SchemaTypeJSON
	// SchemaTypeAvro is an Avro record.
	SchemaTypeAvro
	// SchemaTypeProtoNative is a protobuf message described by a protobuf descriptor.
	SchemaTypeProtoNative
	// SchemaTypeKeyValue is a key/value pair whose sides have their own schemas.
	SchemaTypeKeyValue
)

var schemaTypeNames = map[SchemaType]string{
	SchemaTypeBytes:       "BYTES",
	SchemaTypeString:      "STRING",
	SchemaTypeBool:        "BOOLEAN",
	SchemaTypeInt8:        "INT8",
	SchemaTypeInt16:       "INT16",
	SchemaTypeInt32:       "INT32",
	SchemaTypeInt64:       "INT64",
	SchemaTypeFloat32:     "FLOAT",
	SchemaTypeFloat64:     "DOUBLE",
	SchemaTypeJSON:        "JSON",
	SchemaTypeAvro:        "AVRO",
	SchemaTypeProtoNative: "PROTOBUF_NATIVE",
	SchemaTypeKeyValue:    "KEY_VALUE",
}

// String returns the Pulsar name of the schema type, such as "STRING" or "KEY_VALUE". A value
// that is not a schema type prints as "SchemaType(<n>)".
func (t SchemaType) String() string {
	if n, ok := schemaTypeNames[t]; ok {
		return n
	}
	return fmt.Sprintf("SchemaType(%d)", int(t))
}

// Field describes one field of a record: its name and its position in the record's schema.
type Field struct {
	Name  string
	Index int
}

// KeyValue is a key/value pair. As the NativeObject of a KEY_VALUE GenericRecord it is a
// KeyValue[any, any] whose sides are each a primitive value or a *GenericRecord.
type KeyValue[K, V any] struct {
	Key   K
	Value V
}

// GenericRecord is a message decoded without a Go type, using the schema it was written with.
// Read it according to SchemaType:
//   - for a primitive type (BYTES, STRING, BOOLEAN, INT8 ... DOUBLE) NativeObject is the value
//     and there are no fields;
//   - for KEY_VALUE NativeObject is a KeyValue[any, any]; each side is the primitive value, a
//     *GenericRecord for a structured side, or nil for a null side;
//   - for a structured record (AVRO, JSON, PROTOBUF_NATIVE) use Fields and Field.
//
// AutoConsumeSchema makes these records. Each one shows the schema version its message was
// written with, so the records of one topic can differ in their fields. A message with no schema
// version is a BYTES record. A SEPARATED key/value message takes its key from the message key, which
// is decoded from base64 when the producer sent it that way. A record holds copies of the payload
// and the key, never the receive buffer. Message.Value fails with ErrNotSupported for a PROTOBUF
// writer schema and for Java's date and time types, and with an http:// or https:// service URL
// also for KEY_VALUE.
type GenericRecord struct {
	typ    SchemaType
	fields []Field
	values map[string]any
	native any
}

// newRecord builds a structured record with the given fields and values by field name.
func newRecord(typ SchemaType, fields []Field, values map[string]any) *GenericRecord {
	return &GenericRecord{typ: typ, fields: fields, values: values}
}

// newPrimitiveRecord builds a record with no fields whose native object is v.
func newPrimitiveRecord(typ SchemaType, v any) *GenericRecord {
	return &GenericRecord{typ: typ, native: v}
}

// SchemaType returns the type of the schema the message was written with.
func (r *GenericRecord) SchemaType() SchemaType { return r.typ }

// Fields returns a copy of the record's fields in schema order. It is nil for a record that has
// no fields, such as a primitive or a KEY_VALUE.
func (r *GenericRecord) Fields() []Field {
	if r.fields == nil {
		return nil
	}
	return append([]Field(nil), r.fields...)
}

// Field returns the value of the named field. The boolean is false when the record has no such
// field, which is always the case for a primitive or a KEY_VALUE.
//
// The Go type of a value depends on the writer schema:
//   - AVRO: boolean is bool, int is int32, long is int64, float is float32, double is float64,
//     string is string, bytes and fixed are []byte, enum is its symbol as a string, array is
//     []any, map is map[string]any, record is *GenericRecord, null is nil, and a union is the
//     value of the branch that was written. The logical types date, timestamp-* and
//     local-timestamp-* are time.Time, time-* is time.Duration and decimal is *big.Rat.
//   - JSON: an object is *GenericRecord, an integral number is int64, another number is float64,
//     a string is string, true and false are bool, an array is []any and null is nil. The fields
//     of the top-level record are those of the record definition, or the document's keys when the
//     definition is not a record; a nested object's fields are its keys in document order. Field
//     reads any key of the object.
//   - PROTOBUF_NATIVE: int32, sint32 and sfixed32 are int32; int64, sint64 and sfixed64 are
//     int64; uint32 and fixed32 are uint32; uint64 and fixed64 are uint64; float is float32;
//     double is float64; bool, string and bytes are bool, string and []byte; an enum is its
//     value's name, or an int32 for a number the definition does not name; a message is
//     *GenericRecord, or nil when unset; a repeated field is []any and a map is map[any]any.
func (r *GenericRecord) Field(name string) (any, bool) {
	v, ok := r.values[name]
	return v, ok
}

// NativeObject returns the decoded value: the Go value for a primitive ([]byte, string, bool,
// int8, int16, int32, int64, float32 or float64); a KeyValue[any, any] for KEY_VALUE, each side
// being either a primitive value or a *GenericRecord; the converted value for an AVRO or JSON
// root that is not a record; and nil for a structured record, which is read through Fields and
// Field.
func (r *GenericRecord) NativeObject() any { return r.native }
