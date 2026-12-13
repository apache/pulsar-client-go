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
	"encoding/json"
	"fmt"
	"math"

	"github.com/apache/pulsar-client-go/pulsar/internal"
)

// writerSchema is the schema a message was written with, as the broker stores it.
type writerSchema struct {
	typ   internal.SchemaType
	data  []byte
	props map[string]string
}

// genericDecoder decodes a payload into a record. key is the message key, nil when the message
// has none; only a SEPARATED key/value uses it.
type genericDecoder func(payload, key []byte) (*GenericRecord, error)

func unsupportedSchema(typ internal.SchemaType) error {
	msg := fmt.Sprintf("schema type %d is not supported by the generic decoder", int(typ))
	return newError(CategoryNotSupported, msg, nil)
}

// newGenericDecoder builds the decoder for a writer schema.
func newGenericDecoder(ws writerSchema) (genericDecoder, error) {
	switch ws.typ {
	case 0: // BYTES and NONE
		return primitiveDecoder(SchemaTypeBytes, func(b []byte) (any, error) { return append([]byte(nil), b...), nil }), nil
	case internal.STRING:
		return primitiveDecoder(SchemaTypeString, func(b []byte) (any, error) { return string(b), nil }), nil
	case internal.BOOLEAN:
		return primitiveDecoder(SchemaTypeBool, func(b []byte) (any, error) { return decodeBool(b) }), nil
	case internal.INT8:
		return primitiveDecoder(SchemaTypeInt8, func(b []byte) (any, error) {
			if len(b) != 1 {
				return nil, fmt.Errorf("invalid INT8 payload: got %d bytes, want 1", len(b))
			}
			return int8(b[0]), nil
		}), nil
	case internal.INT16:
		return primitiveDecoder(SchemaTypeInt16, func(b []byte) (any, error) { return decodeInt16(b) }), nil
	case internal.INT32:
		return primitiveDecoder(SchemaTypeInt32, func(b []byte) (any, error) { return decodeInt32(b) }), nil
	case internal.INT64:
		return primitiveDecoder(SchemaTypeInt64, func(b []byte) (any, error) { return decodeInt64(b) }), nil
	case internal.FLOAT:
		return primitiveDecoder(SchemaTypeFloat32, func(b []byte) (any, error) {
			if len(b) != 4 {
				return nil, fmt.Errorf("invalid FLOAT payload: got %d bytes, want 4", len(b))
			}
			return math.Float32frombits(binary.BigEndian.Uint32(b)), nil
		}), nil
	case internal.DOUBLE:
		return primitiveDecoder(SchemaTypeFloat64, func(b []byte) (any, error) {
			if len(b) != 8 {
				return nil, fmt.Errorf("invalid DOUBLE payload: got %d bytes, want 8", len(b))
			}
			return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
		}), nil
	case internal.KeyValue:
		return newKeyValueDecoder(ws)
	case internal.AVRO:
		return newAvroDecoder(ws.data)
	case internal.JSON:
		return newJSONDecoder(ws.data)
	case internal.ProtoNative:
		// Replaced by the PROTOBUF_NATIVE decoder in a later task.
		return nil, unsupportedSchema(ws.typ)
	default:
		// Includes PROTOBUF (3, protobuf described by an Avro definition) and Java's date and
		// time types (12 to 14 and 16 to 19).
		return nil, unsupportedSchema(ws.typ)
	}
}

func primitiveDecoder(typ SchemaType, decode func([]byte) (any, error)) genericDecoder {
	return func(payload, _ []byte) (*GenericRecord, error) {
		v, err := decode(payload)
		if err != nil {
			return nil, err
		}
		return newPrimitiveRecord(typ, v), nil
	}
}

// keyValueSideTypes maps the Java enum names used in KEY_VALUE properties to wire values.
var keyValueSideTypes = map[string]internal.SchemaType{
	"NONE":            0,
	"BYTES":           0,
	"STRING":          internal.STRING,
	"JSON":            internal.JSON,
	"PROTOBUF":        internal.PROTOBUF,
	"AVRO":            internal.AVRO,
	"BOOLEAN":         internal.BOOLEAN,
	"INT8":            internal.INT8,
	"INT16":           internal.INT16,
	"INT32":           internal.INT32,
	"INT64":           internal.INT64,
	"FLOAT":           internal.FLOAT,
	"DOUBLE":          internal.DOUBLE,
	"DATE":            12,
	"TIME":            13,
	"TIMESTAMP":       14,
	"KEY_VALUE":       internal.KeyValue,
	"INSTANT":         16,
	"LOCAL_DATE":      17,
	"LOCAL_TIME":      18,
	"LOCAL_DATE_TIME": 19,
	"PROTOBUF_NATIVE": internal.ProtoNative,
}

// splitKeyValueSchemaData splits [int32 keyLen][key][int32 valueLen][value].
func splitKeyValueSchemaData(data []byte) (key, value []byte, err error) {
	key, rest, err := readLengthPrefixed(data)
	if err != nil || key == nil {
		return nil, nil, fmt.Errorf("invalid KEY_VALUE schema data: key: %v", err)
	}
	value, _, err = readLengthPrefixed(rest)
	if err != nil || value == nil {
		return nil, nil, fmt.Errorf("invalid KEY_VALUE schema data: value: %v", err)
	}
	return key, value, nil
}

// readLengthPrefixed reads an int32 BE length and that many bytes. A length of -1 gives a nil
// slice; any other negative length or a length past the end is an error.
func readLengthPrefixed(b []byte) (field, rest []byte, err error) {
	if len(b) < 4 {
		return nil, nil, fmt.Errorf("truncated length")
	}
	n := int32(binary.BigEndian.Uint32(b))
	b = b[4:]
	if n == -1 {
		return nil, b, nil
	}
	if n < 0 || int64(n) > int64(len(b)) {
		return nil, nil, fmt.Errorf("invalid length %d with %d bytes left", n, len(b))
	}
	return b[:n:n], b[n:], nil
}

func newKeyValueDecoder(ws writerSchema) (genericDecoder, error) {
	keyData, valueData, err := splitKeyValueSchemaData(ws.data)
	if err != nil {
		return nil, err
	}
	keyDec, err := newKeyValueSideDecoder(ws.props, "key", keyData)
	if err != nil {
		return nil, err
	}
	valueDec, err := newKeyValueSideDecoder(ws.props, "value", valueData)
	if err != nil {
		return nil, err
	}

	separated := false
	switch enc := ws.props["kv.encoding.type"]; enc {
	case "", "INLINE":
	case "SEPARATED":
		separated = true
	default:
		return nil, fmt.Errorf("invalid KEY_VALUE encoding type %q", enc)
	}

	return func(payload, key []byte) (*GenericRecord, error) {
		k, v := key, payload
		if !separated {
			var rest []byte
			var err error
			if k, rest, err = readLengthPrefixed(payload); err != nil {
				return nil, fmt.Errorf("invalid KEY_VALUE payload: key: %v", err)
			}
			if v, _, err = readLengthPrefixed(rest); err != nil {
				return nil, fmt.Errorf("invalid KEY_VALUE payload: value: %v", err)
			}
		}
		var kv KeyValue[any, any]
		var err error
		if k != nil {
			if kv.Key, err = decodeSide(keyDec, k); err != nil {
				return nil, fmt.Errorf("invalid KEY_VALUE key: %w", err)
			}
		}
		if v != nil {
			if kv.Value, err = decodeSide(valueDec, v); err != nil {
				return nil, fmt.Errorf("invalid KEY_VALUE value: %w", err)
			}
		}
		return newPrimitiveRecord(SchemaTypeKeyValue, kv), nil
	}, nil
}

// newKeyValueSideDecoder builds the decoder of the "key" or "value" side from the properties.
func newKeyValueSideDecoder(props map[string]string, side string, data []byte) (genericDecoder, error) {
	typ := internal.SchemaType(0) // a missing side type means BYTES
	if name, ok := props[side+".schema.type"]; ok && name != "" {
		t, known := keyValueSideTypes[name]
		if !known {
			return nil, fmt.Errorf("invalid KEY_VALUE %s schema type %q", side, name)
		}
		typ = t
	}
	var sideProps map[string]string
	if raw := props[side+".schema.properties"]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &sideProps); err != nil {
			return nil, fmt.Errorf("invalid KEY_VALUE %s schema properties: %w", side, err)
		}
	}
	return newGenericDecoder(writerSchema{typ: typ, data: data, props: sideProps})
}

// decodeSide decodes one side of a key/value. A primitive side is its native value and a
// structured side is the record.
func decodeSide(dec genericDecoder, b []byte) (any, error) {
	r, err := dec(b, nil)
	if err != nil {
		return nil, err
	}
	switch r.typ {
	case SchemaTypeAvro, SchemaTypeJSON, SchemaTypeProtoNative:
		return r, nil
	}
	return r.NativeObject(), nil
}
