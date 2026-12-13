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
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/hamba/avro/v2"
)

// maxGenericDepth is the deepest nesting a generic decoder walks, as in encoding/json.
const maxGenericDepth = 10000

// newAvroDecoder builds the decoder of an AVRO writer schema definition. The definition is
// parsed with a fresh cache, because two versions of one topic usually redefine the same record
// name.
func newAvroDecoder(def []byte) (genericDecoder, error) {
	schema, err := avro.ParseWithCache(string(def), "", &avro.SchemaCache{})
	if err != nil {
		return nil, fmt.Errorf("invalid AVRO schema: %w", err)
	}
	return func(payload, _ []byte) (*GenericRecord, error) {
		r := avro.NewReader(nil, 0).Reset(payload)
		v := readAvro(r, schema, 0)
		if r.Error != nil {
			if errors.Is(r.Error, io.EOF) {
				return nil, fmt.Errorf("invalid AVRO payload: %w", io.ErrUnexpectedEOF)
			}
			return nil, fmt.Errorf("invalid AVRO payload: %w", r.Error)
		}
		if rec, ok := v.(*GenericRecord); ok {
			return rec, nil
		}
		return newPrimitiveRecord(SchemaTypeAvro, v), nil
	}, nil
}

// readAvro reads one value of the schema. Records, unions, arrays and maps are walked here so
// that records come out as *GenericRecord; the other nodes use Reader.ReadNext. Errors are left
// in r.Error, and the walk stops at the first one. depth counts the records, unions, arrays and
// maps being walked; past maxGenericDepth the payload is rejected, because a recursive schema
// lets the payload drive the recursion.
func readAvro(r *avro.Reader, schema avro.Schema, depth int) any {
	if r.Error != nil {
		return nil
	}
	switch schema.(type) {
	case *avro.RecordSchema, *avro.UnionSchema, *avro.ArraySchema, *avro.MapSchema:
		depth++
		if depth > maxGenericDepth {
			r.ReportError("Read", "nesting too deep")
			return nil
		}
	}
	switch s := schema.(type) {
	case *avro.NullSchema:
		// A null reads no bytes, inside a union or not; Reader.ReadNext has no case for it.
		return nil
	case *avro.RefSchema:
		return readAvro(r, s.Schema(), depth)
	case *avro.RecordSchema:
		fields := make([]Field, 0, len(s.Fields()))
		values := make(map[string]any, len(s.Fields()))
		for i, f := range s.Fields() {
			fields = append(fields, Field{Name: f.Name(), Index: i})
			values[f.Name()] = readAvro(r, f.Type(), depth)
		}
		return newRecord(SchemaTypeAvro, fields, values)
	case *avro.UnionSchema:
		idx := int(r.ReadLong())
		types := s.Types()
		if r.Error != nil {
			return nil
		}
		if idx < 0 || idx >= len(types) {
			r.ReportError("Read", "unknown union type")
			return nil
		}
		return readAvro(r, types[idx], depth)
	case *avro.ArraySchema:
		arr := []any{}
		for r.Error == nil {
			n, _ := r.ReadBlockHeader()
			if n == 0 || r.Error != nil {
				break
			}
			for i := int64(0); i < n && r.Error == nil; i++ {
				arr = append(arr, readAvro(r, s.Items(), depth))
			}
		}
		return arr
	case *avro.MapSchema:
		m := map[string]any{}
		for r.Error == nil {
			n, _ := r.ReadBlockHeader()
			if n == 0 || r.Error != nil {
				break
			}
			for i := int64(0); i < n && r.Error == nil; i++ {
				k := r.ReadString()
				m[k] = readAvro(r, s.Values(), depth)
			}
		}
		return m
	case *avro.FixedSchema:
		if s.Logical() != nil && s.Logical().Type() == avro.Decimal {
			return r.ReadNext(s) // *big.Rat
		}
		b := make([]byte, s.Size())
		r.Read(b)
		return b
	case *avro.EnumSchema:
		return r.ReadNext(s)
	}
	return normalizeAvroLeaf(r, schema)
}

// normalizeAvroLeaf reads a primitive node and maps it to the Go types of the generic record.
func normalizeAvroLeaf(r *avro.Reader, schema avro.Schema) any {
	if lts, ok := schema.(avro.LogicalTypeSchema); ok && lts.Logical() != nil && schema.Type() == avro.Long {
		// Reader.ReadNext leaves the local timestamps as raw longs.
		switch lts.Logical().Type() {
		case avro.LocalTimestampMillis:
			return time.UnixMilli(r.ReadLong()).UTC()
		case avro.LocalTimestampMicros:
			return time.UnixMicro(r.ReadLong()).UTC()
		}
	}
	v := r.ReadNext(schema)
	if i, ok := v.(int); ok {
		return int32(i)
	}
	return v
}
