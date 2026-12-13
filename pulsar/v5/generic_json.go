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
	"io"

	"github.com/hamba/avro/v2"
)

// newJSONDecoder builds the decoder of a JSON writer schema definition. Decoding is driven by
// the document, so a definition that does not match the payload does not break it. The
// definition only names the top-level fields when it is an Avro record definition.
func newJSONDecoder(def []byte) (genericDecoder, error) {
	var defFields []string
	if schema, err := avro.ParseWithCache(string(def), "", &avro.SchemaCache{}); err == nil {
		if rs, ok := schema.(*avro.RecordSchema); ok {
			defFields = make([]string, 0, len(rs.Fields()))
			for _, f := range rs.Fields() {
				defFields = append(defFields, f.Name())
			}
		}
	}
	return func(payload, _ []byte) (*GenericRecord, error) {
		dec := json.NewDecoder(bytes.NewReader(payload))
		dec.UseNumber()
		v, err := readJSONValue(dec, defFields, 0)
		if err != nil {
			return nil, fmt.Errorf("invalid JSON payload: %w", err)
		}
		if _, err := dec.Token(); err != io.EOF {
			return nil, fmt.Errorf("invalid JSON payload: unexpected data after the document")
		}
		if rec, ok := v.(*GenericRecord); ok {
			return rec, nil
		}
		return newPrimitiveRecord(SchemaTypeJSON, v), nil
	}, nil
}

// readJSONValue reads one value. fieldNames, when not nil, are the field names of an object
// value instead of its keys. depth is the nesting of the value, counting arrays and objects.
func readJSONValue(dec *json.Decoder, fieldNames []string, depth int) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		if depth++; depth > maxGenericDepth {
			return nil, fmt.Errorf("nesting deeper than %d levels", maxGenericDepth)
		}
		if t == '{' {
			return readJSONObject(dec, fieldNames, depth)
		}
		arr := []any{}
		for dec.More() {
			v, err := readJSONValue(dec, nil, depth)
			if err != nil {
				return nil, err
			}
			arr = append(arr, v)
		}
		if _, err := dec.Token(); err != nil { // the closing ]
			return nil, err
		}
		return arr, nil
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i, nil
		}
		f, err := t.Float64()
		if err != nil {
			return nil, err
		}
		return f, nil
	default: // string, bool, nil
		return t, nil
	}
}

// readJSONObject reads the rest of an object whose '{' is consumed. A repeated key keeps its
// first position and its last value.
func readJSONObject(dec *json.Decoder, fieldNames []string, depth int) (*GenericRecord, error) {
	var keys []string
	values := map[string]any{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := kt.(string)
		if !ok {
			return nil, fmt.Errorf("unexpected object key %v", kt)
		}
		v, err := readJSONValue(dec, nil, depth)
		if err != nil {
			return nil, err
		}
		if _, dup := values[key]; !dup {
			keys = append(keys, key)
		}
		values[key] = v
	}
	if _, err := dec.Token(); err != nil { // the closing }
		return nil, err
	}
	if fieldNames != nil {
		keys = fieldNames
	}
	fields := make([]Field, len(keys))
	for i, k := range keys {
		fields[i] = Field{Name: k, Index: i}
	}
	return newRecord(SchemaTypeJSON, fields, values), nil
}
