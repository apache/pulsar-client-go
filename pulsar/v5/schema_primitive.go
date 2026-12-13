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
	"fmt"

	"github.com/apache/pulsar-client-go/pulsar"
)

// The integer and boolean codecs follow Java's wire format: integers are big-endian two's
// complement of exactly their width, a boolean is a single byte. The v4 client writes integers
// little-endian, so V5 does not use its serde for them.

func encodeInt16(v int16) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }

func decodeInt16(b []byte) (int16, error) {
	if len(b) != 2 {
		return 0, fmt.Errorf("invalid INT16 payload: got %d bytes, want 2", len(b))
	}
	return int16(binary.BigEndian.Uint16(b)), nil
}

func encodeInt32(v int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }

func decodeInt32(b []byte) (int32, error) {
	if len(b) != 4 {
		return 0, fmt.Errorf("invalid INT32 payload: got %d bytes, want 4", len(b))
	}
	return int32(binary.BigEndian.Uint32(b)), nil
}

func encodeInt64(v int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(v)) }

func decodeInt64(b []byte) (int64, error) {
	if len(b) != 8 {
		return 0, fmt.Errorf("invalid INT64 payload: got %d bytes, want 8", len(b))
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

func encodeBool(v bool) []byte {
	if v {
		return []byte{1}
	}
	return []byte{0}
}

// decodeBool treats any non-zero byte as true, like Java.
func decodeBool(b []byte) (bool, error) {
	if len(b) != 1 {
		return false, fmt.Errorf("invalid BOOLEAN payload: got %d bytes, want 1", len(b))
	}
	return b[0] != 0, nil
}

var errInfoSchemaCodec = errors.New("schema only carries schema info; V5 encodes and decodes itself")

// v4InfoSchema is a v4 schema that only carries schema info. V5 does its own encoding and
// decoding, so Encode and Decode always fail.
type v4InfoSchema struct {
	info *pulsar.SchemaInfo
}

// newV4InfoSchema returns a v4 schema carrying just the given name and type. The info is kept by
// pointer because pulsar.SchemaInfo holds a sync.Once and must not be copied.
func newV4InfoSchema(name string, typ pulsar.SchemaType) pulsar.Schema {
	return &v4InfoSchema{info: &pulsar.SchemaInfo{Name: name, Type: typ}}
}

func (s *v4InfoSchema) Encode(interface{}) ([]byte, error) { return nil, errInfoSchemaCodec }
func (s *v4InfoSchema) Decode([]byte, interface{}) error   { return errInfoSchemaCodec }
func (s *v4InfoSchema) Validate([]byte) error              { return nil }
func (s *v4InfoSchema) GetSchemaInfo() *pulsar.SchemaInfo  { return s.info }
