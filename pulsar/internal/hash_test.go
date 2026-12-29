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

package internal

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

type testProvider struct {
	str string

	hash uint32
}

// Expected values come from JavaStringHash in v0.21.0.
var javaHashValues = []testProvider{
	{"", 0x0},
	{"hello", 0x5e918d2},
	{"test", 0x364492},
	{"order-0", 0xb80cf171},
	{"9e3779b1-8d4a-4f6b-9e2c-000000009e37", 0xae530399},
	{"Ünïcødé-0", 0x7e581736},
	{"€", 0x360cc},
}

// Expected values come from the Java client's JavaStringHash.makeHash in Pulsar 4.0.14.
var javaCompatibleHashValues = []testProvider{
	{"", 0x0},
	{"hello", 0x5e918d2},
	{"test", 0x364492},
	// String.hashCode() of these keys is negative, so the Java client clears the sign bit.
	{"order-0", 0x380cf171},
	{"9e3779b1-8d4a-4f6b-9e2c-000000009e37", 0x2e530399},
	// Java hashes UTF-16 code units, so a non-ASCII key does not hash by its UTF-8 bytes.
	{"Ünïcødé-0", 0x27496e3a},
	{"€", 0x20ac},
	{"日本語", 0x18b8997},
	// U+1F600 is a surrogate pair in UTF-16.
	{"key-😀", 0x3c788791},
	// A lone byte that is not valid UTF-8 hashes as U+FFFD, as in the Java client's makeHash(byte[]).
	{"\xff", 0xfffd},
}

var murmurHashValues = []testProvider{
	{"", 0x0},
	{"hello", 0x248bfa47},
	{"test", 0x3a6bd213},
}

func TestJavaHash(t *testing.T) {
	for _, javaHashValue := range javaHashValues {
		p := javaHashValue
		t.Run(p.str, func(t *testing.T) {
			assert.Equal(t, p.hash, JavaStringHash(p.str))
		})
	}
}

func TestJavaCompatibleHash(t *testing.T) {
	for _, javaCompatibleHashValue := range javaCompatibleHashValues {
		p := javaCompatibleHashValue
		t.Run(p.str, func(t *testing.T) {
			assert.Equal(t, p.hash, JavaCompatibleStringHash(p.str))
		})
	}
}

func TestMurmurHash(t *testing.T) {
	for _, murmurHashValue := range murmurHashValues {
		p := murmurHashValue
		t.Run(p.str, func(t *testing.T) {
			assert.Equal(t, p.hash, Murmur3_32Hash(p.str))
		})
	}
}
