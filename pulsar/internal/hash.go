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
	"sort"

	"github.com/spaolacci/murmur3"
)

// JavaStringHash and Java String.hashCode() equivalent
func JavaStringHash(s string) uint32 {
	var h uint32
	for i, size := 0, len(s); i < size; i++ {
		h = 31*h + uint32(s[i])
	}

	return h
}

// Murmur3_32Hash use Murmur3 hashing function
func Murmur3_32Hash(s string) uint32 {
	h := murmur3.New32()
	_, err := h.Write([]byte(s))
	if err != nil {
		return 0
	}
	// Maintain compatibility with values used in Java client
	return h.Sum32() & 0x7fffffff
}

// Murmur3_32Raw returns the unmasked 32-bit murmur3 hash (seed 0) of s.
func Murmur3_32Raw(s string) uint32 {
	h := murmur3.New32()
	_, err := h.Write([]byte(s))
	if err != nil {
		return 0
	}
	return h.Sum32()
}

// ScalableKeyHashes splits the raw murmur3 hash of key into the segment hash
// (high 16 bits) and the bucket hash (low 16 bits). It must match the Java
// ScalableTopicHashing implementation.
func ScalableKeyHashes(key string) (segmentHash, bucketHash uint16) {
	h := Murmur3_32Raw(key)
	return uint16(h >> 16), uint16(h)
}

// BucketOf returns the bucket index of bucketHash, i.e. the number of splits
// that are less than or equal to it. splits must be sorted ascending.
func BucketOf(splits []uint32, bucketHash uint16) int {
	return sort.Search(len(splits), func(i int) bool { return splits[i] > uint32(bucketHash) })
}
