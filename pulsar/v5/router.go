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
	"sort"
	"sync/atomic"

	"github.com/apache/pulsar-client-go/pulsar/internal"
)

var errNoCoveringSegment = errors.New("no active segment covers the key hash")

// segmentRouter picks the segment a message is published to. It must match
// the Java client: keyed messages on a scalable topic go to the segment whose
// range covers the high 16 bits of the raw murmur3 hash; keyed messages on a
// legacy layout use the v4 masked murmur3 hash modulo the segment count; keyless
// messages are spread round-robin.
type segmentRouter struct {
	next atomic.Uint64
}

func (r *segmentRouter) route(key string, l *segmentLayout) (int64, error) {
	n := len(l.active)
	if n == 0 {
		return 0, errNoCoveringSegment
	}
	if key == "" {
		return l.active[(r.next.Add(1)-1)%uint64(n)].id, nil
	}
	if l.allLegacy() {
		// Match Java routeModN: pick the segment whose id equals the partition.
		p := int64(internal.Murmur3_32Hash(key) % uint32(n))
		if _, ok := l.activeByID(p); !ok {
			return 0, errNoCoveringSegment
		}
		return p, nil
	}
	segHash, _ := internal.ScalableKeyHashes(key)
	i := sort.Search(n, func(i int) bool { return l.active[i].hashEnd >= segHash })
	if i == n || l.active[i].hashStart > segHash {
		return 0, errNoCoveringSegment
	}
	return l.active[i].id, nil
}
