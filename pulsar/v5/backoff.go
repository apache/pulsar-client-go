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
	"math/rand"
	"time"
)

// backoff produces exponentially growing delays with +/-5% jitter. It is not
// safe for concurrent use.
type backoff struct {
	initial, limit, cur time.Duration
}

func newBackoff(initial, limit time.Duration) *backoff {
	return &backoff{initial: initial, limit: limit, cur: initial}
}

// next returns the current delay with jitter and doubles the nominal delay, up to max.
func (b *backoff) next() time.Duration {
	nominal := b.cur
	b.cur *= 2
	if b.cur > b.limit {
		b.cur = b.limit
	}
	jitter := 0.95 + rand.Float64()*0.10 //nolint:gosec // jitter does not need crypto randomness
	return time.Duration(float64(nominal) * jitter)
}

func (b *backoff) reset() { b.cur = b.initial }
