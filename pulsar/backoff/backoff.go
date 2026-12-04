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

package backoff

import (
	"math/rand"
	"time"
)

// Policy parameterize the following options in the reconnection logic to
// allow users to customize the reconnection logic (minBackoff, maxBackoff and jitterPercentage)
type Policy interface {
	// Next returns the delay to wait before next retry
	Next() time.Duration

	// IsMaxBackoffReached evaluates if the max number of retries is reached
	IsMaxBackoffReached() bool

	// Reset the backoff to the initial state
	Reset()
}

const (
	minBackoff        = 100 * time.Millisecond
	defaultMaxBackoff = 60 * time.Second
)

// DefaultBackoff computes the delay before retrying an action.
// It uses an exponential backoff with jitter. The jitter represents up to 20 percents of the delay.
type DefaultBackoff struct {
	backoff    time.Duration
	maxBackoff time.Duration
	rnd        *rand.Rand
}

func NewDefaultBackoff() Policy {
	return newDefaultBackoff(0, 0)
}

func NewDefaultBackoffWithInitialBackOff(backoff time.Duration) Policy {
	return newDefaultBackoff(backoff, 0)
}

// NewDefaultBackoffWithInitialAndMaxBackOff returns a backoff whose delay doubles
// from the initial one, up to maxBackoff plus jitter. A maxBackoff of zero or
// less keeps the default of 60s; one below 100ms is raised to 100ms.
func NewDefaultBackoffWithInitialAndMaxBackOff(initialBackoff, maxBackoff time.Duration) Policy {
	return newDefaultBackoff(initialBackoff, maxBackoff)
}

func newDefaultBackoff(initialBackoff, maxBackoff time.Duration) *DefaultBackoff {
	if maxBackoff <= 0 {
		maxBackoff = defaultMaxBackoff
	}
	if maxBackoff < minBackoff {
		maxBackoff = minBackoff
	}
	return &DefaultBackoff{
		backoff:    initialBackoff / 2,
		maxBackoff: maxBackoff,
		rnd:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Next returns the delay to wait before next retry
func (b *DefaultBackoff) Next() time.Duration {
	jitterPercentage := 0.2

	// Double the delay each time
	b.backoff += b.backoff
	if b.backoff.Nanoseconds() < minBackoff.Nanoseconds() {
		b.backoff = minBackoff
	} else if b.backoff.Nanoseconds() > b.maxBackoff.Nanoseconds() {
		b.backoff = b.maxBackoff
	}
	jitter := b.rnd.Float64() * float64(b.backoff) * jitterPercentage

	return b.backoff + time.Duration(jitter)
}

// IsMaxBackoffReached evaluates if the max number of retries is reached
func (b *DefaultBackoff) IsMaxBackoffReached() bool {
	return b.backoff >= b.maxBackoff
}

func (b *DefaultBackoff) Reset() {
	b.backoff = 0
}
