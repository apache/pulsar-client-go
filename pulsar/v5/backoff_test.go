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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func within(t *testing.T, got, nominal time.Duration) {
	t.Helper()
	assert.GreaterOrEqual(t, got, time.Duration(float64(nominal)*0.95))
	assert.LessOrEqual(t, got, time.Duration(float64(nominal)*1.05))
}

func TestBackoff(t *testing.T) {
	b := newBackoff(100*time.Millisecond, 30*time.Second)
	within(t, b.next(), 100*time.Millisecond)
	within(t, b.next(), 200*time.Millisecond)
	within(t, b.next(), 400*time.Millisecond)
	for i := 0; i < 20; i++ {
		b.next()
	}
	within(t, b.next(), 30*time.Second)
	b.reset()
	within(t, b.next(), 100*time.Millisecond)
}
