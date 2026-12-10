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
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDagWatchAgainstBroker(t *testing.T) {
	c := newTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	w := newDagWatch(depsFrom(c), newTopicName(t, "dagwatch"), true, nil)
	defer w.close()
	l, err := w.start(ctx)
	require.NoError(t, err)
	require.Len(t, l.active, 1)
	assert.Equal(t, uint16(0x0000), l.active[0].hashStart)
	assert.Equal(t, uint16(0xFFFF), l.active[0].hashEnd)
	assert.True(t, strings.HasPrefix(w.resolvedTopic(), "topic://"), w.resolvedTopic())
}
