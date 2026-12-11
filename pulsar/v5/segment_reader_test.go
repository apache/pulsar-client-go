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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
)

func TestSegmentReaderOptions(t *testing.T) {
	cfg := readerConfig{
		name:              "r",
		receiverQueueSize: 77,
		decryption:        &MessageDecryptionInfo{},
		schema:            pulsar.NewStringSchema(nil),
	}
	start := pulsar.EarliestMessageID()

	legacy := segmentReaderOptions(cfg, readerSegment{id: 3, attachTopic: "persistent://t/n/x", legacy: true}, start)
	assert.Equal(t, "r-seg-3", legacy.Name)
	assert.Equal(t, "persistent://t/n/x", legacy.Topic)
	assert.Equal(t, start, legacy.StartMessageID)
	assert.False(t, legacy.StartMessageIDInclusive)
	assert.Equal(t, 77, legacy.ReceiverQueueSize)
	assert.Equal(t, segmentProperties(nil, true), legacy.Properties)
	assert.NotEmpty(t, legacy.Properties)
	assert.Equal(t, cfg.schema, legacy.Schema)

	plain := segmentReaderOptions(cfg, readerSegment{id: 4, attachTopic: "segment://t/n/x/0000-ffff-4"}, start)
	assert.Nil(t, plain.Properties)

	require.NotNil(t, legacy.Decryption)
	require.NotNil(t, plain.Decryption)
	assert.NotSame(t, legacy.Decryption, plain.Decryption)
	assert.NotSame(t, cfg.decryption, legacy.Decryption)
	assert.Equal(t, *cfg.decryption, *legacy.Decryption)

	cfg.decryption = nil
	assert.Nil(t, segmentReaderOptions(cfg, readerSegment{id: 4}, start).Decryption)
}
