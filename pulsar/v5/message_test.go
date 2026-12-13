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
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
)

// fakeV4Message embeds the interface so only the accessors under test are implemented.
type fakeV4Message struct {
	pulsar.Message
	payload []byte
	// epochEvent makes EventTime report the Unix epoch, as v4 does when unset.
	epochEvent bool
	key        string
	version    []byte
}

func (f *fakeV4Message) Payload() []byte               { return f.payload }
func (f *fakeV4Message) Key() string                   { return f.key }
func (f *fakeV4Message) SchemaVersion() []byte         { return f.version }
func (f *fakeV4Message) Properties() map[string]string { return map[string]string{"a": "b"} }
func (f *fakeV4Message) PublishTime() time.Time        { return time.Unix(100, 0) }
func (f *fakeV4Message) EventTime() time.Time {
	if f.epochEvent {
		return time.Unix(0, 0)
	}
	return time.Unix(50, 0)
}
func (f *fakeV4Message) ProducerName() string      { return "prod" }
func (f *fakeV4Message) RedeliveryCount() uint32   { return 3 }
func (f *fakeV4Message) GetReplicatedFrom() string { return "remote" }
func (f *fakeV4Message) Topic() string             { return "persistent://t/n/segment-topic" }

func TestMessageAccessors(t *testing.T) {
	id := newMessageID(7, nil)
	m := newMessage[int32](&fakeV4Message{payload: []byte{1, 2, 3}, key: "k"}, id, "topic://t/n/x", Int32Schema(), nil)

	_, err := m.Value()
	require.Error(t, err)
	assert.Equal(t, []byte{1, 2, 3}, m.Payload())
	assert.Equal(t, 3, m.Size())
	assert.Equal(t, "topic://t/n/x", m.Topic())
	assert.Equal(t, id, m.ID())
	assert.Equal(t, "k", m.Key())
	assert.Equal(t, map[string]string{"a": "b"}, m.Properties())
	assert.Equal(t, time.Unix(100, 0), m.PublishTime())
	assert.Equal(t, time.Unix(50, 0), m.EventTime())
	assert.Equal(t, "prod", m.ProducerName())
	assert.Equal(t, uint32(3), m.RedeliveryCount())
	assert.Equal(t, "remote", m.ReplicatedFrom())
	// A fake is not a real v4 message, so the bridge reports no sequence id.
	assert.Equal(t, int64(0), m.SequenceID())

	unset := newMessage[int32](&fakeV4Message{epochEvent: true}, id, "t", Int32Schema(), nil)
	assert.True(t, unset.EventTime().IsZero())

	enc, err := Int32Schema().encode(9)
	require.NoError(t, err)
	ok := newMessage[int32](&fakeV4Message{payload: enc}, id, "t", Int32Schema(), nil)
	v, err := ok.Value()
	require.NoError(t, err)
	assert.Equal(t, int32(9), v)
}
