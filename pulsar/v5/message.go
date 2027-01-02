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
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// Message is a message received from a scalable topic.
type Message[T any] struct {
	v4     pulsar.Message
	id     MessageID
	topic  string
	schema *Schema[T]
	// ws caches the writer schemas of its consumer, for AutoConsumeSchema.
	ws  *writerSchemas
	seq int64
	// source is the segment of a checkpoint consumer that the message was read from, whose
	// position the message moves once received; nil for the other consumers.
	source *checkpointSegment
	// resume is the position that a checkpoint consumer holds for source once the message, and no
	// later one of source, is received; nil for the other consumers.
	resume pulsar.MessageID
}

func newMessage[T any](m pulsar.Message, id MessageID, topic string, s *Schema[T], ws *writerSchemas) *Message[T] {
	seq, _ := v5bridge.MessageSequenceID(m)
	return &Message[T]{v4: m, id: id, topic: topic, schema: s, ws: ws, seq: seq}
}

// Value decodes the payload with the consumer's schema on every call. A decode
// error does not affect Payload or the consumer. With AutoConsumeSchema, the message is decoded
// with the schema it was written with, and the first call for a schema version of a topic may
// block while the client fetches it; see AutoConsumeSchema.
func (m *Message[T]) Value() (T, error) {
	if m.schema.decMsgFn != nil {
		return m.schema.decMsgFn(m)
	}
	return m.schema.decode(m.v4.Payload())
}

// Payload returns the raw message payload.
func (m *Message[T]) Payload() []byte { return m.v4.Payload() }

// ID returns the message id.
func (m *Message[T]) ID() MessageID { return m.id }

// Key returns the message key; "" means keyless.
func (m *Message[T]) Key() string { return m.v4.Key() }

// Properties returns the message properties.
func (m *Message[T]) Properties() map[string]string { return m.v4.Properties() }

// PublishTime returns the time the broker received the message.
func (m *Message[T]) PublishTime() time.Time { return m.v4.PublishTime() }

// EventTime returns the application event time; zero if unset.
func (m *Message[T]) EventTime() time.Time {
	t := m.v4.EventTime()
	// v4 reports an unset event time as the Unix epoch.
	if t.UnixMilli() == 0 {
		return time.Time{}
	}
	return t
}

// SequenceID returns the producer sequence id of the message.
func (m *Message[T]) SequenceID() int64 { return m.seq }

// ProducerName returns the name of the producer that published the message.
func (m *Message[T]) ProducerName() string { return m.v4.ProducerName() }

// Topic returns the resolved topic name, never a segment topic.
func (m *Message[T]) Topic() string { return m.topic }

// RedeliveryCount returns how many times the message has been redelivered.
func (m *Message[T]) RedeliveryCount() uint32 { return m.v4.RedeliveryCount() }

// Size returns the payload length in bytes.
func (m *Message[T]) Size() int { return len(m.v4.Payload()) }

// ReplicatedFrom returns the source cluster for a replicated message.
func (m *Message[T]) ReplicatedFrom() string { return m.v4.GetReplicatedFrom() }
