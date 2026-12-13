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
	"bytes"
	"sync"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// AutoConsumeSchema decodes each message with the schema it was written with, into a
// *GenericRecord, whatever the schema of the topic is. It can only be used by consumers: NewProducer
// fails with ErrInvalidConfiguration.
//
// The consumer subscribes with schema type AUTO_CONSUME, so that it is not checked against the
// schema registered on the topic. On a topic that has no schema yet, such a consumer does not
// register one.
//
// Value fetches the writer schema of a message from the broker the first time the client sees
// its schema version on a topic, and keeps it for the lifetime of the client. Value can therefore
// block, for up to the client's operation timeout, on the first message of each version. A failed
// fetch is not kept: the next call fetches again, and fails with a *Error that wraps the cause,
// such as ErrTimeout. A writer schema that cannot be decoded, such as PROTOBUF (the protobuf
// payload described by an Avro definition) or one of Java's date and time types, makes Value fail
// with ErrNotSupported; that failure is kept as well.
//
// A message that has no schema version, as one from a BYTES producer, decodes as a BYTES record of
// its payload, without a fetch. The record never shares memory with the receive buffer.
func AutoConsumeSchema() *Schema[*GenericRecord] {
	return &Schema[*GenericRecord]{
		v4: newV4InfoSchema("AutoConsume", pulsar.SchemaType(pb.Schema_AutoConsume)),
		encFn: func(*GenericRecord) ([]byte, error) {
			return nil, newError(CategoryInvalidConfiguration, "AutoConsumeSchema cannot encode values", nil)
		},
		decFn: func([]byte) (*GenericRecord, error) {
			return nil, newError(CategoryInvalidConfiguration, "AutoConsumeSchema needs the message to decode", nil)
		},
		decMsgFn:    decodeAutoConsume,
		consumeOnly: true,
	}
}

func decodeAutoConsume(m *Message[*GenericRecord]) (*GenericRecord, error) {
	payload := m.v4.Payload()
	version := m.v4.SchemaVersion()
	if len(version) == 0 {
		return newPrimitiveRecord(SchemaTypeBytes, bytes.Clone(payload)), nil
	}
	if m.ws == nil {
		return nil, newError(CategoryInvalidConfiguration, "the message has no writer schema cache", nil)
	}
	dec, err := m.ws.decoder(m.topic, version)
	if err != nil {
		return nil, err
	}
	return dec(payload, messageKeyBytes(m.v4))
}

// messageKeyBytes returns the key of m as bytes, nil when it has none. A key that the producer
// sent base64-encoded is decoded.
func messageKeyBytes(m pulsar.Message) []byte {
	if key, ok := v5bridge.MessageKeyBytes(m); ok {
		return key
	}
	if k := m.Key(); k != "" {
		return []byte(k)
	}
	return nil
}

// writerSchemaKey identifies a writer schema: schema versions count per topic.
type writerSchemaKey struct {
	topic   string
	version string
}

type writerSchemaEntry struct {
	done chan struct{} // closed once dec and err are set
	dec  genericDecoder
	err  error
}

// writerSchemas caches the decoders of the writer schemas that a client has seen.
type writerSchemas struct {
	fetch func(topic string, version []byte) (*internal.LookupSchema, error)

	mu      sync.Mutex
	entries map[writerSchemaKey]*writerSchemaEntry
}

func newWriterSchemas(fetch func(topic string, version []byte) (*internal.LookupSchema, error)) *writerSchemas {
	return &writerSchemas{fetch: fetch, entries: make(map[writerSchemaKey]*writerSchemaEntry)}
}

// decoder returns the decoder for the schema version of topic. One fetch runs per key at a time:
// concurrent calls wait for it and share its result. A failed fetch is not kept; a decoder that
// cannot be built is, with its error.
func (w *writerSchemas) decoder(topic string, version []byte) (genericDecoder, error) {
	key := writerSchemaKey{topic: topic, version: string(version)}
	w.mu.Lock()
	if e, ok := w.entries[key]; ok {
		w.mu.Unlock()
		<-e.done
		return e.dec, e.err
	}
	e := &writerSchemaEntry{done: make(chan struct{})}
	w.entries[key] = e
	w.mu.Unlock()

	lookup, err := w.fetch(topic, version)
	switch {
	case err != nil:
		e.err = fromV4Error(err)
	case lookup == nil:
		e.err = newError(CategoryUnknown, "the broker returned no schema", nil)
	default:
		e.dec, e.err = newGenericDecoder(writerSchema{typ: lookup.SchemaType, data: lookup.Data, props: lookup.Properties})
		if e.err != nil {
			e.dec = nil
		}
	}
	if err != nil || lookup == nil {
		w.mu.Lock()
		if w.entries[key] == e {
			delete(w.entries, key)
		}
		w.mu.Unlock()
	}
	close(e.done)
	return e.dec, e.err
}
