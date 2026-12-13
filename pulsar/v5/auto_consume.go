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
	"errors"
	"fmt"
	"strings"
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
// Value fetches the writer schema of a message from the broker the first time its consumer sees
// that schema version on a topic, and keeps it for the lifetime of the consumer. The cache is not
// shared between consumers, so a topic that is deleted and created again, whose schema versions
// start from 0 again, is not decoded with the schemas of the old one. Value can block, for up to
// the client's operation timeout, on the first message of each version. Concurrent first calls for
// one version share a single fetch. After Client.Close, Value fails with ErrAlreadyClosed for a
// version that was not fetched before, and still decodes the ones that were.
//
// When the fetch fails, the call that made it and every call waiting on it return a *Error that
// wraps the cause, such as ErrTimeout, and the next call fetches again. A writer schema of an
// unsupported type, such as PROTOBUF (the protobuf payload described by an Avro definition) or one
// of Java's date and time types, makes Value fail with ErrNotSupported; one whose definition cannot
// be parsed gives a plain error. Both outcomes are kept for that topic and version. A schema
// version that is not 8 bytes, the size of a broker's, fails without a fetch.
//
// With an http:// or https:// service URL, a KEY_VALUE writer schema and Java's date and time
// writer types also fail with ErrNotSupported, which is kept the same way: use a pulsar:// service
// URL to decode them.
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

// schemaVersionLen is the size of a schema version: the broker numbers them with a big-endian long.
const schemaVersionLen = 8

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

// httpUnsupportedSchema turns the error of v4's HTTP lookup service for a writer schema type that
// it cannot map into a CategoryNotSupported error, and returns any other error unchanged.
//
// With an http(s):// service URL, v4 maps the type name of the REST response through a table that
// lacks KEY_VALUE (it has KEYVALUE, but the broker says KEY_VALUE) and Java's date and time types,
// and fails with a plain error that has no type or sentinel. That is a v4 limitation, and v4 is
// not changed here, so the error is recognized by the prefix of its message. The REST API also
// returns the data of a KEY_VALUE schema as JSON, which would not decode even with the table fixed.
func httpUnsupportedSchema(err error) error {
	const prefix = "unsupported schema type ["
	var v5err *Error
	if errors.As(err, &v5err) {
		return err
	}
	rest, ok := strings.CutPrefix(err.Error(), prefix)
	if !ok {
		return err
	}
	typ, _, ok := strings.Cut(rest, "]")
	if !ok {
		return err
	}
	return newError(CategoryNotSupported, fmt.Sprintf(
		"the writer schema type %s cannot be fetched over an HTTP service URL; use a pulsar:// service URL", typ), err)
}

// writerSchemas caches the decoders of the writer schemas that one consumer has seen. It is not
// shared: schema versions restart from 0 when a topic is deleted and created again.
type writerSchemas struct {
	fetch func(topic string, version []byte) (*internal.LookupSchema, error)

	mu      sync.Mutex
	entries map[writerSchemaKey]*writerSchemaEntry
}

func newWriterSchemas(fetch func(topic string, version []byte) (*internal.LookupSchema, error)) *writerSchemas {
	return &writerSchemas{fetch: fetch, entries: make(map[writerSchemaKey]*writerSchemaEntry)}
}

// decoder returns the decoder for the schema version of topic. One fetch runs per key at a time:
// concurrent calls wait for it and share its result. A failed fetch is not kept, unless the schema
// type cannot be fetched (ErrNotSupported); a decoder that cannot be built is kept, with its error.
// A version that is not 8 bytes, the size of a broker schema version, fails without a fetch.
func (w *writerSchemas) decoder(topic string, version []byte) (genericDecoder, error) {
	if len(version) != schemaVersionLen {
		return nil, fmt.Errorf("invalid schema version: %d bytes, want %d", len(version), schemaVersionLen)
	}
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

	// keep is whether the entry stays in the cache. It is false until the decoder is built, so a
	// panic in fetch or in the decoder's construction removes the entry and releases the waiters,
	// who see e.err (nil dec) and fail; the next call fetches again.
	keep := false
	defer func() {
		if !keep {
			w.mu.Lock()
			if w.entries[key] == e {
				delete(w.entries, key)
			}
			w.mu.Unlock()
			if e.err == nil {
				e.err = newError(CategoryUnknown, "the writer schema fetch did not complete", nil)
			}
		}
		close(e.done)
	}()

	lookup, err := w.fetch(topic, version)
	switch {
	case err != nil:
		err = httpUnsupportedSchema(err)
		e.err = fromV4Error(err)
		// A schema type that cannot be fetched stays so: keep the error, as for a decoder that
		// cannot be built, instead of asking the broker again on every call.
		keep = errors.Is(e.err, ErrNotSupported)
	case lookup == nil:
		e.err = newError(CategoryUnknown, "the broker returned no schema", nil)
	default:
		e.dec, e.err = newGenericDecoder(writerSchema{typ: lookup.SchemaType, data: lookup.Data, props: lookup.Properties})
		if e.err != nil {
			e.dec = nil
		}
		keep = true
	}
	return e.dec, e.err
}
