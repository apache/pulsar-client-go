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
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

// fetchRecorder is a fake schema fetch that counts its calls and records their arguments.
type fetchRecorder struct {
	mu     sync.Mutex
	calls  int
	topics []string
	fn     func(call int, topic string, version []byte) (*internal.LookupSchema, error)
}

func (f *fetchRecorder) fetch(topic string, version []byte) (*internal.LookupSchema, error) {
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.topics = append(f.topics, topic)
	f.mu.Unlock()
	return f.fn(call, topic, version)
}

func (f *fetchRecorder) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func fixedSchema(typ internal.SchemaType) func(int, string, []byte) (*internal.LookupSchema, error) {
	return func(int, string, []byte) (*internal.LookupSchema, error) {
		return &internal.LookupSchema{SchemaType: typ}, nil
	}
}

// testVersion is a schema version as the broker numbers them: 8 bytes.
var testVersion = []byte{0, 0, 0, 0, 0, 0, 0, 1}

func autoMessage(f *fetchRecorder, v4 *fakeV4Message) *Message[*GenericRecord] {
	return newMessage(v4, MessageID{}, "topic://t/n/x", AutoConsumeSchema(), newWriterSchemas(f.fetch))
}

func TestAutoConsumeSchemaSubscribesAsAutoConsume(t *testing.T) {
	assert.Equal(t, pulsar.SchemaType(pb.Schema_AutoConsume), AutoConsumeSchema().v4Schema().GetSchemaInfo().Type)
}

func TestNewProducerRejectsAutoConsumeSchema(t *testing.T) {
	c, err := NewClient(ClientOptions{URL: "pulsar://127.0.0.1:1", Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	p, err := NewProducer(testContext(t), c, AutoConsumeSchema(), ProducerOptions{Topic: "topic://public/default/auto"})
	assert.Nil(t, p)
	assert.ErrorIs(t, err, ErrInvalidConfiguration)
}

func TestAutoConsumeWithoutSchemaVersionIsBytes(t *testing.T) {
	f := &fetchRecorder{fn: fixedSchema(internal.STRING)}
	payload := []byte("raw")
	for _, version := range [][]byte{nil, {}} {
		m := autoMessage(f, &fakeV4Message{payload: payload, version: version})
		rec, err := m.Value()
		require.NoError(t, err)
		assert.Equal(t, SchemaTypeBytes, rec.SchemaType())
		assert.Equal(t, []byte("raw"), rec.NativeObject())
	}
	// The record does not share the receive buffer.
	m := autoMessage(f, &fakeV4Message{payload: payload})
	rec, err := m.Value()
	require.NoError(t, err)
	payload[0] = 'X'
	assert.Equal(t, []byte("raw"), rec.NativeObject())
	assert.Equal(t, 0, f.count())
}

func TestAutoConsumeFetchesByTopicName(t *testing.T) {
	f := &fetchRecorder{fn: fixedSchema(internal.STRING)}
	m := autoMessage(f, &fakeV4Message{payload: []byte("v"), version: testVersion})
	rec, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, "v", rec.NativeObject())
	// The fake's own Topic() is the segment name.
	assert.Equal(t, []string{"topic://t/n/x"}, f.topics)
}

// runConcurrentValues starts n goroutines that call Value on a message of one version and topic of
// ws, waits until one of them is inside fetch (the fake signals entered), checks that no second
// fetch starts while it is in flight, then releases it. It returns the n results.
func runConcurrentValues(t *testing.T, f *fetchRecorder, ws *writerSchemas, entered, release chan struct{},
	n int) []error {
	t.Helper()
	errs := make([]error, n)
	vals := make([]any, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := newMessage(&fakeV4Message{payload: []byte("v"), version: testVersion}, MessageID{}, "topic://t/n/x",
				AutoConsumeSchema(), ws)
			rec, err := m.Value()
			errs[i] = err
			if err == nil {
				vals[i] = rec.NativeObject()
			}
		}()
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no fetch started")
	}
	assert.Never(t, func() bool { return f.count() > 1 }, 100*time.Millisecond, 5*time.Millisecond)
	close(release)
	wg.Wait()
	for i := range n {
		if errs[i] == nil {
			assert.Equal(t, "v", vals[i])
		}
	}
	return errs
}

func TestAutoConsumeFetchesOncePerTopicAndVersion(t *testing.T) {
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	f := &fetchRecorder{fn: func(int, string, []byte) (*internal.LookupSchema, error) {
		entered <- struct{}{}
		<-release
		return &internal.LookupSchema{SchemaType: internal.STRING}, nil
	}}
	errs := runConcurrentValues(t, f, newWriterSchemas(f.fetch), entered, release, 8)
	for _, err := range errs {
		assert.NoError(t, err)
	}
	assert.Equal(t, 1, f.count())
}

func TestAutoConsumeConcurrentWaitersShareAFailedFetch(t *testing.T) {
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	f := &fetchRecorder{fn: func(call int, _ string, _ []byte) (*internal.LookupSchema, error) {
		if call == 1 {
			entered <- struct{}{}
			<-release
			return nil, internal.ErrRequestTimeOut
		}
		return &internal.LookupSchema{SchemaType: internal.STRING}, nil
	}}
	ws := newWriterSchemas(f.fetch)
	errs := runConcurrentValues(t, f, ws, entered, release, 8)
	for _, err := range errs {
		assert.ErrorIs(t, err, ErrTimeout)
	}
	assert.Equal(t, 1, f.count())

	m := newMessage(&fakeV4Message{payload: []byte("v"), version: testVersion}, MessageID{}, "topic://t/n/x",
		AutoConsumeSchema(), ws)
	rec, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, "v", rec.NativeObject())
	assert.Equal(t, 2, f.count())
}

func TestAutoConsumeRejectsAVersionThatIsNotEightBytes(t *testing.T) {
	f := &fetchRecorder{fn: fixedSchema(internal.STRING)}
	for _, version := range [][]byte{{1, 2, 3}, make([]byte, 9)} {
		m := autoMessage(f, &fakeV4Message{payload: []byte("v"), version: version})
		_, err := m.Value()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid schema version")
	}
	assert.Equal(t, 0, f.count())
}

func TestAutoConsumeFetchPanicLeavesTheKeyUsable(t *testing.T) {
	panicking := true
	f := &fetchRecorder{fn: func(int, string, []byte) (*internal.LookupSchema, error) {
		if panicking {
			panic("boom")
		}
		return &internal.LookupSchema{SchemaType: internal.STRING}, nil
	}}
	ws := newWriterSchemas(f.fetch)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { assert.Equal(t, "boom", recover()) }()
		_, _ = ws.decoder("topic://t/n/x", testVersion)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("decoder did not return after a panic")
	}

	panicking = false
	got := make(chan error, 1)
	go func() {
		dec, err := ws.decoder("topic://t/n/x", testVersion)
		if err == nil {
			_, err = dec([]byte("v"), nil)
		}
		got <- err
	}()
	select {
	case err := <-got:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the key is wedged after a panic")
	}
	assert.Equal(t, 2, f.count())
}

func TestAutoConsumeSameVersionOnTwoTopics(t *testing.T) {
	f := &fetchRecorder{fn: func(_ int, topic string, _ []byte) (*internal.LookupSchema, error) {
		if topic == "topic://t/n/a" {
			return &internal.LookupSchema{SchemaType: internal.STRING}, nil
		}
		return &internal.LookupSchema{SchemaType: internal.INT32}, nil
	}}
	ws := newWriterSchemas(f.fetch)
	version := make([]byte, schemaVersionLen)
	s := AutoConsumeSchema()
	msg := func(topic string) *Message[*GenericRecord] {
		v4 := &fakeV4Message{payload: []byte{0, 0, 0, 5}, version: version}
		return newMessage(v4, MessageID{}, topic, s, ws)
	}
	a, err := msg("topic://t/n/a").Value()
	require.NoError(t, err)
	b, err := msg("topic://t/n/b").Value()
	require.NoError(t, err)
	assert.Equal(t, SchemaTypeString, a.SchemaType())
	assert.Equal(t, "\x00\x00\x00\x05", a.NativeObject())
	assert.Equal(t, SchemaTypeInt32, b.SchemaType())
	assert.Equal(t, int32(5), b.NativeObject())
	assert.Equal(t, 2, f.count())
}

func TestAutoConsumeFetchErrorIsRetried(t *testing.T) {
	f := &fetchRecorder{fn: func(call int, _ string, _ []byte) (*internal.LookupSchema, error) {
		if call == 1 {
			return nil, internal.ErrRequestTimeOut
		}
		return &internal.LookupSchema{SchemaType: internal.STRING}, nil
	}}
	m := autoMessage(f, &fakeV4Message{payload: []byte("v"), version: testVersion})
	_, err := m.Value()
	assert.ErrorIs(t, err, ErrTimeout)
	rec, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, "v", rec.NativeObject())
	assert.Equal(t, 2, f.count())
}

func TestAutoConsumeUnsupportedTypeIsCached(t *testing.T) {
	f := &fetchRecorder{fn: fixedSchema(internal.PROTOBUF)}
	m := autoMessage(f, &fakeV4Message{payload: []byte("v"), version: testVersion})
	for range 2 {
		_, err := m.Value()
		assert.ErrorIs(t, err, ErrNotSupported)
	}
	assert.Equal(t, 1, f.count())
}

func TestAutoConsumeSeparatedKeyValueUsesMessageKey(t *testing.T) {
	f := &fetchRecorder{fn: func(int, string, []byte) (*internal.LookupSchema, error) {
		return &internal.LookupSchema{
			SchemaType: internal.KeyValue,
			Data:       append(lp(nil), lp(nil)...),
			Properties: map[string]string{
				"key.schema.type":   "STRING",
				"value.schema.type": "STRING",
				"kv.encoding.type":  "SEPARATED",
			},
		}, nil
	}}
	m := autoMessage(f, &fakeV4Message{payload: []byte("v"), key: "k", version: testVersion})
	rec, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, KeyValue[any, any]{Key: "k", Value: "v"}, rec.NativeObject())

	// A message without a key has a null key side.
	m = autoMessage(f, &fakeV4Message{payload: []byte("v"), version: testVersion})
	rec, err = m.Value()
	require.NoError(t, err)
	assert.Equal(t, KeyValue[any, any]{Key: nil, Value: "v"}, rec.NativeObject())
}

// schemaLookup is a lookup service whose GetSchema is a fake; the rest is not implemented.
type schemaLookup struct {
	internal.LookupService
	fn func(topic string, version []byte) (*internal.LookupSchema, error)
}

func (l *schemaLookup) GetSchema(topic string, version []byte) (*internal.LookupSchema, error) {
	return l.fn(topic, version)
}

// newLookupClient returns a client whose writer schema fetches go to fn.
func newLookupClient(t *testing.T, fn func(string, []byte) (*internal.LookupSchema, error)) *Client {
	t.Helper()
	c, err := NewClient(ClientOptions{URL: "pulsar://127.0.0.1:1", Logger: quietLogger()})
	require.NoError(t, err)
	c.internals.LookupService = &schemaLookup{fn: fn}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func versionOf(n byte) []byte { return []byte{0, 0, 0, 0, 0, 0, 0, n} }

func TestAutoConsumeValueAfterCloseFailsWithoutFetching(t *testing.T) {
	var calls atomic.Int32
	c := newLookupClient(t, func(string, []byte) (*internal.LookupSchema, error) {
		calls.Add(1)
		return &internal.LookupSchema{SchemaType: internal.STRING}, nil
	})
	ws := newWriterSchemas(c.fetchWriterSchema)
	newMsg := func(v byte) *Message[*GenericRecord] {
		return newMessage(&fakeV4Message{payload: []byte("v"), version: versionOf(v)}, MessageID{}, "topic://t/n/x",
			AutoConsumeSchema(), ws)
	}
	// Version 1 is cached before Close.
	_, err := newMsg(1).Value()
	require.NoError(t, err)
	require.NoError(t, c.Close())

	rec, err := newMsg(1).Value()
	require.NoError(t, err, "a cached version still decodes after Close")
	assert.Equal(t, "v", rec.NativeObject())
	for range 2 {
		_, err = newMsg(2).Value()
		assert.ErrorIs(t, err, ErrAlreadyClosed)
	}
	assert.EqualValues(t, 1, calls.Load(), "no fetch after Close")
}

func TestClientCloseWaitsForWriterSchemaFetch(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	c := newLookupClient(t, func(string, []byte) (*internal.LookupSchema, error) {
		close(entered)
		<-release
		return &internal.LookupSchema{SchemaType: internal.STRING}, nil
	})
	valueDone := make(chan error, 1)
	go func() {
		_, err := newMessage(&fakeV4Message{payload: []byte("v"), version: versionOf(1)}, MessageID{}, "topic://t/n/x",
			AutoConsumeSchema(), newWriterSchemas(c.fetchWriterSchema)).Value()
		valueDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the fetch did not start")
	}
	closed := make(chan struct{})
	go func() {
		_ = c.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned while a fetch was in flight")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the fetch ended")
	}
	assert.NoError(t, <-valueDone)
}

// v4HTTPUnsupported is the error of v4's HTTP lookup service for a type it cannot map.
func v4HTTPUnsupported(typ string) error {
	return fmt.Errorf("unsupported schema type [%s] for topic: [ t ], schema version : [ 1 ]", typ)
}

func TestAutoConsumeHTTPUnsupportedTypeIsCachedAsNotSupported(t *testing.T) {
	f := &fetchRecorder{fn: func(int, string, []byte) (*internal.LookupSchema, error) {
		return nil, v4HTTPUnsupported("KEY_VALUE")
	}}
	ws := newWriterSchemas(f.fetch)
	for range 2 {
		_, err := ws.decoder("topic://t/n/x", testVersion)
		require.ErrorIs(t, err, ErrNotSupported)
		assert.Contains(t, err.Error(), "KEY_VALUE")
		assert.Contains(t, err.Error(), "pulsar://")
	}
	assert.Equal(t, 1, f.count())
}

func TestAutoConsumeOtherFetchErrorsAreStillRetried(t *testing.T) {
	f := &fetchRecorder{fn: func(int, string, []byte) (*internal.LookupSchema, error) {
		return nil, fmt.Errorf("schema not found for topic: [ t ]")
	}}
	ws := newWriterSchemas(f.fetch)
	for range 2 {
		_, err := ws.decoder("topic://t/n/x", testVersion)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrNotSupported)
	}
	assert.Equal(t, 2, f.count())
}

// TestAutoConsumeHTTPKeyValueAgainstV4 pins the message of v4's HTTP lookup service that
// httpUnsupportedSchema relies on, with the REST type name of a KEY_VALUE schema.
func TestAutoConsumeHTTPKeyValueAgainstV4(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"version":1,"type":"KEY_VALUE","timestamp":0,"data":"{}","properties":{}}`))
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(ClientOptions{URL: srv.URL, Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	m := newMessage(&fakeV4Message{payload: []byte("v"), version: testVersion}, MessageID{},
		"persistent://public/default/kv", AutoConsumeSchema(), newWriterSchemas(c.fetchWriterSchema))
	for range 2 {
		_, err = m.Value()
		require.ErrorIs(t, err, ErrNotSupported)
		assert.Contains(t, err.Error(), "KEY_VALUE")
	}
	assert.EqualValues(t, 1, requests.Load())
}

// TestConsumersDoNotShareWriterSchemas: the cache belongs to the consumer, so a topic that is
// deleted and created again does not decode with the schemas of its predecessor.
func TestConsumersDoNotShareWriterSchemas(t *testing.T) {
	var calls atomic.Int32
	c := newLookupClient(t, func(string, []byte) (*internal.LookupSchema, error) {
		calls.Add(1)
		return &internal.LookupSchema{SchemaType: internal.STRING}, nil
	})
	q1 := newQueueConsumer(c, AutoConsumeSchema(), QueueConsumerOptions{Topic: "topic://public/default/x"}, nil)
	q2 := newQueueConsumer(c, AutoConsumeSchema(), QueueConsumerOptions{Topic: "topic://public/default/x"}, nil)
	require.NotNil(t, q1.ws)
	require.NotSame(t, q1.ws, q2.ws)
	for _, ws := range []*writerSchemas{q1.ws, q1.ws, q2.ws} {
		_, err := ws.decoder("topic://public/default/x", testVersion)
		require.NoError(t, err)
	}
	assert.EqualValues(t, 2, calls.Load(), "one fetch per consumer")
}
