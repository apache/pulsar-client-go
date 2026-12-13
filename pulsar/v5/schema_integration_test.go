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
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "github.com/apache/pulsar-client-go/integration-tests/pb"
	"github.com/apache/pulsar-client-go/pulsar"
)

// schemaTopic creates a scalable topic of 2 segments for a schema test.
func schemaTopic(t *testing.T, prefix string) string {
	t.Helper()
	topic := newTopicName(t, prefix)
	createScalableTopic(t, topic, 2)
	return topic
}

// schemaProducer creates a producer of topic that is closed when the test ends.
func schemaProducer[T any](ctx context.Context, t *testing.T, c *Client, s *Schema[T], topic string) *Producer[T] {
	t.Helper()
	p, err := NewProducer(ctx, c, s, ProducerOptions{Topic: topic})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// schemaQueue subscribes a queue consumer of topic at the earliest message. It is closed when the
// test ends.
func schemaQueue[T any](ctx context.Context, t *testing.T, c *Client, s *Schema[T], topic,
	sub string) *QueueConsumer[T] {
	t.Helper()
	q, err := SubscribeQueue(ctx, c, s, QueueConsumerOptions{
		Topic: topic, Subscription: sub, InitialPosition: SubscriptionPositionEarliest,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.Close() })
	return q
}

// receiveRecord receives one message from q and returns it with its record.
func receiveRecord(ctx context.Context, t *testing.T, q *QueueConsumer[*GenericRecord]) (*Message[*GenericRecord],
	*GenericRecord) {
	t.Helper()
	m, err := q.Receive(ctx)
	require.NoError(t, err)
	rec, err := m.Value()
	require.NoError(t, err)
	require.NotNil(t, rec)
	return m, rec
}

// sendOne sends value to p.
func sendOne[T any](ctx context.Context, t *testing.T, p *Producer[T], m *ProducerMessage[T]) {
	t.Helper()
	_, err := p.Send(ctx, m)
	require.NoError(t, err)
}

// roundTripOnTopic sends the values through a producer of s to a new topic and receives them with
// a consumer of s, and checks that they are equal. It returns the received messages.
func roundTripOnTopic[T any](t *testing.T, s *Schema[T], want []T, eq func(a, b T) bool) []*Message[T] {
	t.Helper()
	ctx := testContext(t)
	c := newTestClient(t)
	topic := schemaTopic(t, "schema-rt")
	q := schemaQueue(ctx, t, c, s, topic, "rt")
	p := schemaProducer(ctx, t, c, s, topic)
	for i, v := range want {
		sendOne(ctx, t, p, &ProducerMessage[T]{Key: fmt.Sprintf("k%d", i), Value: v})
	}
	var msgs []*Message[T]
	for len(msgs) < len(want) {
		m, err := q.Receive(ctx)
		require.NoError(t, err, "received %d of %d messages", len(msgs), len(want))
		msgs = append(msgs, m)
	}
	// The keys route to different segments, so the order across keys is not the send order.
	byKey := make(map[string]*Message[T], len(msgs))
	for _, m := range msgs {
		byKey[m.Key()] = m
	}
	require.Len(t, byKey, len(want))
	ordered := make([]*Message[T], len(want))
	for i, v := range want {
		m := byKey[fmt.Sprintf("k%d", i)]
		require.NotNil(t, m)
		got, err := m.Value()
		require.NoError(t, err)
		assert.True(t, eq(v, got), "got %v, want %v", got, v)
		ordered[i] = m
	}
	return ordered
}

type itNested struct {
	A int32 `avro:"a" json:"a"`
}

// itAvroDef has a nested record, an array, a map, an enum and a null union.
const itAvroDef = `{"type":"record","name":"Outer","namespace":"it","fields":[
 {"name":"id","type":"int"},
 {"name":"inner","type":{"type":"record","name":"Inner","fields":[{"name":"a","type":"int"}]}},
 {"name":"tags","type":{"type":"array","items":"string"}},
 {"name":"scores","type":{"type":"map","values":"long"}},
 {"name":"color","type":{"type":"enum","name":"Color","symbols":["RED","GREEN"]}},
 {"name":"note","type":["null","string"],"default":null}
]}`

type itAvro struct {
	ID     int32            `avro:"id"`
	Inner  itNested         `avro:"inner"`
	Tags   []string         `avro:"tags"`
	Scores map[string]int64 `avro:"scores"`
	Color  string           `avro:"color"`
	Note   *string          `avro:"note"`
}

const itJSONDef = `{"type":"record","name":"J","namespace":"it","fields":[
 {"name":"id","type":"int"},{"name":"name","type":"string"}]}`

type itJSON struct {
	ID   int32  `json:"id"`
	Name string `json:"name"`
}

func TestSchemaRoundTripOnScalableTopic(t *testing.T) {
	t.Run("bytes", func(t *testing.T) {
		roundTripOnTopic(t, BytesSchema(), [][]byte{{1, 2}, {3}}, func(a, b []byte) bool { return string(a) == string(b) })
	})
	t.Run("string", func(t *testing.T) {
		roundTripOnTopic(t, StringSchema(), []string{"héllo", "x"}, func(a, b string) bool { return a == b })
	})
	t.Run("bool", func(t *testing.T) {
		ms := roundTripOnTopic(t, BoolSchema(), []bool{true, false}, func(a, b bool) bool { return a == b })
		assert.Equal(t, []byte{1}, ms[0].Payload())
		assert.Equal(t, []byte{0}, ms[1].Payload())
	})
	t.Run("int8", func(t *testing.T) {
		roundTripOnTopic(t, Int8Schema(), []int8{-5, 7}, func(a, b int8) bool { return a == b })
	})
	t.Run("int16", func(t *testing.T) {
		ms := roundTripOnTopic(t, Int16Schema(), []int16{-300, 1}, func(a, b int16) bool { return a == b })
		assert.Equal(t, []byte{0, 1}, ms[1].Payload())
	})
	t.Run("int32", func(t *testing.T) {
		ms := roundTripOnTopic(t, Int32Schema(), []int32{-70000, 1}, func(a, b int32) bool { return a == b })
		assert.Equal(t, []byte{0, 0, 0, 1}, ms[1].Payload())
	})
	t.Run("int64", func(t *testing.T) {
		ms := roundTripOnTopic(t, Int64Schema(), []int64{1 << 40, 1}, func(a, b int64) bool { return a == b })
		assert.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 1}, ms[1].Payload())
	})
	t.Run("float32", func(t *testing.T) {
		roundTripOnTopic(t, Float32Schema(), []float32{1.25, -2}, func(a, b float32) bool { return a == b })
	})
	t.Run("float64", func(t *testing.T) {
		roundTripOnTopic(t, Float64Schema(), []float64{3.5, -2}, func(a, b float64) bool { return a == b })
	})
	t.Run("json", func(t *testing.T) {
		s, err := JSONSchema[itJSON](itJSONDef)
		require.NoError(t, err)
		roundTripOnTopic(t, s, []itJSON{{1, "a"}, {2, "b"}}, func(a, b itJSON) bool { return a == b })
	})
	t.Run("avro", func(t *testing.T) {
		s, err := AvroSchema[schemaTestJSON](schemaTestAvroDef)
		require.NoError(t, err)
		roundTripOnTopic(t, s, []schemaTestJSON{{1, "a"}, {2, "b"}}, func(a, b schemaTestJSON) bool { return a == b })
	})
	t.Run("protobuf", func(t *testing.T) {
		s, err := ProtobufSchema[*pb.Test](schemaTestProtoDef)
		require.NoError(t, err)
		roundTripOnTopic(t, s, []*pb.Test{{Num: 1, Msf: "a"}, {Num: 2, Msf: "b"}},
			func(a, b *pb.Test) bool { return proto.Equal(a, b) })
	})
	t.Run("protoNative", func(t *testing.T) {
		s, err := ProtoNativeSchema[*pb.Test]()
		require.NoError(t, err)
		roundTripOnTopic(t, s, []*pb.Test{{Num: 1, Msf: "a"}, {Num: 2, Msf: "b"}},
			func(a, b *pb.Test) bool { return proto.Equal(a, b) })
	})
}

func TestIncompatibleSchemaIsTyped(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := schemaTopic(t, "schema-incompat")
	sp := schemaProducer(ctx, t, c, StringSchema(), topic)
	sendOne(ctx, t, sp, &ProducerMessage[string]{Value: "s"})

	// The segment producers can be created lazily, so the broker's refusal can come from either.
	ip, err := NewProducer(ctx, c, Int32Schema(), ProducerOptions{Topic: topic})
	if err == nil {
		t.Cleanup(func() { _ = ip.Close() })
		_, err = ip.Send(ctx, &ProducerMessage[int32]{Value: 1})
	}
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrIncompatibleSchema), "got %v", err)
}

func TestAutoConsumeDecodesEachSchemaType(t *testing.T) {
	run := func(t *testing.T, produce func(ctx context.Context, t *testing.T, c *Client, topic string),
		check func(t *testing.T, rec *GenericRecord)) {
		t.Helper()
		ctx := testContext(t)
		c := newTestClient(t)
		topic := schemaTopic(t, "autoconsume-types")
		q := schemaQueue(ctx, t, c, AutoConsumeSchema(), topic, "auto")
		produce(ctx, t, c, topic)
		_, rec := receiveRecord(ctx, t, q)
		check(t, rec)
	}
	primitive := func(typ SchemaType, want any) func(t *testing.T, rec *GenericRecord) {
		return func(t *testing.T, rec *GenericRecord) {
			assert.Equal(t, typ, rec.SchemaType())
			assert.Equal(t, want, rec.NativeObject())
			assert.Nil(t, rec.Fields())
		}
	}

	t.Run("string", func(t *testing.T) {
		run(t, func(ctx context.Context, t *testing.T, c *Client, topic string) {
			sendOne(ctx, t, schemaProducer(ctx, t, c, StringSchema(), topic), &ProducerMessage[string]{Value: "héllo"})
		}, primitive(SchemaTypeString, "héllo"))
	})
	t.Run("boolean", func(t *testing.T) {
		run(t, func(ctx context.Context, t *testing.T, c *Client, topic string) {
			sendOne(ctx, t, schemaProducer(ctx, t, c, BoolSchema(), topic), &ProducerMessage[bool]{Value: true})
		}, primitive(SchemaTypeBool, true))
	})
	t.Run("int32", func(t *testing.T) {
		run(t, func(ctx context.Context, t *testing.T, c *Client, topic string) {
			sendOne(ctx, t, schemaProducer(ctx, t, c, Int32Schema(), topic), &ProducerMessage[int32]{Value: -70000})
		}, primitive(SchemaTypeInt32, int32(-70000)))
	})
	t.Run("double", func(t *testing.T) {
		run(t, func(ctx context.Context, t *testing.T, c *Client, topic string) {
			sendOne(ctx, t, schemaProducer(ctx, t, c, Float64Schema(), topic), &ProducerMessage[float64]{Value: 3.5})
		}, primitive(SchemaTypeFloat64, 3.5))
	})
	t.Run("bytes", func(t *testing.T) {
		// BytesSchema sends no schema, so the topic has none and the message has no schema version.
		run(t, func(ctx context.Context, t *testing.T, c *Client, topic string) {
			sendOne(ctx, t, schemaProducer(ctx, t, c, BytesSchema(), topic), &ProducerMessage[[]byte]{Value: []byte{1, 2, 3}})
		}, primitive(SchemaTypeBytes, []byte{1, 2, 3}))
	})
	t.Run("avro", func(t *testing.T) {
		s, err := AvroSchema[itAvro](itAvroDef)
		require.NoError(t, err)
		run(t, func(ctx context.Context, t *testing.T, c *Client, topic string) {
			sendOne(ctx, t, schemaProducer(ctx, t, c, s, topic), &ProducerMessage[itAvro]{Value: itAvro{
				ID: 7, Inner: itNested{A: 3}, Tags: []string{"x", "y"}, Scores: map[string]int64{"k": 5},
				Color: "GREEN",
			}})
		}, func(t *testing.T, rec *GenericRecord) {
			assert.Equal(t, SchemaTypeAvro, rec.SchemaType())
			assert.Nil(t, rec.NativeObject())
			assert.Equal(t, []Field{{"id", 0}, {"inner", 1}, {"tags", 2}, {"scores", 3}, {"color", 4}, {"note", 5}},
				rec.Fields())
			assert.Equal(t, int32(7), mustField(t, rec, "id"))
			inner, ok := mustField(t, rec, "inner").(*GenericRecord)
			require.True(t, ok)
			assert.Equal(t, SchemaTypeAvro, inner.SchemaType())
			assert.Equal(t, int32(3), mustField(t, inner, "a"))
			assert.Equal(t, []any{"x", "y"}, mustField(t, rec, "tags"))
			assert.Equal(t, map[string]any{"k": int64(5)}, mustField(t, rec, "scores"))
			assert.Equal(t, "GREEN", mustField(t, rec, "color"))
			assert.Nil(t, mustField(t, rec, "note"))
		})
	})
	t.Run("json", func(t *testing.T) {
		s, err := JSONSchema[itJSON](itJSONDef)
		require.NoError(t, err)
		run(t, func(ctx context.Context, t *testing.T, c *Client, topic string) {
			sendOne(ctx, t, schemaProducer(ctx, t, c, s, topic), &ProducerMessage[itJSON]{Value: itJSON{ID: 4, Name: "n"}})
		}, func(t *testing.T, rec *GenericRecord) {
			assert.Equal(t, SchemaTypeJSON, rec.SchemaType())
			assert.Equal(t, []Field{{"id", 0}, {"name", 1}}, rec.Fields())
			assert.EqualValues(t, 4, mustField(t, rec, "id"))
			assert.Equal(t, "n", mustField(t, rec, "name"))
		})
	})
	t.Run("protobufNative", func(t *testing.T) {
		s, err := ProtoNativeSchema[*pb.Test]()
		require.NoError(t, err)
		run(t, func(ctx context.Context, t *testing.T, c *Client, topic string) {
			sendOne(ctx, t, schemaProducer(ctx, t, c, s, topic), &ProducerMessage[*pb.Test]{Value: &pb.Test{
				Num: 1, Msf: "m",
				Foo:       &pb.Foo{Name: "f", Value: 2, Names: []string{"a", "b"}},
				HiContent: &pb.HiContent{Id: 3, Content: "c"},
			}})
		}, func(t *testing.T, rec *GenericRecord) {
			assert.Equal(t, SchemaTypeProtoNative, rec.SchemaType())
			assert.Equal(t, []Field{{"num", 0}, {"msf", 1}, {"foo", 2}, {"hiContent", 3}}, rec.Fields())
			assert.Equal(t, int32(1), mustField(t, rec, "num"))
			assert.Equal(t, "m", mustField(t, rec, "msf"))
			foo, ok := mustField(t, rec, "foo").(*GenericRecord)
			require.True(t, ok)
			assert.Equal(t, "f", mustField(t, foo, "name"))
			assert.Equal(t, []any{"a", "b"}, mustField(t, foo, "names"))
			hi, ok := mustField(t, rec, "hiContent").(*GenericRecord)
			require.True(t, ok)
			assert.Equal(t, int32(3), mustField(t, hi, "id"))
			assert.Equal(t, "c", mustField(t, hi, "content"))
		})
	})
}

const (
	itEvolutionV1 = `{"type":"record","name":"Evo","namespace":"it","fields":[{"name":"id","type":"int"}]}`
	itEvolutionV2 = `{"type":"record","name":"Evo","namespace":"it","fields":[{"name":"id","type":"int"},` +
		`{"name":"note","type":["null","string"],"default":null}]}`
)

type itEvoV1 struct {
	ID int32 `avro:"id"`
}

type itEvoV2 struct {
	ID   int32   `avro:"id"`
	Note *string `avro:"note"`
}

func TestAutoConsumeFollowsSchemaEvolution(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := schemaTopic(t, "autoconsume-evolution")
	q := schemaQueue(ctx, t, c, AutoConsumeSchema(), topic, "auto")
	s1, err := AvroSchema[itEvoV1](itEvolutionV1)
	require.NoError(t, err)
	s2, err := AvroSchema[itEvoV2](itEvolutionV2)
	require.NoError(t, err)
	p1 := schemaProducer(ctx, t, c, s1, topic)
	p2 := schemaProducer(ctx, t, c, s2, topic)
	note := "n"
	for i := range 3 {
		sendOne(ctx, t, p1, &ProducerMessage[itEvoV1]{Key: fmt.Sprintf("a%d", i), Value: itEvoV1{ID: int32(i)}})
		sendOne(ctx, t, p2, &ProducerMessage[itEvoV2]{
			Key: fmt.Sprintf("b%d", i), Value: itEvoV2{ID: int32(100 + i), Note: &note},
		})
	}

	seen := make(map[int32]bool)
	for range 6 {
		_, rec := receiveRecord(ctx, t, q)
		assert.Equal(t, SchemaTypeAvro, rec.SchemaType())
		id, ok := mustField(t, rec, "id").(int32)
		require.True(t, ok)
		seen[id] = true
		if id < 100 {
			assert.Equal(t, []Field{{"id", 0}}, rec.Fields(), "id %d was written with v1", id)
			_, has := rec.Field("note")
			assert.False(t, has)
		} else {
			assert.Equal(t, []Field{{"id", 0}, {"note", 1}}, rec.Fields(), "id %d was written with v2", id)
			assert.Equal(t, "n", mustField(t, rec, "note"))
		}
	}
	assert.Len(t, seen, 6)
}

func TestAutoConsumeBeforeTypedConsumer(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := schemaTopic(t, "autoconsume-first")
	// The topic has no schema. The AUTO_CONSUME consumer subscribes without registering one, so the
	// typed consumer and the producer that follow are accepted.
	auto := schemaQueue(ctx, t, c, AutoConsumeSchema(), topic, "auto")
	s, err := AvroSchema[schemaTestJSON](schemaTestAvroDef)
	require.NoError(t, err)
	typed := schemaQueue(ctx, t, c, s, topic, "typed")
	p := schemaProducer(ctx, t, c, s, topic)
	sendOne(ctx, t, p, &ProducerMessage[schemaTestJSON]{Value: schemaTestJSON{ID: 7, Name: "x"}})

	_, rec := receiveRecord(ctx, t, auto)
	assert.Equal(t, SchemaTypeAvro, rec.SchemaType())
	assert.Equal(t, int32(7), mustField(t, rec, "ID"))
	assert.Equal(t, "x", mustField(t, rec, "Name"))

	m, err := typed.Receive(ctx)
	require.NoError(t, err)
	v, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, schemaTestJSON{ID: 7, Name: "x"}, v)
}

func TestAutoConsumeBytesProducerOnSchemaTopic(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := schemaTopic(t, "autoconsume-bytes")
	q := schemaQueue(ctx, t, c, AutoConsumeSchema(), topic, "auto")
	sendOne(ctx, t, schemaProducer(ctx, t, c, StringSchema(), topic), &ProducerMessage[string]{Value: "text"})
	sendOne(ctx, t, schemaProducer(ctx, t, c, BytesSchema(), topic), &ProducerMessage[[]byte]{Value: []byte{9, 8}})

	got := make(map[SchemaType]any)
	for range 2 {
		_, rec := receiveRecord(ctx, t, q)
		got[rec.SchemaType()] = rec.NativeObject()
	}
	assert.Equal(t, map[SchemaType]any{SchemaTypeString: "text", SchemaTypeBytes: []byte{9, 8}}, got)
}

// kvInfoSchema is a v4 schema that carries the info of a KEY_VALUE schema and no codec.
type kvInfoSchema struct{ info *pulsar.SchemaInfo }

func (s *kvInfoSchema) Encode(interface{}) ([]byte, error) { return nil, errors.New("no codec") }
func (s *kvInfoSchema) Decode([]byte, interface{}) error   { return errors.New("no codec") }
func (s *kvInfoSchema) Validate([]byte) error              { return nil }
func (s *kvInfoSchema) GetSchemaInfo() *pulsar.SchemaInfo  { return s.info }

// kvSideTypeNames maps the side types that the tests use to their Java enum names.
var kvSideTypeNames = map[pulsar.SchemaType]string{pulsar.STRING: "STRING", pulsar.AVRO: "AVRO"}

// keyValueTestSchema returns a schema of pre-encoded payloads whose v4 info is KEY_VALUE, with the
// encoding enc (INLINE or SEPARATED) and the sides key and value.
func keyValueTestSchema(enc string, key, value *pulsar.SchemaInfo) *Schema[[]byte] {
	props := map[string]string{"kv.encoding.type": enc}
	for side, info := range map[string]*pulsar.SchemaInfo{"key": key, "value": value} {
		props[side+".schema.name"] = info.Name
		props[side+".schema.type"] = kvSideTypeNames[info.Type]
	}
	return &Schema[[]byte]{
		v4: &kvInfoSchema{info: &pulsar.SchemaInfo{
			Name:       "KeyValue",
			Type:       pulsar.KeyValue,
			Schema:     string(append(lp([]byte(key.Schema)), lp([]byte(value.Schema))...)),
			Properties: props,
		}},
		encFn: func(v []byte) ([]byte, error) { return v, nil },
		decFn: func(b []byte) ([]byte, error) { return b, nil },
	}
}

func TestAutoConsumeKeyValue(t *testing.T) {
	keyInfo := &pulsar.SchemaInfo{Name: "String", Type: pulsar.STRING}
	valueInfo := &pulsar.SchemaInfo{Name: "Example", Type: pulsar.AVRO, Schema: schemaTestAvroDef}
	value := marshalAvro(t, schemaTestAvroDef, map[string]any{"ID": 5, "Name": "five"})

	check := func(t *testing.T, enc string, message func() *ProducerMessage[[]byte]) {
		ctx := testContext(t)
		c := newTestClient(t)
		topic := schemaTopic(t, "autoconsume-kv")
		q := schemaQueue(ctx, t, c, AutoConsumeSchema(), topic, "auto")
		s := keyValueTestSchema(enc, keyInfo, valueInfo)
		sendOne(ctx, t, schemaProducer(ctx, t, c, s, topic), message())

		_, rec := receiveRecord(ctx, t, q)
		assert.Equal(t, SchemaTypeKeyValue, rec.SchemaType())
		kv, ok := rec.NativeObject().(KeyValue[any, any])
		require.True(t, ok, "NativeObject is %T", rec.NativeObject())
		assert.Equal(t, "k1", kv.Key)
		v, ok := kv.Value.(*GenericRecord)
		require.True(t, ok, "the value is %T", kv.Value)
		assert.Equal(t, SchemaTypeAvro, v.SchemaType())
		assert.Equal(t, int32(5), mustField(t, v, "ID"))
		assert.Equal(t, "five", mustField(t, v, "Name"))
	}
	t.Run("inline", func(t *testing.T) {
		check(t, "INLINE", func() *ProducerMessage[[]byte] {
			return &ProducerMessage[[]byte]{Value: append(lp([]byte("k1")), lp(value)...)}
		})
	})
	t.Run("separated", func(t *testing.T) {
		check(t, "SEPARATED", func() *ProducerMessage[[]byte] {
			return &ProducerMessage[[]byte]{Key: "k1", Value: value}
		})
	})
}

func TestAutoConsumeNamespaceTopicsWithDifferentSchemas(t *testing.T) {
	ctx := testContext(t)
	f := newNSFixture(t, "autoschema")
	stringTopic := f.addTopic(t, "str", 2, nil)
	avroTopic := f.addTopic(t, "avro", 2, nil)
	// Both topics register their first schema, so both messages carry schema version 0.
	sendOne(ctx, t, schemaProducer(ctx, t, f.c, StringSchema(), stringTopic), &ProducerMessage[string]{Value: "text"})
	s, err := AvroSchema[schemaTestJSON](schemaTestAvroDef)
	require.NoError(t, err)
	sendOne(ctx, t, schemaProducer(ctx, t, f.c, s, avroTopic),
		&ProducerMessage[schemaTestJSON]{Value: schemaTestJSON{ID: 9, Name: "nine"}})

	q, err := SubscribeQueue(ctx, f.c, AutoConsumeSchema(), f.queueOptions(nil))
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.Close() })

	got := make(map[string]*GenericRecord)
	for range 2 {
		m, rec := receiveRecord(ctx, t, q)
		got[m.Topic()] = rec
		assert.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 0}, m.v4.SchemaVersion(), "both are version 0")
	}
	require.Len(t, got, 2)
	assert.Equal(t, SchemaTypeString, got[stringTopic].SchemaType())
	assert.Equal(t, "text", got[stringTopic].NativeObject())
	assert.Equal(t, SchemaTypeAvro, got[avroTopic].SchemaType())
	assert.Equal(t, int32(9), mustField(t, got[avroTopic], "ID"))
	assert.Equal(t, "nine", mustField(t, got[avroTopic], "Name"))
}

func TestAutoConsumeStreamAndCheckpointConsumers(t *testing.T) {
	ctx := testContext(t)
	c := newTestClient(t)
	topic := schemaTopic(t, "autoconsume-stream")
	p := schemaProducer(ctx, t, c, StringSchema(), topic)
	want := values("v", 4)
	for i, v := range want {
		sendOne(ctx, t, p, &ProducerMessage[string]{Key: fmt.Sprintf("k%d", i), Value: v})
	}

	collect := func(t *testing.T, receive func() (*Message[*GenericRecord], error)) {
		got := make(map[string]bool)
		for range want {
			m, err := receive()
			require.NoError(t, err)
			rec, err := m.Value()
			require.NoError(t, err)
			assert.Equal(t, SchemaTypeString, rec.SchemaType())
			got[rec.NativeObject().(string)] = true
		}
		for _, v := range want {
			assert.True(t, got[v], "%q was received", v)
		}
	}
	t.Run("stream", func(t *testing.T) {
		s, err := SubscribeStream(ctx, c, AutoConsumeSchema(), StreamConsumerOptions{
			Topic: topic, Subscription: "auto", InitialPosition: SubscriptionPositionEarliest,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close() })
		collect(t, func() (*Message[*GenericRecord], error) { return s.Receive(ctx) })
	})
	t.Run("checkpoint", func(t *testing.T) {
		cc, err := NewCheckpointConsumer(ctx, c, AutoConsumeSchema(), CheckpointConsumerOptions{
			Topic: topic, StartPosition: EarliestCheckpoint(),
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = cc.Close() })
		collect(t, func() (*Message[*GenericRecord], error) { return cc.Receive(ctx) })
	})
}

func TestAutoConsumeHTTPServiceURL(t *testing.T) {
	ctx := testContext(t)
	c, err := NewClient(ClientOptions{URL: httpServiceURL, Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	topic := schemaTopic(t, "autoconsume-http")
	s, err := AvroSchema[schemaTestJSON](schemaTestAvroDef)
	require.NoError(t, err)
	q := schemaQueue(ctx, t, c, AutoConsumeSchema(), topic, "auto")
	sendOne(ctx, t, schemaProducer(ctx, t, c, s, topic),
		&ProducerMessage[schemaTestJSON]{Value: schemaTestJSON{ID: 2, Name: "two"}})

	_, rec := receiveRecord(ctx, t, q)
	assert.Equal(t, SchemaTypeAvro, rec.SchemaType())
	assert.Equal(t, int32(2), mustField(t, rec, "ID"))
	assert.Equal(t, "two", mustField(t, rec, "Name"))
}
