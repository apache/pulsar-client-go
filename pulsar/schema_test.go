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

package pulsar

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"sync"
	"testing"
	"time"

	pb "github.com/apache/pulsar-client-go/integration-tests/pb"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testJSON struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

type testAvro struct {
	ID   int
	Name string
}

var (
	exampleSchemaDef = "{\"type\":\"record\",\"name\":\"Example\",\"namespace\":\"test\"," +
		"\"fields\":[{\"name\":\"ID\",\"type\":\"int\"},{\"name\":\"Name\",\"type\":\"string\"}]}"
	protoSchemaDef = "{\"type\":\"record\",\"name\":\"Example\",\"namespace\":\"test\"," +
		"\"fields\":[{\"name\":\"num\",\"type\":\"int\"},{\"name\":\"msf\",\"type\":\"string\"}]}"
)

func createClient() Client {
	// create client
	lookupURL := "pulsar://localhost:6650"
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	if err != nil {
		log.Fatal(err)
	}
	return client
}

func createHTTPLookupClient() Client {
	// create client
	lookupURL := "http://localhost:8080"
	client, err := NewClient(ClientOptions{
		URL: lookupURL,
	})
	if err != nil {
		log.Fatal(err)
	}
	return client
}

func TestBytesSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	topic := newTopicName()

	properties := make(map[string]string)
	properties["pulsar"] = "hello"
	producerSchemaBytes := NewBytesSchema(properties)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  topic,
		Schema: producerSchemaBytes,
	})
	assert.NoError(t, err)

	_, err = producer.Send(context.Background(), &ProducerMessage{
		Value: []byte(`{"key": "value"}`),
	})
	require.NoError(t, err)
	_, err = producer.Send(context.Background(), &ProducerMessage{
		Value: []byte(`something else`),
	})
	require.NoError(t, err)
	producer.Close()

	// Create consumer
	consumerSchemaBytes := NewBytesSchema(nil)
	assert.NotNil(t, consumerSchemaBytes)
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            "sub-1",
		Schema:                      consumerSchemaBytes,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	// Receive first message
	var out1 []byte
	msg1, err := consumer.Receive(ctx)
	assert.NoError(t, err)
	err = msg1.GetSchemaValue(&out1)
	assert.NoError(t, err)
	assert.Equal(t, []byte(`{"key": "value"}`), out1)
	consumer.Ack(msg1)
	require.NoError(t, err)

	// Receive second message
	var out2 []byte
	msg2, err := consumer.Receive(ctx)
	fmt.Println(string(msg2.Payload()))
	assert.NoError(t, err)
	err = msg2.GetSchemaValue(&out2)
	assert.NoError(t, err)
	assert.Equal(t, []byte(`something else`), out2)

	defer consumer.Close()
}

func TestJsonSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	properties := make(map[string]string)
	properties["pulsar"] = "hello"
	jsonSchemaWithProperties := NewJSONSchema(exampleSchemaDef, properties)
	producer1, err := client.CreateProducer(ProducerOptions{
		Topic:  "jsonTopic",
		Schema: jsonSchemaWithProperties,
	})
	assert.Nil(t, err)

	_, err = producer1.Send(context.Background(), &ProducerMessage{
		Value: &testJSON{
			ID:   100,
			Name: "pulsar",
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	producer1.Close()

	//create consumer
	var s testJSON

	consumerJS, err := NewJSONSchemaWithValidation(exampleSchemaDef, nil)
	assert.Nil(t, err)
	assert.NotNil(t, consumerJS)
	consumerJS = NewJSONSchema(exampleSchemaDef, nil) // test this legacy function
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "jsonTopic",
		SubscriptionName:            "sub-1",
		Schema:                      consumerJS,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&s)
	assert.Nil(t, err)
	assert.Equal(t, s.ID, 100)
	assert.Equal(t, s.Name, "pulsar")

	defer consumer.Close()
}

func TestHTTPLookupJsonSchema(t *testing.T) {
	client := createHTTPLookupClient()
	defer client.Close()

	properties := make(map[string]string)
	properties["pulsar"] = "hello"
	jsonSchemaWithProperties := NewJSONSchema(exampleSchemaDef, properties)
	producer1, err := client.CreateProducer(ProducerOptions{
		Topic:  "httpLookupJsonTopic",
		Schema: jsonSchemaWithProperties,
	})
	assert.Nil(t, err)

	_, err = producer1.Send(context.Background(), &ProducerMessage{
		Value: &testJSON{
			ID:   100,
			Name: "pulsar",
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	producer1.Close()

	//create consumer
	var s testJSON

	consumerJS, err := NewJSONSchemaWithValidation(exampleSchemaDef, nil)
	assert.Nil(t, err)
	assert.NotNil(t, consumerJS)
	consumerJS = NewJSONSchema(exampleSchemaDef, nil) // test this legacy function
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "httpLookupJsonTopic",
		SubscriptionName:            "sub-1",
		Schema:                      consumerJS,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)
	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&s)
	assert.Nil(t, err)
	assert.Equal(t, s.ID, 100)
	assert.Equal(t, s.Name, "pulsar")

	defer consumer.Close()
}

func TestProtoSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	// create producer
	psProducer, err := NewProtoSchemaWithValidation(protoSchemaDef, nil)
	assert.Nil(t, err)
	assert.NotNil(t, psProducer)
	psProducer = NewProtoSchema(protoSchemaDef, nil)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "proto",
		Schema: psProducer,
	})
	assert.Nil(t, err)

	if _, err := producer.Send(context.Background(), &ProducerMessage{
		Value: &pb.Test{
			Num: 100,
			Msf: "pulsar",
		},
	}); err != nil {
		log.Fatal(err)
	}

	//create consumer
	unobj := pb.Test{}
	psConsumer := NewProtoSchema(protoSchemaDef, nil)
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "proto",
		SubscriptionName:            "sub-1",
		Schema:                      psConsumer,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&unobj)
	assert.Nil(t, err)
	assert.Equal(t, unobj.Num, int32(100))
	assert.Equal(t, unobj.Msf, "pulsar")
	defer consumer.Close()
}

func TestProtoNativeSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	topic := "proto-native"

	// create producer
	psProducer := NewProtoNativeSchemaWithMessage(&pb.Test{}, nil)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  topic,
		Schema: psProducer,
	})
	assert.Nil(t, err)

	names := []string{
		"name-a",
		"name-b",
		"name-c",
	}
	if _, err := producer.Send(context.Background(), &ProducerMessage{
		Value: &pb.Test{
			Num: 100,
			Msf: "pulsar",
			Foo: &pb.Foo{
				Name:  "foo name",
				Value: 200,
				Names: names,
			},
			HiContent: &pb.HiContent{
				Id:      300,
				Content: "hi content",
			},
		},
	}); err != nil {
		log.Fatal(err)
	}

	//create consumer
	unobj := pb.Test{}
	psConsumer := NewProtoNativeSchemaWithMessage(&pb.Test{}, nil)
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            "sub-1",
		Schema:                      psConsumer,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&unobj)
	assert.Nil(t, err)
	assert.Equal(t, unobj.Num, int32(100))
	assert.Equal(t, unobj.Msf, "pulsar")
	assert.Equal(t, unobj.Foo.Name, "foo name")
	assert.Equal(t, unobj.Foo.Value, int32(200))
	assert.Equal(t, unobj.Foo.Names, names)
	assert.Equal(t, unobj.HiContent.Id, int32(300))
	assert.Equal(t, unobj.HiContent.Content, "hi content")
	consumer.Ack(msg)
	defer consumer.Close()
}

func TestAvroMapRoundTrip(t *testing.T) {
	schema, err := NewAvroSchemaWithValidation(`{"type":"map","values":"string"}`, nil)
	require.NoError(t, err)
	original := map[string]string{"key": "value"}
	data, err := schema.Encode(original)
	require.NoError(t, err)
	var result map[string]string
	require.NoError(t, schema.Decode(data, &result))
	assert.Equal(t, original, result)
}

func TestAvroMapEntryLimit(t *testing.T) {
	schema, err := NewAvroSchemaWithValidation(`{"type":"map","values":"string"}`, nil)
	require.NoError(t, err)
	data, err := schema.Encode(map[string]string{"one": "a", "two": "b"})
	require.NoError(t, err)
	var result map[string]string
	require.Error(t, newAvroDecoder(1).Unmarshal(schema.Codec, data, &result))
	require.NoError(t, newAvroDecoder(2).Unmarshal(schema.Codec, data, &result))
	assert.Len(t, result, 2)
}

func TestAvroSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	// create producer
	asProducer, err := NewAvroSchemaWithValidation(exampleSchemaDef, nil)
	assert.Nil(t, err)
	assert.NotNil(t, asProducer)
	asProducer = NewAvroSchema(exampleSchemaDef, nil)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "avro-topic",
		Schema: asProducer,
	})
	assert.Nil(t, err)
	if _, err := producer.Send(context.Background(), &ProducerMessage{
		Value: testAvro{
			ID:   100,
			Name: "pulsar",
		},
	}); err != nil {
		log.Fatal(err)
	}

	//create consumer
	unobj := testAvro{}

	asConsumer := NewAvroSchema(exampleSchemaDef, nil)
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "avro-topic",
		SubscriptionName:            "sub-1",
		Schema:                      asConsumer,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&unobj)
	assert.Nil(t, err)
	assert.Equal(t, unobj.ID, 100)
	assert.Equal(t, unobj.Name, "pulsar")
	defer consumer.Close()
}

func TestHTTPLookupAvroSchema(t *testing.T) {
	client := createHTTPLookupClient()
	defer client.Close()

	// create producer
	asProducer, err := NewAvroSchemaWithValidation(exampleSchemaDef, nil)
	assert.Nil(t, err)
	assert.NotNil(t, asProducer)
	asProducer = NewAvroSchema(exampleSchemaDef, nil)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "httpLookup-avro-topic",
		Schema: asProducer,
	})
	assert.Nil(t, err)
	if _, err := producer.Send(context.Background(), &ProducerMessage{
		Value: testAvro{
			ID:   100,
			Name: "pulsar",
		},
	}); err != nil {
		log.Fatal(err)
	}

	//create consumer
	unobj := testAvro{}

	asConsumer := NewAvroSchema(exampleSchemaDef, nil)
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "httpLookup-avro-topic",
		SubscriptionName:            "sub-1",
		Schema:                      asConsumer,
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&unobj)
	assert.Nil(t, err)
	assert.Equal(t, unobj.ID, 100)
	assert.Equal(t, unobj.Name, "pulsar")
	defer consumer.Close()
}

func TestStringSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	ssProducer := NewStringSchema(nil)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "strTopic",
		Schema: ssProducer,
	})
	assert.Nil(t, err)
	if _, err := producer.Send(context.Background(), &ProducerMessage{
		Value: "hello pulsar",
	}); err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	var res *string
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "strTopic",
		SubscriptionName:            "sub-2",
		Schema:                      NewStringSchema(nil),
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&res)
	assert.Nil(t, err)
	assert.Equal(t, *res, "hello pulsar")

	defer consumer.Close()
}

func TestInt8Schema(t *testing.T) {
	client := createClient()
	defer client.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "int8Topic1",
		Schema: NewInt8Schema(nil),
	})
	assert.Nil(t, err)
	ctx := context.Background()
	if _, err := producer.Send(ctx, &ProducerMessage{
		Value: int8(1),
	}); err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "int8Topic1",
		SubscriptionName:            "sub-2",
		Schema:                      NewInt8Schema(nil),
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	var res int8
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&res)
	assert.Nil(t, err)
	assert.Equal(t, res, int8(1))

	defer consumer.Close()
}

func TestInt16Schema(t *testing.T) {
	client := createClient()
	defer client.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "int16Topic",
		Schema: NewInt16Schema(nil),
	})
	assert.Nil(t, err)
	ctx := context.Background()
	if _, err := producer.Send(ctx, &ProducerMessage{
		Value: int16(1),
	}); err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "int16Topic",
		SubscriptionName:            "sub-2",
		Schema:                      NewInt16Schema(nil),
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	var res int16
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&res)
	assert.Nil(t, err)
	assert.Equal(t, res, int16(1))
	defer consumer.Close()
}

func TestInt32Schema(t *testing.T) {
	client := createClient()
	defer client.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "int32Topic1",
		Schema: NewInt32Schema(nil),
	})
	assert.Nil(t, err)
	ctx := context.Background()
	if _, err := producer.Send(ctx, &ProducerMessage{
		Value: int32(1),
	}); err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "int32Topic1",
		SubscriptionName:            "sub-2",
		Schema:                      NewInt32Schema(nil),
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	var res int32
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&res)
	assert.Nil(t, err)
	assert.Equal(t, res, int32(1))
	defer consumer.Close()
}

func TestInt64Schema(t *testing.T) {
	client := createClient()
	defer client.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "int64Topic",
		Schema: NewInt64Schema(nil),
	})
	assert.Nil(t, err)
	ctx := context.Background()
	if _, err := producer.Send(ctx, &ProducerMessage{
		Value: int64(1),
	}); err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "int64Topic",
		SubscriptionName:            "sub-2",
		Schema:                      NewInt64Schema(nil),
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	var res int64
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&res)
	assert.Nil(t, err)
	assert.Equal(t, res, int64(1))
	defer consumer.Close()
}

// TestIntSchemasEncodeBigEndian checks that Int16Schema, Int32Schema and
// Int64Schema encode and decode values big-endian, like the Java client's
// ShortSchema, IntSchema and LongSchema do, so that Go and Java peers agree
// on the value. See https://github.com/apache/pulsar-client-go/issues/1692.
func TestIntSchemasEncodeBigEndian(t *testing.T) {
	t.Run("Int16Schema", func(t *testing.T) {
		s := NewInt16Schema(nil)
		b, err := s.Encode(int16(0x0102))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x01, 0x02}, b)
		var v int16
		require.NoError(t, s.Decode([]byte{0x01, 0x02}, &v))
		assert.Equal(t, int16(0x0102), v)
	})
	t.Run("Int32Schema", func(t *testing.T) {
		s := NewInt32Schema(nil)
		b, err := s.Encode(int32(0x01020304))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x01, 0x02, 0x03, 0x04}, b)
		var v int32
		require.NoError(t, s.Decode([]byte{0x01, 0x02, 0x03, 0x04}, &v))
		assert.Equal(t, int32(0x01020304), v)
	})
	t.Run("Int64Schema", func(t *testing.T) {
		s := NewInt64Schema(nil)
		b, err := s.Encode(int64(0x0102030405060708))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}, b)
		var v int64
		require.NoError(t, s.Decode([]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}, &v))
		assert.Equal(t, int64(0x0102030405060708), v)
	})
}

// TestIntSchemasWithByteOrder checks that NewInt{16,32,64}SchemaWithByteOrder keeps the
// little-endian encoding that earlier versions of the client used, and that a nil byte order
// falls back to the big-endian default.
func TestIntSchemasWithByteOrder(t *testing.T) {
	t.Run("Int16Schema", func(t *testing.T) {
		s := NewInt16SchemaWithByteOrder(nil, binary.LittleEndian)
		b, err := s.Encode(int16(0x0102))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x02, 0x01}, b)
		var v int16
		require.NoError(t, s.Decode([]byte{0x02, 0x01}, &v))
		assert.Equal(t, int16(0x0102), v)

		b, err = NewInt16SchemaWithByteOrder(nil, nil).Encode(int16(0x0102))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x01, 0x02}, b)
	})
	t.Run("Int32Schema", func(t *testing.T) {
		s := NewInt32SchemaWithByteOrder(nil, binary.LittleEndian)
		b, err := s.Encode(int32(0x01020304))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x04, 0x03, 0x02, 0x01}, b)
		var v int32
		require.NoError(t, s.Decode([]byte{0x04, 0x03, 0x02, 0x01}, &v))
		assert.Equal(t, int32(0x01020304), v)

		b, err = NewInt32SchemaWithByteOrder(nil, nil).Encode(int32(0x01020304))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x01, 0x02, 0x03, 0x04}, b)
	})
	t.Run("Int64Schema", func(t *testing.T) {
		s := NewInt64SchemaWithByteOrder(nil, binary.LittleEndian)
		b, err := s.Encode(int64(0x0102030405060708))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01}, b)
		var v int64
		require.NoError(t, s.Decode([]byte{0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01}, &v))
		assert.Equal(t, int64(0x0102030405060708), v)

		b, err = NewInt64SchemaWithByteOrder(nil, nil).Encode(int64(0x0102030405060708))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}, b)
	})
}

func TestFloatSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "floatTopic",
		Schema: NewFloatSchema(nil),
	})
	assert.Nil(t, err)
	if _, err := producer.Send(context.Background(), &ProducerMessage{
		Value: float32(1),
	}); err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "floatTopic",
		SubscriptionName:            "sub-2",
		Schema:                      NewFloatSchema(nil),
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	var res float32
	msg, err := consumer.Receive(context.Background())
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&res)
	assert.Nil(t, err)
	assert.Equal(t, res, float32(1))
	defer consumer.Close()
}

func TestDoubleSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic:  "doubleTopic",
		Schema: NewDoubleSchema(nil),
	})
	assert.Nil(t, err)
	ctx := context.Background()
	if _, err := producer.Send(ctx, &ProducerMessage{
		Value: float64(1),
	}); err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       "doubleTopic",
		SubscriptionName:            "sub-2",
		Schema:                      NewDoubleSchema(nil),
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	assert.Nil(t, err)

	var res float64
	msg, err := consumer.Receive(ctx)
	assert.Nil(t, err)
	err = msg.GetSchemaValue(&res)
	assert.Nil(t, err)
	assert.Equal(t, res, float64(1))
	defer consumer.Close()
}

// TestBytesSchemaOnTypedTopic checks that a BYTES producer and consumer can use a topic that already
// has a typed schema, like the Java client's Schema.BYTES does. BYTES sends no schema information.
func TestBytesSchemaOnTypedTopic(t *testing.T) {
	client := createClient()
	defer client.Close()

	topic := fmt.Sprintf("issue-1600-bytes-on-typed-%d", time.Now().UnixNano())

	// Register a STRING schema on the topic.
	stringProducer, err := client.CreateProducer(ProducerOptions{
		Topic:  topic,
		Schema: NewStringSchema(nil),
	})
	require.NoError(t, err)
	_, err = stringProducer.Send(context.Background(), &ProducerMessage{Value: "typed"})
	require.NoError(t, err)
	stringProducer.Close()

	// A BYTES producer must be accepted on the typed topic.
	bytesProducer, err := client.CreateProducer(ProducerOptions{
		Topic:  topic,
		Schema: NewBytesSchema(nil),
	})
	require.NoError(t, err)
	defer bytesProducer.Close()
	_, err = bytesProducer.Send(context.Background(), &ProducerMessage{Value: []byte("raw-bytes")})
	require.NoError(t, err)

	// A BYTES consumer must be accepted on the typed topic.
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            "bytes-sub",
		Schema:                      NewBytesSchema(nil),
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	require.NoError(t, err)
	defer consumer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, want := range []string{"typed", "raw-bytes"} {
		msg, err := consumer.Receive(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, string(msg.Payload()))
		consumer.Ack(msg)
	}
}

func TestIsUntypedSchema(t *testing.T) {
	tests := []struct {
		name   string
		info   *SchemaInfo
		expect bool
	}{
		{"nil", nil, false},
		{"bytes", NewBytesSchema(nil).GetSchemaInfo(), true},
		{"none", &SchemaInfo{Type: NONE}, true},
		{"string", NewStringSchema(nil).GetSchemaInfo(), false},
		{"json", &SchemaInfo{Type: JSON}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expect, isUntypedSchema(tt.info))
		})
	}
}

// TestDisableMultiSchemaRejectsUntypedOverride checks that a producer with DisableMultiSchema rejects a
// per-message schema of another type even when both schemas have an empty definition, so a BYTES
// message (which carries no schema version) is never batched with a typed one, in either order.
func TestDisableMultiSchemaRejectsUntypedOverride(t *testing.T) {
	client := createClient()
	defer client.Close()

	for _, bytesFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("bytesFirst=%v", bytesFirst), func(t *testing.T) {
			topic := fmt.Sprintf("issue-1600-disable-multi-schema-%d", time.Now().UnixNano())
			producer, err := client.CreateProducer(ProducerOptions{
				Topic:                   topic,
				Schema:                  NewInt32Schema(nil),
				DisableMultiSchema:      true,
				BatchingMaxPublishDelay: time.Minute,
				BatchingMaxMessages:     100,
			})
			require.NoError(t, err)
			defer producer.Close()

			var wg sync.WaitGroup
			var typedErr, bytesErr error
			sendTyped := func() {
				wg.Add(1)
				producer.SendAsync(context.Background(), &ProducerMessage{Value: int32(1)},
					func(_ MessageID, _ *ProducerMessage, err error) { typedErr = err; wg.Done() })
			}
			sendBytes := func() {
				wg.Add(1)
				producer.SendAsync(context.Background(),
					&ProducerMessage{Value: []byte("raw"), Schema: NewBytesSchema(nil)},
					func(_ MessageID, _ *ProducerMessage, err error) { bytesErr = err; wg.Done() })
			}
			if bytesFirst {
				sendBytes()
				sendTyped()
			} else {
				sendTyped()
				sendBytes()
			}
			require.NoError(t, producer.Flush())
			wg.Wait()

			assert.NoError(t, typedErr)
			assert.ErrorIs(t, bytesErr, ErrSchema)
		})
	}
}

func TestSchemaInfoHashIncludesType(t *testing.T) {
	int32Info := NewInt32Schema(nil).GetSchemaInfo()
	bytesInfo := NewBytesSchema(nil).GetSchemaInfo()
	stringInfo := NewStringSchema(nil).GetSchemaInfo()
	assert.Equal(t, int32Info.Schema, bytesInfo.Schema)
	assert.NotEqual(t, int32Info.hash(), bytesInfo.hash())
	assert.NotEqual(t, int32Info.hash(), stringInfo.hash())
	assert.Equal(t, int32Info.hash(), NewInt32Schema(nil).GetSchemaInfo().hash())
}

// TestBatchSplitsUntypedAndTypedSchemaWithoutProducerSchema checks that a batching producer without a
// producer schema and with DisableMultiSchema never puts a BYTES message (no schema version) and an
// INT32 message (with a schema version) in the same batch, in either order.
func TestBatchSplitsUntypedAndTypedSchemaWithoutProducerSchema(t *testing.T) {
	client := createClient()
	defer client.Close()

	for _, bytesFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("bytesFirst=%v", bytesFirst), func(t *testing.T) {
			topic := fmt.Sprintf("issue-1600-batch-no-producer-schema-%d", time.Now().UnixNano())
			consumer, err := client.Subscribe(ConsumerOptions{
				Topic:            topic,
				SubscriptionName: "sub",
			})
			require.NoError(t, err)
			defer consumer.Close()

			producer, err := client.CreateProducer(ProducerOptions{
				Topic:                   topic,
				DisableMultiSchema:      true,
				BatchingMaxPublishDelay: time.Minute,
				BatchingMaxMessages:     100,
			})
			require.NoError(t, err)
			defer producer.Close()

			bytesMsg := &ProducerMessage{Value: []byte("raw"), Schema: NewBytesSchema(nil)}
			int32Msg := &ProducerMessage{Value: int32(7), Schema: NewInt32Schema(nil)}
			msgs := []*ProducerMessage{bytesMsg, int32Msg}
			if !bytesFirst {
				msgs = []*ProducerMessage{int32Msg, bytesMsg}
			}

			var wg sync.WaitGroup
			errs := make([]error, len(msgs))
			for i, m := range msgs {
				wg.Add(1)
				producer.SendAsync(context.Background(), m,
					func(_ MessageID, _ *ProducerMessage, err error) { errs[i] = err; wg.Done() })
			}
			require.NoError(t, producer.Flush())
			wg.Wait()
			for _, err := range errs {
				require.NoError(t, err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			for _, m := range msgs {
				msg, err := consumer.Receive(ctx)
				require.NoError(t, err)
				if m == bytesMsg {
					assert.Equal(t, "raw", string(msg.Payload()))
					assert.Empty(t, msg.SchemaVersion(), "BYTES message must carry no schema version")
				} else {
					var v int32
					require.NoError(t, NewInt32Schema(nil).Decode(msg.Payload(), &v))
					assert.Equal(t, int32(7), v)
					assert.NotEmpty(t, msg.SchemaVersion(), "INT32 message must carry its schema version")
				}
				consumer.Ack(msg)
			}
		})
	}
}

type schemaLookupService struct {
	internal.LookupService
	schema *internal.LookupSchema
}

func (l *schemaLookupService) GetSchema(_ string, _ []byte) (*internal.LookupSchema, error) {
	return l.schema, nil
}

// TestSchemaValueOfVersionedMessageKeepsByteOrder checks that a message that carries a schema
// version is decoded with the schema configured by the user, so that the byte order selected with
// NewInt32SchemaWithByteOrder also applies to it, and that a schema of another type is not used.
func TestSchemaValueOfVersionedMessageKeepsByteOrder(t *testing.T) {
	newMessage := func(lookupType SchemaType, configured Schema, payload []byte) *message {
		c := &client{lookupService: &schemaLookupService{
			schema: &internal.LookupSchema{SchemaType: internal.SchemaType(lookupType)},
		}}
		return &message{
			payLoad:         payload,
			schema:          configured,
			schemaVersion:   []byte{1},
			schemaInfoCache: newSchemaInfoCache(c, "topic", configured),
		}
	}

	t.Run("little-endian schema", func(t *testing.T) {
		msg := newMessage(INT32, NewInt32SchemaWithByteOrder(nil, binary.LittleEndian), []byte{1, 0, 0, 0})
		var v int32
		require.NoError(t, msg.GetSchemaValue(&v))
		assert.Equal(t, int32(1), v)
	})
	t.Run("default schema", func(t *testing.T) {
		msg := newMessage(INT32, NewInt32Schema(nil), []byte{0, 0, 0, 1})
		var v int32
		require.NoError(t, msg.GetSchemaValue(&v))
		assert.Equal(t, int32(1), v)
	})
	t.Run("no configured schema", func(t *testing.T) {
		msg := newMessage(INT32, nil, []byte{0, 0, 0, 1})
		var v int32
		require.NoError(t, msg.GetSchemaValue(&v))
		assert.Equal(t, int32(1), v)
	})
	t.Run("other schema type", func(t *testing.T) {
		msg := newMessage(INT64, NewInt32SchemaWithByteOrder(nil, binary.LittleEndian),
			[]byte{0, 0, 0, 0, 0, 0, 0, 1})
		var v int64
		require.NoError(t, msg.GetSchemaValue(&v))
		assert.Equal(t, int64(1), v)
	})
	t.Run("same type, other definition", func(t *testing.T) {
		configuredDef := `{"type":"record","name":"R","fields":[{"name":"a","type":"string"}]}`
		writerDef := `{"type":"record","name":"R","fields":[` +
			`{"name":"a","type":"string"},{"name":"b","type":"string"}]}`
		type writerValue struct {
			A string `avro:"a"`
			B string `avro:"b"`
		}
		payload, err := NewAvroSchema(writerDef, nil).Encode(writerValue{A: "x", B: "y"})
		require.NoError(t, err)

		configured := NewAvroSchema(configuredDef, nil)
		c := &client{lookupService: &schemaLookupService{
			schema: &internal.LookupSchema{SchemaType: internal.SchemaType(AVRO), Data: []byte(writerDef)},
		}}
		msg := &message{
			payLoad:         payload,
			schema:          configured,
			schemaVersion:   []byte{1},
			schemaInfoCache: newSchemaInfoCache(c, "topic", configured),
		}
		var v writerValue
		require.NoError(t, msg.GetSchemaValue(&v))
		assert.Equal(t, writerValue{A: "x", B: "y"}, v)
	})
}
