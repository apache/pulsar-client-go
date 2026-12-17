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

package main

import (
	"context"
	"fmt"
	"log"

	"github.com/apache/pulsar-client-go/pulsar"
)

type userEvent struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

const userEventSchemaDef = `{
	"type": "record",
	"name": "UserEvent",
	"namespace": "example",
	"fields": [
		{"name": "id", "type": "int"},
		{"name": "name", "type": "string"}
	]
}`

func main() {
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: "pulsar://localhost:6650",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	schema, err := pulsar.NewJSONSchemaWithValidation(userEventSchemaDef, nil)
	if err != nil {
		log.Fatal(err)
	}

	topic := "json-schema-example-topic"
	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		Topic:  topic,
		Schema: schema,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	consumer, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            "schema-example-sub",
		Schema:                      schema,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer consumer.Close()

	ctx := context.Background()
	if _, err := producer.Send(ctx, &pulsar.ProducerMessage{
		Value: &userEvent{ID: 1, Name: "alice"},
	}); err != nil {
		log.Fatal(err)
	}

	msg, err := consumer.Receive(ctx)
	if err != nil {
		log.Fatal(err)
	}

	var received userEvent
	if err := msg.GetSchemaValue(&received); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Received event: id=%d name=%s\n", received.ID, received.Name)

	if err := consumer.Ack(msg); err != nil {
		log.Fatal(err)
	}
}
