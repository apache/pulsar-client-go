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
	"reflect"

	"github.com/apache/pulsar-client-go/pulsar"
)

func main() {
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: "pulsar://localhost:6650",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	topic := "tableview-example-topic"
	schema := pulsar.NewStringSchema(nil)

	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		Topic:  topic,
		Schema: schema,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("key-%d", i)
		value := fmt.Sprintf("value-%d", i)
		if _, err := producer.Send(ctx, &pulsar.ProducerMessage{
			Key:   key,
			Value: value,
		}); err != nil {
			log.Fatal(err)
		}
	}

	var valueType string
	tv, err := client.CreateTableView(pulsar.TableViewOptions{
		Topic:           topic,
		Schema:          schema,
		SchemaValueType: reflect.TypeOf(&valueType),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer tv.Close()

	// ForEach iterates the current snapshot; keys deleted by tombstones are removed
	// from the map and are absent here. Use ForEachAndListen to receive nil
	// deletion notifications for subsequent tombstones.
	if err := tv.ForEach(func(key string, val interface{}) error {
		fmt.Printf("key=%s value=%s\n", key, *(val.(*string)))
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	if v := tv.Get("key-0"); v != nil {
		fmt.Printf("lookup key-0: %s\n", *(v.(*string)))
	}
}
