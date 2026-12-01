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
	"github.com/apache/pulsar-client-go/pulsar/auth"
)

func main() {
	oauth := pulsar.NewAuthenticationOAuth2(map[string]string{
		auth.ConfigParamType:      auth.ConfigParamTypeClientCredentials,
		auth.ConfigParamIssuerURL: "https://issuer.example.com",
		auth.ConfigParamAudience:  "urn:sn:pulsar:example:cluster",
		auth.ConfigParamKeyFile:   "file:///path/to/credentials.json",
	})

	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:            "pulsar+ssl://broker.example.com:6651",
		Authentication: oauth,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		Topic: "persistent://public/default/oauth2-example-topic",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	msgID, err := producer.Send(context.Background(), &pulsar.ProducerMessage{
		Payload: []byte("hello with oauth2"),
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Published message %s\n", msgID)
}
