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

// Package pulsarv5 is the Apache Pulsar V5 client API, for scalable topics.
//
// A scalable topic, named topic://<tenant>/<namespace>/<name>, is made of segments that the broker
// splits and merges as its load changes. The client follows these changes, so an application sees
// a single topic, and the messages of a key stay in order across them. A regular persistent://
// topic can be used too, through the migration bridge.
//
// The package lives in the directory pulsar/v5 and is named pulsarv5.
//
// # Client
//
// NewClient creates a Client from ClientOptions. It connects to the brokers when it needs to, and
// one Client serves all the producers and consumers of an application. Client.Close closes them
// all. Each blocking call takes a context, whose deadline and cancellation bound the call.
//
// # Producer
//
// NewProducer creates a Producer[T], which encodes the values of type T with a Schema[T], such as
// StringSchema or one that JSONSchema returns. Send publishes a message and waits until the broker
// has it; SendAsync returns at once and passes the outcome to a callback; Flush waits for the
// pending sends. The key of a message routes it to a segment, and the messages of a key are
// published in the order they were sent, also across splits and merges.
//
//	p, err := pulsarv5.NewProducer(ctx, client, pulsarv5.StringSchema(),
//		pulsarv5.ProducerOptions{Topic: "topic://public/default/orders"})
//	if err != nil {
//		return err
//	}
//	defer p.Close()
//	id, err := p.Send(ctx, &pulsarv5.ProducerMessage[string]{Key: "order-42", Value: "paid"})
//
// # Queue consumer
//
// SubscribeQueue creates a QueueConsumer[T], which shares the messages of a subscription with the
// other consumers of that subscription, with no ordering guarantee. Receive returns the next
// message; Ack acknowledges it, and Nack has it redelivered later. A DeadLetterPolicy forwards the
// messages that keep failing to a dead-letter topic.
//
//	q, err := pulsarv5.SubscribeQueue(ctx, client, pulsarv5.StringSchema(),
//		pulsarv5.QueueConsumerOptions{Topic: "topic://public/default/orders", Subscription: "billing"})
//	if err != nil {
//		return err
//	}
//	defer q.Close()
//	m, err := q.Receive(ctx)
//	if err != nil {
//		return err
//	}
//	// Process m.Value(), then:
//	err = q.Ack(ctx, m.ID())
//
// # Errors
//
// The errors of the package have a category, which errors.Is matches against the Err* sentinels,
// such as ErrNotFound or ErrTimeout; errors.As finds the *Error that carries the category, a
// message and the cause. The exceptions are the context errors that a call returns when its ctx
// ends.
//
//	if errors.Is(err, pulsarv5.ErrNotFound) {
//		// The topic does not exist and cannot be created.
//	}
//
// The client retries transient failures itself, such as a lost connection or a segment that is
// sealed under a send, and reports them only once its retries are exhausted.
package pulsarv5
