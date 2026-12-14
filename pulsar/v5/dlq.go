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
	"fmt"
	"maps"
	"strings"
	"sync"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// The properties that a dead-letter message carries, which tell where it came from. They are the
// names the other Pulsar clients use.
const (
	dlqPropertyRealTopic        = "REAL_TOPIC"
	dlqPropertyRealSubscription = "REAL_SUBSCRIPTION"
	dlqPropertyOriginMessageID  = "ORIGIN_MESSAGE_ID"
)

// DeadLetterPolicy sends the messages that keep failing to a dead-letter topic: once a message has
// been redelivered more than MaxRedeliveries times, the consumer forwards it there and
// acknowledges it, instead of delivering it to the application again.
type DeadLetterPolicy struct {
	// MaxRedeliveries is the number of redeliveries after which a message is dead-lettered: the
	// delivery whose redelivery count exceeds it is forwarded instead of delivered.
	MaxRedeliveries uint32
	// Topic is the dead-letter topic, a scalable topic. "" means the default,
	// topic://<tenant>/<namespace>/<local name>-DLQ, named after the consumed topic, also when that
	// is a regular topic consumed through the migration bridge.
	Topic string
}

// defaultDLQTopic returns the default dead-letter topic of topic, as Java's resolveDlqTopic does:
// the scalable topic topic://<tenant>/<namespace>/<local name>-DLQ, whether topic is a topic://
// name, a regular name consumed through the migration bridge, or a short name. It fails with
// ErrInvalidConfiguration if topic cannot be parsed.
func defaultDLQTopic(topic string) (string, error) {
	tn, err := internal.ParseTopicName(topic)
	if err != nil || tn.Topic == "" {
		return "", newError(CategoryInvalidConfiguration,
			fmt.Sprintf("cannot derive the dead-letter topic of %q", topic), err)
	}
	local := tn.Topic
	if tn.Domain == internal.DomainSegment {
		// The local name of a segment is <parent>/<descriptor>: use its parent's.
		local, _, _ = strings.Cut(local, "/")
	}
	// The namespace of a name with a cluster is <tenant>/<cluster>/<namespace>.
	namespace := tn.Namespace[strings.LastIndex(tn.Namespace, "/")+1:]
	return fmt.Sprintf("%s%s/%s/%s-DLQ", topicScheme, tn.Tenant, namespace, local), nil
}

// dlqForwarder forwards the messages of a queue consumer to its dead-letter topic. It creates the
// producer when the first message needs it, and shares it among the segment loops.
type dlqForwarder struct {
	client       *Client
	topic        string // the dead-letter topic
	maxRedeliver uint32
	sourceTopic  string
	subscription string
	// send publishes m to the dead-letter topic. It is the producer's send, except in tests.
	send func(ctx context.Context, m *ProducerMessage[[]byte]) error

	mu       sync.Mutex
	producer *Producer[[]byte] // guarded by mu; nil until a creation succeeds
	closed   bool              // guarded by mu
}

// newDLQForwarder returns a forwarder for the messages of sourceTopic that subscription
// receives, with p, whose Topic is set.
func newDLQForwarder(c *Client, p DeadLetterPolicy, sourceTopic, subscription string) *dlqForwarder {
	f := &dlqForwarder{
		client:       c,
		topic:        p.Topic,
		maxRedeliver: p.MaxRedeliveries,
		sourceTopic:  sourceTopic,
		subscription: subscription,
	}
	f.send = f.sendToProducer
	return f
}

// shouldForward reports whether a message with the redelivery count has exceeded the maximum.
func (f *dlqForwarder) shouldForward(redeliveryCount uint32) bool {
	return redeliveryCount > f.maxRedeliver
}

// forward publishes m, whose id is id, to the dead-letter topic, with its payload, key, event time
// and properties, and the properties that tell its origin. It returns once the broker has
// accepted the message, or ctx ends.
func (f *dlqForwarder) forward(ctx context.Context, m pulsar.Message, id MessageID) error {
	props := make(map[string]string, len(m.Properties())+3)
	maps.Copy(props, m.Properties())
	props[dlqPropertyRealTopic] = f.sourceTopic
	props[dlqPropertyRealSubscription] = f.subscription
	props[dlqPropertyOriginMessageID] = id.String()
	msg := &ProducerMessage[[]byte]{
		Value:            m.Payload(),
		Key:              m.Key(),
		keyBase64Encoded: v5bridge.KeyBase64Encoded(m),
		Properties:       props,
	}
	// v4 reports an unset event time as the Unix epoch.
	if t := m.EventTime(); t.UnixMilli() != 0 {
		msg.EventTime = t
	}
	return f.send(ctx, msg)
}

func (f *dlqForwarder) sendToProducer(ctx context.Context, m *ProducerMessage[[]byte]) error {
	p, err := f.getProducer(ctx)
	if err != nil {
		return err
	}
	_, err = p.Send(ctx, m)
	return err
}

// getProducer returns the shared producer, which it creates if there is none. A failed creation is
// not kept: the next call tries again.
func (f *dlqForwarder) getProducer(ctx context.Context) (*Producer[[]byte], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, errQueueConsumerClosed
	}
	if f.producer == nil {
		p, err := NewProducer(ctx, f.client, BytesSchema(),
			ProducerOptions{Topic: f.topic, DisableBlockIfQueueFull: true})
		if err != nil {
			return nil, err
		}
		f.producer = p
	}
	return f.producer, nil
}

// close closes the producer, if one was created, without waiting for its pending sends, and keeps
// any later forward from creating one. It is idempotent.
func (f *dlqForwarder) close() {
	f.mu.Lock()
	p := f.producer
	f.producer = nil
	f.closed = true
	f.mu.Unlock()
	if p != nil {
		// The send of a forward that ctx abandoned may be pending, and the source of that forward
		// is redelivered: do not flush it.
		p.closeWithoutFlush()
	}
}
