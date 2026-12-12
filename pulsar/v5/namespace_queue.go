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
	"maps"
	"sync/atomic"

	"github.com/apache/pulsar-client-go/pulsar/log"
)

// queueNamespace runs a QueueConsumer subscribed to a namespace, its parent: a watch of the topics
// of the namespace, and a child queue consumer of each topic, which puts its messages into the
// parent's queue, each id naming the topic. The acknowledgments of a message go to the child of
// its topic. Nothing here is called with a lock held: the parent keeps no state of its own about
// the topics, only whether it is closed.
type queueNamespace[T any] struct {
	parent *QueueConsumer[T]
	nsMembers[*QueueConsumer[T]]
	closed atomic.Bool
}

// startNamespaceQueue is SubscribeQueue's namespace path: it returns the parent once the watch has
// the initial set of topics and each of them has been attached once, or has failed to. attach
// subscribes the child of a topic, with child as its spec. A failure closes what was started.
func startNamespaceQueue[T any](ctx context.Context, c *Client, s *Schema[T], o QueueConsumerOptions,
	d topicsWatchDeps,
	attach func(ctx context.Context, topic string, child *nsChildSpec[T]) (*QueueConsumer[T], error),
) (*QueueConsumer[T], error) {
	ns := *o.Namespace
	ns.PropertyFilters = maps.Clone(ns.PropertyFilters)
	o.Namespace = &ns
	parent := newQueueConsumer(c, s, o, nil)
	parent.topic = "namespace://" + ns.Name
	parent.log = c.internals.Logger.SubLogger(log.Fields{"namespace": ns.Name, "subscription": o.Subscription})
	n := &queueNamespace[T]{parent: parent}
	parent.ns = n
	// The parent keeps nothing about a topic once its child has closed, so it needs no onClosed.
	n.nsMembers = newNSMembers(d, &ns, newNamespaceTopics(
		func(ctx context.Context, topic string) (*QueueConsumer[T], error) {
			return attach(ctx, topic, &nsChildSpec[T]{
				queue: parent.queue,
				stamp: func(m *Message[T]) *Message[T] {
					m.id.parentTopic = &topic
					return m
				},
			})
		}, nil, parent.log))
	if err := n.start(ctx, c, parent); err != nil {
		_ = parent.Close()
		return nil, err
	}
	return parent, nil
}

// queueChildOptions returns the options of the child of topic of a namespace consumer with
// options o: the child of a named consumer is named after it and the topic, and the child of an
// unnamed one is unnamed.
func queueChildOptions(o QueueConsumerOptions, topic string) QueueConsumerOptions {
	o.Topic, o.Namespace = topic, nil
	if o.Name != "" {
		o.Name += "-" + localTopicName(topic)
	}
	return o
}

// topicOf returns the topic of the message with id, which the topic's child stamped. It fails
// once the parent is closed, and for an id that names no topic.
func (n *queueNamespace[T]) topicOf(id MessageID) (string, error) {
	if n.isClosed() {
		return "", errQueueConsumerClosed
	}
	if id.parentTopic == nil {
		return "", newError(CategoryInvalidConfiguration, "the message id does not come from a namespace consumer", nil)
	}
	return *id.parentTopic, nil
}

// ack acknowledges id on the child of its topic. The id of a topic without a child is dropped,
// as is the id of a child that closed because its topic left the set meanwhile.
func (n *queueNamespace[T]) ack(ctx context.Context, id MessageID) error {
	topic, err := n.topicOf(id)
	if err != nil {
		return err
	}
	child, ok := n.topics.attached(topic)
	if !ok {
		return nil
	}
	err = child.Ack(ctx, id)
	if left, _ := n.left(topic, child, err); left {
		return nil
	}
	return err
}

// ackWithTxn acknowledges id in txn on the child of its topic. The id of a topic that is not in
// the set is dropped, but a topic in the set without a child fails it with ErrNotConnected, since
// its messages will be redelivered. A child that closed meanwhile, because its topic left the set,
// counts the same way: the call fails with ErrNotConnected if the topic is in the set again.
func (n *queueNamespace[T]) ackWithTxn(ctx context.Context, id MessageID, txn *Transaction) error {
	topic, err := n.topicOf(id)
	if err != nil {
		return err
	}
	child, ok := n.topics.attached(topic)
	switch {
	case ok:
	case n.topics.inSet(topic):
		return newError(CategoryNotConnected,
			fmt.Sprintf("the consumer of topic %s is not attached; its messages will be redelivered", topic), nil)
	case n.isClosed(): // close empties the set
		return errQueueConsumerClosed
	default:
		return nil
	}
	err = child.AckWithTxn(ctx, id, txn)
	left, rejoined := n.left(topic, child, err)
	switch {
	case !left:
		return err
	case rejoined:
		// Not wrapping err, the child's ErrAlreadyClosed, which would make the result match it too.
		return newError(CategoryNotConnected,
			fmt.Sprintf("the consumer of topic %s was replaced during the acknowledgment; its messages will be "+
				"redelivered", topic), nil)
	default:
		return nil
	}
}

// nack negatively acknowledges id on the child of its topic, and ignores it if there is none, or
// if the id names no topic.
func (n *queueNamespace[T]) nack(id MessageID) {
	if id.parentTopic == nil || n.isClosed() {
		return
	}
	if child, ok := n.topics.attached(*id.parentTopic); ok {
		child.Nack(id)
	}
}

// left reports whether err, the failure of child, the child of topic, comes from child having
// closed because topic left the set, while the parent is open, and if so whether topic is in the
// set again, as it is when it left and joined again since.
func (n *queueNamespace[T]) left(topic string, child *QueueConsumer[T], err error) (left, rejoined bool) {
	if !errors.Is(err, ErrAlreadyClosed) {
		return false, false
	}
	// close marks the parent closed before it empties the set, so the set is read first.
	current, attached := n.topics.attached(topic)
	inSet := n.topics.inSet(topic)
	if n.isClosed() || attached && current == child {
		return false, false
	}
	return true, inSet
}

func (n *queueNamespace[T]) isClosed() bool { return n.closed.Load() }

// close marks the parent closed, then closes the members and the queue (see nsMembers.close). The
// parent's Close calls it once.
func (n *queueNamespace[T]) close() {
	n.closed.Store(true)
	n.nsMembers.close(n.parent.client, n.parent, n.parent.queue.close)
}
