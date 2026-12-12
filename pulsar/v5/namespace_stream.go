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
	"sync"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// streamNamespace runs a StreamConsumer subscribed to a namespace, its parent: a watch of the
// topics of the namespace, and a child stream consumer of each topic, which puts its messages into
// the parent's queue. As each message enters the queue, stamp gives it the cross-topic vector.
//
// mu guards closed and latest. stamp runs with the queue's lock held, so mu is taken after the
// queue's lock and never before it, and no child, watch or queue is called with mu held.
type streamNamespace[T any] struct {
	parent *StreamConsumer[T]
	nsMembers[*StreamConsumer[T]]

	mu     sync.Mutex
	closed bool
	// latest is the id of the latest message that each topic put into the queue, as the topic's
	// child built it. forget removes the entry of a topic once its child has closed.
	latest map[string]MessageID
}

// startNamespaceStream is SubscribeStream's namespace path: it returns the parent once the watch
// has the initial set of topics and each of them has been attached once, or has failed to. attach
// subscribes the child of a topic, with child as its spec. A failure closes what was started.
func startNamespaceStream[T any](ctx context.Context, c *Client, s *Schema[T], o StreamConsumerOptions,
	d topicsWatchDeps,
	attach func(ctx context.Context, topic string, child *nsChildSpec[T]) (*StreamConsumer[T], error),
) (*StreamConsumer[T], error) {
	ns := *o.Namespace
	ns.PropertyFilters = maps.Clone(ns.PropertyFilters)
	o.Namespace = &ns
	parent := newStreamConsumer(c, s, o, nil, nil)
	parent.topic = "namespace://" + ns.Name
	parent.log = c.internals.Logger.SubLogger(log.Fields{
		"namespace": ns.Name, "subscription": parent.opts.Subscription, "consumerName": parent.Name(),
	})
	n := &streamNamespace[T]{parent: parent, latest: make(map[string]MessageID)}
	parent.ns = n
	n.nsMembers = newNSMembers(d, &ns, newNamespaceTopics(
		func(ctx context.Context, topic string) (*StreamConsumer[T], error) {
			return attach(ctx, topic, &nsChildSpec[T]{
				queue: parent.queue,
				stamp: func(m *Message[T]) *Message[T] { return n.stamp(topic, m) },
			})
		}, n.forget, parent.log))
	if err := n.start(ctx, c, parent); err != nil {
		_ = parent.Close()
		return nil, err
	}
	return parent, nil
}

// streamChildOptions returns the options of the child of topic of a namespace consumer with
// options o, whose name is set.
func streamChildOptions(o StreamConsumerOptions, topic string) StreamConsumerOptions {
	o.Topic, o.Namespace = topic, nil
	o.Name += "-" + localTopicName(topic)
	return o
}

// stamp gives m, which the child of topic is putting into the queue, the cross-topic vector: the
// position vector of the latest message that each topic has put into the queue, m for topic. m
// also keeps the ids of those messages, as their children built them, in topicIDs. It runs with
// the queue's lock held, so the vectors follow the queue's order.
func (n *streamNamespace[T]) stamp(topic string, m *Message[T]) *Message[T] {
	n.mu.Lock()
	defer n.mu.Unlock()
	// The id as the child built it: the entries of latest never carry the fields set below, so the
	// ids do not nest.
	n.latest[topic] = m.id
	m.id.parentTopic = &topic
	m.id.multiTopic = make(map[string]map[int64]pulsar.MessageID, len(n.latest))
	for t, id := range n.latest {
		m.id.multiTopic[t] = id.positionVector()
	}
	m.id.topicIDs = maps.Clone(n.latest)
	return m
}

// forget removes the entry of topic from latest once child, the topic's child, has closed, unless
// a newer child of the topic, which joined the set again, has put a message into the queue since.
func (n *streamNamespace[T]) forget(topic string, child *StreamConsumer[T]) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if id, ok := n.latest[topic]; ok && id.consumer == child.uid {
		delete(n.latest, topic)
	}
}

// nsStreamAck is what ackCumulative acknowledges on the child of a topic.
type nsStreamAck[T any] struct {
	topic string
	child *StreamConsumer[T]
	id    MessageID
}

// ackCumulative acknowledges cumulatively, in txn unless it is nil, the part of id of each topic on
// the topic's child. It resolves every topic before sending anything: a topic that is not attached
// is skipped, unless txn is set and the topic is still in the set, which fails the call with
// ErrNotConnected. It fails with ErrAlreadyClosed if a topic was skipped because the parent was
// closed meanwhile. It tries every topic and returns the first failure; a child that has closed
// because its topic left the set meanwhile counts as skipped, unless txn is set and the topic is in
// the set again, which fails the call with ErrNotConnected.
func (n *streamNamespace[T]) ackCumulative(ctx context.Context, id MessageID, txn pulsar.Transaction) error {
	if id.multiTopic == nil {
		return newError(CategoryInvalidConfiguration, "the message id does not come from a namespace consumer", nil)
	}
	acks := make([]nsStreamAck[T], 0, len(id.multiTopic))
	skipped := false
	for topic, vector := range id.multiTopic {
		child, ok := n.topics.attached(topic)
		if !ok {
			if txn != nil && n.topics.inSet(topic) {
				return newError(CategoryNotConnected,
					fmt.Sprintf("the consumer of topic %s is not attached; its messages will be redelivered", topic), nil)
			}
			skipped = true
			continue
		}
		// An id that the child did not deliver, as when the topic's child was replaced since,
		// acknowledges as a restored one.
		tid, ok := id.topicIDs[topic]
		if !ok {
			tid = newStreamMessageID(noSegment, nil, vector)
		}
		acks = append(acks, nsStreamAck[T]{topic: topic, child: child, id: tid})
	}
	// close marks the parent closed before it empties the set: a topic skipped because close emptied
	// it shows here.
	if skipped && n.isClosed() {
		return errStreamConsumerClosed
	}
	var first error
	for _, a := range acks {
		err := a.child.ackCumulative(ctx, a.id, txn)
		if err == nil {
			continue
		}
		switch left, rejoined := n.left(a, err); {
		case !left:
		case rejoined && txn != nil:
			// Not wrapping err, the child's ErrAlreadyClosed, which would make the result match it too.
			err = newError(CategoryNotConnected,
				fmt.Sprintf("the consumer of topic %s was replaced during the acknowledgment; its messages will be "+
					"redelivered", a.topic), nil)
		default:
			err = nil
		}
		if err != nil && first == nil {
			first = err
		}
	}
	return first
}

// left reports whether err, the failure of a, comes from the child of a having closed because its
// topic left the set, while the parent is open, and if so whether the topic is in the set again, as
// it is when it left and joined again since.
func (n *streamNamespace[T]) left(a nsStreamAck[T], err error) (left, rejoined bool) {
	if !errors.Is(err, ErrAlreadyClosed) {
		return false, false
	}
	// close marks the parent closed before it empties the set, so the set is read first.
	current, attached := n.topics.attached(a.topic)
	inSet := n.topics.inSet(a.topic)
	if n.isClosed() || attached && current == a.child {
		return false, false
	}
	return true, inSet
}

func (n *streamNamespace[T]) isClosed() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.closed
}

// close marks the parent closed, then closes the members and the queue (see nsMembers.close). The
// parent's Close calls it once.
func (n *streamNamespace[T]) close() {
	n.mu.Lock()
	n.closed = true
	n.mu.Unlock()
	n.nsMembers.close(n.parent.client, n.parent, n.parent.queue.close)
}
