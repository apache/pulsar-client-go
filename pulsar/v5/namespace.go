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
	"regexp"
	"strconv"
	"strings"
)

// NamespaceSelector selects the topics of a namespace subscription.
type NamespaceSelector struct {
	Name            string            // the namespace, as "tenant/namespace"
	PropertyFilters map[string]string // a topic matches when its properties hold every pair; empty matches all
}

// namespacePart matches the tenant and the namespace of a namespace name, as Java's NamedEntity.
var namespacePart = regexp.MustCompile(`^[-=:.\w]+$`)

// checkTarget fails with ErrInvalidConfiguration unless exactly one of topic and ns is set and
// ns.Name has two non-empty parts matching [-=:.\w]+, separated by "/".
func checkTarget(topic string, ns *NamespaceSelector) error {
	switch {
	case topic == "" && ns == nil:
		return newError(CategoryInvalidConfiguration, "a topic or a namespace is required", nil)
	case topic != "" && ns != nil:
		return newError(CategoryInvalidConfiguration, "set either a topic or a namespace, not both", nil)
	case ns == nil:
		return nil
	}
	tenant, local, ok := strings.Cut(ns.Name, "/")
	if !ok || !namespacePart.MatchString(tenant) || !namespacePart.MatchString(local) {
		return newError(CategoryInvalidConfiguration,
			"invalid namespace name "+strconv.Quote(ns.Name)+": want tenant/namespace", nil)
	}
	return nil
}

// localTopicName returns the local name of topic, the part after "topic://tenant/ns/".
func localTopicName(topic string) string {
	_, rest, ok := strings.Cut(topic, "://")
	if !ok {
		rest = topic
	}
	if parts := strings.SplitN(rest, "/", 3); len(parts) == 3 {
		return parts[2]
	}
	return rest
}

// nsChildSpec makes a single-topic consumer the child of a namespace consumer for one topic.
type nsChildSpec[T any] struct {
	queue *receiveQueue[T]              // the namespace consumer's queue; the child never closes it
	stamp func(*Message[T]) *Message[T] // applied to each message the child puts into queue
}

// nsMembers is what a namespace consumer, of either kind, runs to follow its namespace: the watch
// of the namespace's topics, which offers each new set to topics, and the child, of type C, of
// each topic of the set.
type nsMembers[C nsChild] struct {
	watch  *topicsWatch
	topics *namespaceTopics[C]
}

// newNSMembers returns the members of a consumer of the namespace ns, whose children topics keeps.
// Nothing runs before start.
func newNSMembers[C nsChild](d topicsWatchDeps, ns *NamespaceSelector, topics *namespaceTopics[C]) nsMembers[C] {
	return nsMembers[C]{watch: newTopicsWatch(d, ns.Name, ns.PropertyFilters, topics.offer), topics: topics}
}

// start waits for the initial set of topics, bounded by ctx and, when ctx has no deadline, by the
// operation timeout of c, then for the first attach of each of them, bounded by ctx, then
// registers parent, the namespace consumer, with c. On failure, the caller closes the parent.
func (m nsMembers[C]) start(ctx context.Context, c *Client, parent child) error {
	initial, err := m.watch.start(ctx, c.internals.OperationTimeout)
	if err == nil {
		err = m.topics.start(ctx, initial)
	}
	if err == nil {
		err = c.addChild(parent)
	}
	return err
}

// close stops the watch, then calls closeQueue, which closes the queue that the children share,
// releasing their receive loops waiting for room in it and the callers of Receive, then closes the
// children, cancelling the attaches in flight, waits for them, and unregisters parent from c.
func (m nsMembers[C]) close(c *Client, parent child, closeQueue func()) {
	m.watch.close()
	closeQueue()
	m.topics.close()
	c.removeChild(parent)
}
