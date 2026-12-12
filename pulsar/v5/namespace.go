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
