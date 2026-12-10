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

package internal

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// TopicName abstract a struct contained in a Topic
type TopicName struct {
	Domain    string
	Tenant    string
	Namespace string
	Topic     string
	Name      string
	Partition int
}

const (
	publicTenant           = "public"
	defaultNamespace       = "default"
	partitionedTopicSuffix = "-partition-"

	// DomainTopic is the domain of a scalable topic (topic://tenant/namespace/name).
	DomainTopic = "topic"
	// DomainSegment is the domain of a segment of a scalable topic
	// (segment://tenant/namespace/parent/descriptor).
	DomainSegment = "segment"
)

// IsScalableDomain reports whether the topic uses the scalable-topics domains (topic:// or segment://).
func IsScalableDomain(tn *TopicName) bool {
	return tn != nil && (tn.Domain == DomainTopic || tn.Domain == DomainSegment)
}

// parseScalableTopicName parses topic:// and segment:// names. For a segment, Topic is "<parent>/<descriptor>".
func parseScalableTopicName(domain, rest, full string) (*TopicName, error) {
	parts := strings.SplitN(rest, "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return nil, errors.New("Invalid topic name: " + full)
	}
	last := parts[2]
	slashes := strings.Count(last, "/")
	if (domain == DomainTopic && slashes != 0) ||
		(domain == DomainSegment && (slashes != 1 || strings.HasPrefix(last, "/") || strings.HasSuffix(last, "/"))) {
		return nil, errors.New("Invalid topic name: " + full)
	}
	return &TopicName{
		Domain:    domain,
		Tenant:    parts[0],
		Namespace: parts[0] + "/" + parts[1],
		Topic:     last,
		Name:      full,
		Partition: -1,
	}, nil
}

// ParseTopicName parse the given topic name and return TopicName.
func ParseTopicName(topic string) (*TopicName, error) {
	// The topic name can be in two different forms, one is fully qualified topic name,
	// the other one is short topic name
	if !strings.Contains(topic, "://") {
		// The short topic name can be:
		// - <topic>
		// - <tenant>/<namespace>/<topic>
		// - <tenant>/<cluster>/<namespace>/<topic>
		parts := strings.Split(topic, "/")
		if len(parts) == 3 || len(parts) == 4 {
			topic = "persistent://" + topic
		} else if len(parts) == 1 {
			topic = "persistent://" + publicTenant + "/" + defaultNamespace + "/" + parts[0]
		} else {
			return nil, errors.New(
				"Invalid short topic name '" + topic +
					"', it should be in the format of <tenant>/<namespace>/<topic> or <topic>")
		}
	}

	tn := &TopicName{}

	// The fully qualified topic name can be in two different forms:
	// new:    persistent://tenant/namespace/topic
	// legacy: persistent://tenant/cluster/namespace/topic
	parts := strings.SplitN(topic, "://", 2)
	domain := parts[0]
	if domain == DomainTopic || domain == DomainSegment {
		return parseScalableTopicName(domain, parts[1], topic)
	}
	if domain != "persistent" && domain != "non-persistent" {
		return nil, errors.New("Invalid topic domain: " + domain)
	}
	tn.Domain = domain

	rest := parts[1]
	var err error

	// The rest of the name can be in different forms:
	// new:    tenant/namespace/<localName>
	// legacy: tenant/cluster/namespace/<localName>
	// Examples of localName:
	// 1. some/name/xyz//
	// 2. /xyz-123/feeder-2
	parts = strings.SplitN(rest, "/", 4)
	tn.Tenant = parts[0]
	if len(parts) == 3 {
		// New topic name without cluster name
		tn.Namespace = parts[0] + "/" + parts[1]
		tn.Topic = parts[2]
	} else if len(parts) == 4 {
		// Legacy topic name that includes cluster name
		tn.Namespace = fmt.Sprintf("%s/%s/%s", parts[0], parts[1], parts[2])
		tn.Topic = parts[3]
	} else {
		return nil, errors.New("Invalid topic name: " + topic)
	}

	tn.Name = topic
	tn.Partition, err = getPartitionIndex(topic)
	if err != nil {
		return nil, err
	}

	return tn, nil
}

// IsNonPersistentTopic reports whether the topic is in the non-persistent domain. A short topic
// name has no domain and resolves to a persistent topic.
func IsNonPersistentTopic(topic string) bool {
	return strings.HasPrefix(topic, "non-persistent://")
}

func TopicNameWithoutPartitionPart(tn *TopicName) string {
	if tn == nil {
		return ""
	}
	if tn.Partition < 0 {
		return tn.Name
	}
	idx := strings.LastIndex(tn.Name, partitionedTopicSuffix)
	if idx > 0 {
		return tn.Name[:idx]
	}
	return tn.Name
}

// IsPartitionTopicName reports whether topic names a partition of a partitioned topic, that is whether
// its local name ends with a "-partition-<index>" suffix where index is a canonical non-negative decimal
// integer within int32 range. A "-partition-" token elsewhere, e.g. in the namespace or in the middle of
// the local name, does not make the topic a partition. This matches how the Java client derives the
// partition index.
func IsPartitionTopicName(topic string) bool {
	idx := strings.LastIndex(topic, partitionedTopicSuffix)
	if idx < 0 {
		return false
	}
	suffix := topic[idx+len(partitionedTopicSuffix):]
	// Parse as a 32-bit integer, like Java's Integer.parseInt, so an index out of int32 range is rejected.
	partition, err := strconv.ParseInt(suffix, 10, 32)
	return err == nil && partition >= 0 && strconv.FormatInt(partition, 10) == suffix
}

func getPartitionIndex(topic string) (int, error) {
	if strings.Contains(topic, partitionedTopicSuffix) {
		idx := strings.LastIndex(topic, "-") + 1
		return strconv.Atoi(topic[idx:])
	}
	return -1, nil
}

func IsV2TopicName(tn *TopicName) bool {
	parts := strings.Split(tn.Namespace, "/")
	// Legacy topic name that includes cluster name
	// tn.Namespace = fmt.Sprintf("%s/%s/%s", parts[0], parts[1], parts[2])
	return len(parts) != 3
}

func GetTopicRestPath(tn *TopicName) string {
	return fmt.Sprintf("%s/%s/%s", tn.Domain, tn.Namespace, url.QueryEscape(tn.Topic))
}
