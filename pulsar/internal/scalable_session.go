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
	"net/url"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
)

// ScalableSessionKind identifies the type of a scalable-topic session on a connection.
type ScalableSessionKind int

const (
	// ScalableSessionDagWatch is a segment-DAG watch session, keyed by session_id.
	ScalableSessionDagWatch ScalableSessionKind = 1
	// ScalableSessionAssignment is a stream-consumer assignment session, keyed by consumer_id.
	ScalableSessionAssignment ScalableSessionKind = 2
	// ScalableSessionTcWatch is a transaction-coordinator assignments watch session, keyed by watch_id.
	ScalableSessionTcWatch ScalableSessionKind = 3
	// ScalableSessionTopicsWatch is a namespace scalable-topics watch session, keyed by watch_id.
	ScalableSessionTopicsWatch ScalableSessionKind = 4
)

// ProxyToAnyBrokerURL is a sentinel logical address. A connection whose logical address is this URL
// asks the proxy at its physical address to pair it with a broker of the proxy's choice: CONNECT
// carries an empty proxy_to_broker_url.
var ProxyToAnyBrokerURL = &url.URL{Scheme: "pulsar", Host: "proxy-to-any-broker.pulsar.invalid:0"}

// ScalableSessionHandler receives commands for a scalable-topic session.
type ScalableSessionHandler interface {
	// HandleScalableCommand runs on the connection read goroutine; it must not block. It may run
	// after UnregisterScalableSession has returned, and concurrently with ScalableSessionClosed,
	// so a handler must accept a command for a session that it has already left.
	HandleScalableCommand(cmd *pb.BaseCommand)
	// ScalableSessionClosed is called once when the connection closes. It runs inside the
	// connection's closeOnce, possibly with the connection pool's lock held (when the pool's idle
	// reaper closes the connection), so it must not block, call Close, or get a connection
	// synchronously.
	ScalableSessionClosed()
}

type scalableKey struct {
	kind ScalableSessionKind
	id   uint64
}

var (
	errUnableRegisterScalableSession = errors.New("unable register scalable session when con closed")
	errScalableSessionExists         = errors.New("scalable session already registered")
)

func (c *connection) setBrokerFeatureFlags(f *pb.FeatureFlags) {
	c.brokerFeatureFlags.Store(f)
}

func (c *connection) SupportsScalableTopics() bool {
	return c.brokerFeatureFlags.Load().GetSupportsScalableTopics()
}

func (c *connection) SupportsTCMetadataDiscovery() bool {
	return c.brokerFeatureFlags.Load().GetSupportsTcMetadataDiscovery()
}

func (c *connection) SupportsTopicWatchers() bool {
	return c.brokerFeatureFlags.Load().GetSupportsTopicWatchers()
}

func (c *connection) RegisterScalableSession(kind ScalableSessionKind, id uint64, h ScalableSessionHandler) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.getState() == connectionClosed {
		return errUnableRegisterScalableSession
	}
	key := scalableKey{kind, id}
	if _, ok := c.scalableSessions[key]; ok {
		return errScalableSessionExists
	}
	c.scalableSessions[key] = h
	return nil
}

func (c *connection) UnregisterScalableSession(kind ScalableSessionKind, id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.scalableSessions, scalableKey{kind, id})
}

func (c *connection) scalableSession(kind ScalableSessionKind, id uint64) (ScalableSessionHandler, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	h, ok := c.scalableSessions[scalableKey{kind, id}]
	return h, ok
}

func (c *connection) handleScalableTopicUpdate(cmd *pb.BaseCommand) {
	id := cmd.GetScalableTopicUpdate().GetSessionId()
	if h, ok := c.scalableSession(ScalableSessionDagWatch, id); ok {
		h.HandleScalableCommand(cmd)
	} else {
		c.log.WithField("sessionID", id).Debug("Scalable topic update for unknown session, ignoring")
	}
}

func (c *connection) handleScalableTopicAssignmentUpdate(cmd *pb.BaseCommand) {
	id := cmd.GetScalableTopicAssignmentUpdate().GetConsumerId()
	if h, ok := c.scalableSession(ScalableSessionAssignment, id); ok {
		h.HandleScalableCommand(cmd)
	} else {
		c.log.WithField("consumerID", id).Debug("Scalable topic assignment update for unknown consumer, ignoring")
	}
}

func (c *connection) handleWatchTcAssignmentsUpdate(cmd *pb.BaseCommand) {
	id := cmd.GetWatchTcAssignmentsUpdate().GetWatchId()
	if h, ok := c.scalableSession(ScalableSessionTcWatch, id); ok {
		h.HandleScalableCommand(cmd)
	} else {
		c.log.WithField("watchID", id).Debug("TC assignments update for unknown watch, ignoring")
	}
}

func (c *connection) handleWatchScalableTopicsUpdate(cmd *pb.BaseCommand) {
	id := cmd.GetWatchScalableTopicsUpdate().GetWatchId()
	if h, ok := c.scalableSession(ScalableSessionTopicsWatch, id); ok {
		h.HandleScalableCommand(cmd)
	} else {
		c.log.WithField("watchID", id).Debug("Scalable topics watch update for unknown watch, ignoring")
	}
}
