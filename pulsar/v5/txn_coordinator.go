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
	"net/url"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// txnDeps are the v4 client internals the transaction machinery uses.
type txnDeps struct {
	pool internal.ConnectionPool
	rpc  internal.RPCClient
	// lookup is used for GetBrokerAddress only.
	lookup internal.LookupService
	// serviceHost returns the service URL's next host.
	serviceHost      func() (*url.URL, error)
	logger           log.Logger
	tls              bool
	listenerName     string
	operationTimeout time.Duration
}

func txnDepsFrom(c *Client) txnDeps {
	lookup := c.internals.LookupService
	return txnDeps{
		pool:             c.internals.CnxPool,
		rpc:              c.internals.RPCClient,
		lookup:           lookup,
		serviceHost:      func() (*url.URL, error) { return (*lookup.ServiceNameResolver()).ResolveHost() },
		logger:           c.internals.Logger,
		tls:              c.internals.TLSEnabled,
		listenerName:     c.listenerName,
		operationTimeout: c.internals.OperationTimeout,
	}
}
