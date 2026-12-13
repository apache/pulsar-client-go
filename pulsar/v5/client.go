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
	"crypto/tls"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// MetricsCardinality controls the label cardinality of client metrics.
type MetricsCardinality = pulsar.MetricsCardinality

// The metric cardinalities, re-exported so that applications need only this package.
const (
	// MetricsCardinalityNone labels the metrics with no topic information.
	MetricsCardinalityNone MetricsCardinality = pulsar.MetricsCardinalityNone
	// MetricsCardinalityTenant labels the metrics with the tenant.
	MetricsCardinalityTenant MetricsCardinality = pulsar.MetricsCardinalityTenant
	// MetricsCardinalityNamespace labels the metrics with the tenant and the namespace. It is the
	// default.
	MetricsCardinalityNamespace MetricsCardinality = pulsar.MetricsCardinalityNamespace
	// MetricsCardinalityTopic labels the metrics with the topic: for a scalable topic, the topic of
	// each segment.
	MetricsCardinalityTopic MetricsCardinality = pulsar.MetricsCardinalityTopic
)

// ClientOptions configures a Client. The zero value of each setting other than URL selects its
// default.
type ClientOptions struct {
	// URL is the service URL, such as pulsar://host:6650, pulsar+ssl://host:6651 or
	// http://host:8080. It is required.
	URL string
	// ListenerName is the name of the broker listener to connect through, for brokers that
	// advertise several. "" means the default listener.
	ListenerName string

	// ConnectionTimeout bounds the establishment of a connection to a broker, including the TLS
	// handshake. 0 means no bound but the operating system's.
	ConnectionTimeout time.Duration
	// OperationTimeout bounds each request to the broker, such as a lookup or the creation of the
	// producer or consumer of a segment. NewProducer and SubscribeQueue use it to bound the
	// resolution of the topic when their ctx has no deadline, and Producer.Close uses it to bound
	// the completion of the pending sends. 0 means 30 seconds.
	OperationTimeout time.Duration
	// KeepAliveInterval is the interval between the pings that check a connection; a connection
	// that receives nothing for twice the interval is closed and connected again. 0 means 30
	// seconds.
	KeepAliveInterval time.Duration
	// ConnectionMaxIdleTime closes a connection that has not been used for this long. 0 means 3
	// minutes; a positive value must be at least 1 minute, and a negative value keeps idle
	// connections open.
	ConnectionMaxIdleTime time.Duration
	// MaxConnectionsPerBroker is the number of connections to each broker. 0 means 1.
	MaxConnectionsPerBroker int

	// Authentication provides the credentials of the client, such as NewAuthenticationToken. nil
	// means no authentication.
	Authentication Authentication

	// TLSTrustCertsFilePath is the PEM file of the CA certificates that a broker's certificate is
	// verified with, on pulsar+ssl:// and https:// connections. "" means the system's.
	TLSTrustCertsFilePath string
	// TLSCertificateFile and TLSKeyFilePath are the PEM files of the certificate and key that the
	// client presents, for TLS authentication.
	TLSCertificateFile string
	TLSKeyFilePath     string
	// TLSAllowInsecureConnection accepts a broker certificate that cannot be verified. The default
	// is false.
	TLSAllowInsecureConnection bool
	// TLSValidateHostname checks that a broker's certificate matches its host name. The default is
	// false.
	TLSValidateHostname bool
	// TLSConfig, when set, is the TLS configuration of the connections, and the other TLS settings
	// are ignored.
	TLSConfig *tls.Config

	// MemoryLimitBytes bounds the memory held by the messages of the client. A message that a
	// producer is sending counts as its payload plus 1024 bytes: while the limit is reached, a send
	// waits, or fails with ErrMemoryBufferFull when DisableBlockIfQueueFull is set. A message that
	// a consumer has received and buffers ahead of the application counts as its payload, until
	// Receive, ReceiveBatch or Messages returns it; consumers never wait for memory, but the
	// consumer of each segment prefetches fewer messages while the usage is near the limit. The few
	// messages in transit between the consumer of a segment and the queue of the QueueConsumer,
	// about ten per segment, are not counted. 0 means 64 MiB; a negative value removes the limit:
	// the memory is still counted, but nothing waits for it.
	MemoryLimitBytes int64

	// Logger receives the logs of the client. nil means logrus's standard logger.
	Logger *slog.Logger
	// MetricsRegisterer registers the Prometheus metrics of the client. nil means
	// prometheus.DefaultRegisterer.
	MetricsRegisterer prometheus.Registerer
	// MetricsCardinality selects the topic labels of the metrics. 0 means
	// MetricsCardinalityNamespace.
	MetricsCardinality MetricsCardinality
}

// child is a resource (producer, consumer, watcher) owned by a Client.
type child interface{ closeByClient() }

// Client is the entry point of the V5 API.
type Client struct {
	v4        pulsar.Client
	internals *v5bridge.ClientInternals
	// listenerName is ClientOptions.ListenerName.
	listenerName string
	// txnDepsFn builds the dependencies of the transaction coordinator; nil means txnDepsFrom. It
	// is a seam for the tests.
	txnDepsFn func() txnDeps

	mu       sync.Mutex
	closed   bool
	children map[child]struct{}
	// txn is the transaction coordinator, made by the first NewTransaction.
	txn *txnCoordinator
	// writerSchemas caches the writer schemas that AutoConsumeSchema decodes with.
	writerSchemas *writerSchemas
	// fetches counts the writer schema fetches in flight; Close waits for them. Add is called under
	// mu while the client is open, so no Add races the Wait that follows closed being set.
	fetches sync.WaitGroup
}

// NewClient creates a client. It does not connect eagerly.
func NewClient(opts ClientOptions) (*Client, error) {
	if !validServiceURL(opts.URL) {
		return nil, newError(CategoryInvalidServiceURL, "invalid service URL: "+opts.URL, nil)
	}
	v4, err := pulsar.NewClient(toV4ClientOptions(opts))
	if err != nil {
		return nil, fromV4Error(err)
	}
	internals, ok := v5bridge.ClientInternalsOf(v4)
	if !ok {
		v4.Close()
		return nil, newError(CategoryUnknown, "cannot access client internals", nil)
	}
	c := &Client{
		v4: v4, internals: internals, listenerName: opts.ListenerName, children: make(map[child]struct{}),
	}
	c.writerSchemas = newWriterSchemas(c.fetchWriterSchema)
	return c, nil
}

func validServiceURL(s string) bool {
	scheme, _, ok := strings.Cut(s, "://")
	if !ok {
		return false
	}
	switch scheme {
	case "pulsar", "pulsar+ssl", "http", "https":
	default:
		return false
	}
	// Multi-host forms (a,b) are accepted by v4; validate the first host only.
	first, _, _ := strings.Cut(s, ",")
	_, err := url.Parse(first)
	return err == nil
}

func toV4ClientOptions(o ClientOptions) pulsar.ClientOptions {
	v := pulsar.ClientOptions{
		URL:                        o.URL,
		ListenerName:               o.ListenerName,
		ConnectionTimeout:          o.ConnectionTimeout,
		OperationTimeout:           o.OperationTimeout,
		KeepAliveInterval:          o.KeepAliveInterval,
		ConnectionMaxIdleTime:      o.ConnectionMaxIdleTime,
		MaxConnectionsPerBroker:    o.MaxConnectionsPerBroker,
		Authentication:             o.Authentication,
		TLSTrustCertsFilePath:      o.TLSTrustCertsFilePath,
		TLSCertificateFile:         o.TLSCertificateFile,
		TLSKeyFilePath:             o.TLSKeyFilePath,
		TLSAllowInsecureConnection: o.TLSAllowInsecureConnection,
		TLSValidateHostname:        o.TLSValidateHostname,
		TLSConfig:                  o.TLSConfig,
		MemoryLimitBytes:           o.MemoryLimitBytes,
		MetricsRegisterer:          o.MetricsRegisterer,
		MetricsCardinality:         o.MetricsCardinality,
	}
	if o.Logger != nil {
		v.Logger = log.NewLoggerWithSlog(o.Logger)
	}
	return v
}

// Close closes the producers and consumers of the client, concurrently, then the underlying client.
// It returns once they are all closed. Close is idempotent.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	children := make([]child, 0, len(c.children))
	for ch := range c.children {
		children = append(children, ch)
	}
	c.children = nil
	txn := c.txn // kept: coordinator() refuses once closed is set
	c.mu.Unlock()

	// Each close can take up to two operation timeouts (see Producer.Close).
	var wg sync.WaitGroup
	for _, ch := range children {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch.closeByClient()
		}()
	}
	wg.Wait()
	if txn != nil {
		txn.close()
	}
	// A fetch that started before closed was set is still using the pool.
	c.fetches.Wait()
	c.v4.Close()
	return nil
}

// fetchWriterSchema fetches the writer schema of a schema version of topic from the broker, for
// AutoConsumeSchema. It fails with ErrAlreadyClosed once the client is closed, so that it takes no
// connection from the closed pool; Close waits for the fetches that started before.
func (c *Client) fetchWriterSchema(topic string, version []byte) (*internal.LookupSchema, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, newError(CategoryAlreadyClosed, "client is closed", nil)
	}
	c.fetches.Add(1)
	c.mu.Unlock()
	defer c.fetches.Done()
	return c.internals.LookupService.GetSchema(topic, version)
}

func (c *Client) addChild(ch child) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return newError(CategoryAlreadyClosed, "client is closed", nil)
	}
	c.children[ch] = struct{}{}
	return nil
}

func (c *Client) removeChild(ch child) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.children, ch)
}

// coordinator returns the transaction coordinator, made on first use. A coordinator whose watch
// has failed for good is closed and replaced. It fails with ErrAlreadyClosed once the client is
// closed.
//
// The coordinator is made under mu, so that Close either finds it or refuses the request:
// newTxnCoordinator only allocates and starts goroutines, and calls neither the pool nor the RPC
// client synchronously. The failed one is closed outside mu, as it waits for its goroutines.
func (c *Client) coordinator() (*txnCoordinator, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, newError(CategoryAlreadyClosed, "client is closed", nil)
	}
	old := c.txn
	if old != nil && old.failure() == nil {
		c.mu.Unlock()
		return old, nil
	}
	var deps txnDeps
	if c.txnDepsFn != nil {
		deps = c.txnDepsFn()
	} else {
		deps = txnDepsFrom(c)
	}
	c.txn = newTxnCoordinator(deps)
	fresh := c.txn
	c.mu.Unlock()
	if old != nil {
		old.close()
	}
	return fresh, nil
}
