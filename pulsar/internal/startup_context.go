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
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/backoff"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"google.golang.org/protobuf/proto"
)

// awaitStartup bounds calls to services whose existing interface has no context.
// Results are buffered so cancellation never leaves a sender waiting for its caller.
func awaitStartup[T any](ctx context.Context, call func() (T, error)) (T, error) {
	var zero T
	if err := context.Cause(ctx); err != nil {
		return zero, err
	}
	type outcome struct {
		value T
		err   error
	}
	done := make(chan outcome, 1)
	go func() {
		value, err := call()
		done <- outcome{value, err}
	}()
	select {
	case <-ctx.Done():
		return zero, context.Cause(ctx)
	case out := <-done:
		if err := context.Cause(ctx); err != nil {
			return zero, err
		}
		return out.value, out.err
	}
}

// GetConnectionWithContext bounds the caller's wait without closing a pooled
// connection that may also be in use by another producer or consumer.
func GetConnectionWithContext(ctx context.Context, pool ConnectionPool,
	logical, physical *url.URL, key int32) (Connection, error) {
	if ctx == nil {
		return pool.GetConnection(logical, physical, key)
	}
	return awaitStartup(ctx, func() (Connection, error) {
		if pool, ok := pool.(interface {
			GetConnectionWithContext(context.Context, *url.URL, *url.URL, int32) (Connection, error)
		}); ok {
			return pool.GetConnectionWithContext(ctx, logical, physical, key)
		}
		return pool.GetConnection(logical, physical, key)
	})
}

// RPCClientWithContext applies one startup budget to lookup and subscription
// requests without changing the request timeout of the shared client.
func RPCClientWithContext(ctx context.Context, rpc RPCClient) RPCClient {
	return &startupRPCClient{RPCClient: rpc, ctx: ctx}
}

type startupRPCClient struct {
	RPCClient
	ctx context.Context
}

func (c *startupRPCClient) RequestOnCnx(ctx context.Context, cnx Connection, id uint64,
	kind pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	requestCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := context.AfterFunc(c.ctx, func() { cancel(context.Cause(c.ctx)) })
	defer stop()
	if err := context.Cause(c.ctx); err != nil {
		cancel(err)
	}
	return awaitStartup(requestCtx, func() (*RPCResult, error) {
		return c.RPCClient.RequestOnCnx(requestCtx, cnx, id, kind, message)
	})
}

func (c *startupRPCClient) RequestWithCnxKeySuffix(logical, physical *url.URL, key int32,
	id uint64, kind pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	native, ok := c.RPCClient.(*rpcClient)
	if !ok {
		return awaitStartup(c.ctx, func() (*RPCResult, error) {
			return c.RPCClient.RequestWithCnxKeySuffix(logical, physical, key, id, kind, message)
		})
	}
	cnx, err := GetConnectionWithContext(c.ctx, native.pool, logical, physical, key)
	if err != nil {
		return nil, err
	}
	return c.RequestOnCnx(c.ctx, cnx, id, kind, message)
}

func (c *startupRPCClient) Request(logical, physical *url.URL, id uint64,
	kind pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	if native, ok := c.RPCClient.(*rpcClient); ok {
		return c.RequestWithCnxKeySuffix(logical, physical, native.pool.GenerateRoundRobinIndex(), id, kind, message)
	}
	return awaitStartup(c.ctx, func() (*RPCResult, error) {
		return c.RPCClient.Request(logical, physical, id, kind, message)
	})
}

func (c *startupRPCClient) RequestToHost(resolver *ServiceNameResolver, id uint64,
	kind pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	native, ok := c.RPCClient.(*rpcClient)
	if !ok {
		return awaitStartup(c.ctx, func() (*RPCResult, error) {
			return c.RPCClient.RequestToHost(resolver, id, kind, message)
		})
	}
	ctx, cancel := context.WithTimeout(c.ctx, native.requestTimeout)
	defer cancel()
	bounded := &startupRPCClient{RPCClient: c.RPCClient, ctx: ctx}
	bo := backoff.NewDefaultBackoffWithInitialBackOff(100 * time.Millisecond)
	return Retry(ctx, func() (*RPCResult, error) {
		host, err := (*resolver).ResolveHost()
		if err != nil {
			return nil, err
		}
		return bounded.Request(host, host, id, kind, message)
	}, func(error) time.Duration { return bo.Next() })
}

func (c *startupRPCClient) LookupService(uri string) (LookupService, error) {
	service, err := c.RPCClient.LookupService(uri)
	if err != nil {
		return nil, err
	}
	switch service := service.(type) {
	case *lookupService:
		clone := *service
		clone.rpcClient = RPCClientWithContext(c.ctx, service.rpcClient)
		return &clone, nil
	case *httpLookupService:
		if client, ok := service.httpClient.(*httpClient); ok {
			clone := *service
			clone.httpClient = &startupHTTPClient{httpClient: client, ctx: c.ctx}
			return &startupLookupService{LookupService: &clone, ctx: c.ctx}, nil
		}
	}
	return &startupLookupService{LookupService: service, ctx: c.ctx}, nil
}

type startupHTTPClient struct {
	*httpClient
	ctx context.Context
}

func (c *startupHTTPClient) Get(endpoint string, obj interface{}, params map[string]string) error {
	ctx, cancel := context.WithTimeout(c.ctx, c.requestTimeout)
	defer cancel()
	clone := *c.httpClient
	httpCopy := *c.HTTPClient
	transport := httpCopy.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	httpCopy.Transport = startupTransport{ctx: ctx, base: transport}
	clone.HTTPClient = &httpCopy
	return clone.get(ctx, endpoint, obj, params)
}

type startupLookupService struct {
	LookupService
	ctx context.Context
}

func (s *startupLookupService) Lookup(topic string) (*LookupResult, error) {
	return awaitStartup(s.ctx, func() (*LookupResult, error) { return s.LookupService.Lookup(topic) })
}

type startupTransport struct {
	ctx  context.Context
	base http.RoundTripper
}

func (t startupTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return t.base.RoundTrip(r.WithContext(t.ctx))
}
