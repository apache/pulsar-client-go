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
	"errors"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/backoff"

	"github.com/apache/pulsar-client-go/pulsar/auth"
	"github.com/apache/pulsar-client-go/pulsar/log"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"google.golang.org/protobuf/proto"
)

var (
	// ErrRequestTimeOut happens when request not finished in given requestTimeout.
	ErrRequestTimeOut = errors.New("request timed out")
)

type result struct {
	*RPCResult
	error
}

type RPCResult struct {
	Response *pb.BaseCommand
	Cnx      Connection
}

type RPCClient interface {
	// Create a new unique request id
	NewRequestID() uint64

	NewProducerID() uint64

	NewConsumerID() uint64

	// Send a request and block until the result is available
	RequestToAnyBroker(requestID uint64, cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error)

	RequestToHost(serviceNameResolver *ServiceNameResolver, requestID uint64,
		cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error)

	RequestWithCnxKeySuffix(logicalAddr *url.URL, physicalAddr *url.URL, cnxKeySuffix int32, requestID uint64,
		cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error)

	Request(logicalAddr *url.URL, physicalAddr *url.URL, requestID uint64,
		cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error)

	// RequestOnCnxNoWait does not apply a client-side timeout: it returns
	// context.Cause(ctx) when ctx is cancelled.
	RequestOnCnxNoWait(ctx context.Context, cnx Connection, cmdType pb.BaseCommand_Type, message proto.Message) error

	// RequestOnCnx derives a client-side timeout from ctx with c.requestTimeout.
	// Caller cancellation or a shorter caller deadline returns context.Cause(ctx);
	// an expired client-side timeout returns ErrRequestTimeOut. A ProducerReady=false
	// response disables the client-side timeout, leaving only caller cancellation
	// able to interrupt the wait.
	RequestOnCnx(ctx context.Context, cnx Connection, requestID uint64,
		cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error)

	LookupService(URL string) (LookupService, error)
}

// ProducerRequester sends a PRODUCER command and reports the answers that say the producer is not
// ready yet. The RPC client implements it.
type ProducerRequester interface {
	// RequestProducerOnCnx is RequestOnCnx for the PRODUCER command cmd. onNotReady, when set, is
	// called each time the broker answers that the producer is not ready yet, as while a
	// WaitForExclusive producer waits for exclusive access. It runs on the calling goroutine,
	// which then waits for the next answer without a client-side timeout, as RequestOnCnx does, so
	// it must not block. Only the end of ctx then ends the wait.
	RequestProducerOnCnx(ctx context.Context, cnx Connection, requestID uint64, cmd *pb.CommandProducer,
		onNotReady func()) (*RPCResult, error)
}

var _ ProducerRequester = (*rpcClient)(nil)

type rpcClient struct {
	pool                    ConnectionPool
	requestTimeout          time.Duration
	requestIDGenerator      uint64
	producerIDGenerator     uint64
	consumerIDGenerator     uint64
	log                     log.Logger
	metrics                 *Metrics
	tlsConfig               *TLSOptions
	listenerName            string
	authProvider            auth.Provider
	lookupService           LookupService
	urlLookupServiceMapLock sync.RWMutex
	urlLookupServiceMap     map[string]LookupService
	lookupProperties        []*pb.KeyValue
	retryMaxBackoff         time.Duration
}

func NewRPCClient(serviceURL string, pool ConnectionPool,
	requestTimeout time.Duration, logger log.Logger, metrics *Metrics,
	listenerName string, tlsConfig *TLSOptions, authProvider auth.Provider,
	lookupProperties []*pb.KeyValue, retryMaxBackoff time.Duration) (RPCClient, error) {
	c := rpcClient{
		pool:                pool,
		requestTimeout:      requestTimeout,
		log:                 logger.SubLogger(log.Fields{"serviceURL": serviceURL}),
		metrics:             metrics,
		listenerName:        listenerName,
		tlsConfig:           tlsConfig,
		authProvider:        authProvider,
		urlLookupServiceMap: make(map[string]LookupService),
		lookupProperties:    lookupProperties,
		retryMaxBackoff:     retryMaxBackoff,
	}
	lookupService, err := c.LookupService(serviceURL)
	if err != nil {
		return nil, fmt.Errorf("failed to create lookup service: %w", err)
	}
	c.lookupService = lookupService

	return &c, nil
}

func (c *rpcClient) requestToHost(serviceNameResolver *ServiceNameResolver,
	requestID uint64, cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	var err error
	var host *url.URL
	bo := c.newRetryBackoff()
	// we can retry these requests because this kind of request is
	// not specific to any particular broker
	opFn := func() (*RPCResult, error) {
		host, err = (*serviceNameResolver).ResolveHost()
		if err != nil {
			c.log.WithError(err).Errorf("rpc client failed to resolve host")
			return nil, err
		}
		return c.Request(host, host, requestID, cmdType, message)
	}

	ctx, cancel := context.WithTimeout(context.Background(), c.requestTimeout)
	defer cancel()

	rpcResult, err := Retry(ctx, opFn, func(_ error) time.Duration {
		retryTime := bo.Next()
		c.log.Debugf("Retrying request in {%v} with timeout in {%v}", retryTime, c.requestTimeout)
		return retryTime
	})

	return rpcResult, err
}

func (c *rpcClient) RequestToAnyBroker(requestID uint64, cmdType pb.BaseCommand_Type,
	message proto.Message) (*RPCResult, error) {
	return c.requestToHost(c.lookupService.ServiceNameResolver(), requestID, cmdType, message)
}

// newRetryBackoff is the backoff of one request's retries: doubling from
// 100ms, capped at the client's RequestRetryMaxBackoff (60s when unset).
func (c *rpcClient) newRetryBackoff() backoff.Policy {
	return backoff.NewDefaultBackoffWithInitialAndMaxBackOff(100*time.Millisecond, c.retryMaxBackoff)
}

func (c *rpcClient) RequestToHost(serviceNameResolver *ServiceNameResolver, requestID uint64,
	cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	return c.requestToHost(serviceNameResolver, requestID, cmdType, message)
}

func (c *rpcClient) Request(logicalAddr *url.URL, physicalAddr *url.URL, requestID uint64,
	cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	return c.RequestWithCnxKeySuffix(logicalAddr, physicalAddr, c.pool.GenerateRoundRobinIndex(),
		requestID, cmdType, message)
}

func (c *rpcClient) RequestWithCnxKeySuffix(logicalAddr *url.URL, physicalAddr *url.URL, cnxKeySuffix int32,
	requestID uint64, cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	cnx, err := c.pool.GetConnection(logicalAddr, physicalAddr, cnxKeySuffix)
	if err != nil {
		return nil, err
	}

	return c.RequestOnCnx(context.Background(), cnx, requestID, cmdType, message)
}

// RequestOnCnx derives a client-side timeout from ctx with c.requestTimeout.
// Caller cancellation or a shorter caller deadline returns context.Cause(ctx);
// an expired client-side timeout while the caller ctx is still active returns
// ErrRequestTimeOut. A ProducerReady=false response disables the client-side
// timeout, leaving only caller cancellation able to interrupt the wait.
func (c *rpcClient) RequestOnCnx(ctx context.Context, cnx Connection, requestID uint64,
	cmdType pb.BaseCommand_Type, message proto.Message) (*RPCResult, error) {
	return c.requestOnCnx(ctx, cnx, requestID, cmdType, message, nil)
}

func (c *rpcClient) RequestProducerOnCnx(ctx context.Context, cnx Connection, requestID uint64,
	cmd *pb.CommandProducer, onNotReady func()) (*RPCResult, error) {
	return c.requestOnCnx(ctx, cnx, requestID, pb.BaseCommand_PRODUCER, cmd, onNotReady)
}

// requestOnCnx is RequestOnCnx, which also calls onNotReady, when it is set, for each answer that
// says the producer is not ready yet.
func (c *rpcClient) requestOnCnx(ctx context.Context, cnx Connection, requestID uint64,
	cmdType pb.BaseCommand_Type, message proto.Message, onNotReady func()) (*RPCResult, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	c.metrics.RPCRequestCount.Inc()

	ch := make(chan result, 1)
	done := make(chan struct{})
	closeDone := sync.OnceFunc(func() {
		close(done)
	})
	defer closeDone()

	requestCtx, cancelTimeout := context.WithTimeout(ctx, c.requestTimeout)
	defer cancelTimeout()
	timeoutCh := requestCtx.Done()

	resolveCancelErr := func() error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return ErrRequestTimeOut
	}

	cleanupPending := func(err error) {
		// Close done before CloseRequest so its synchronous callback cannot block
		// if ch already holds an unread ProducerReady=false notification.
		closeDone()
		cnx.CloseRequest(requestID, err)
	}

	cnx.SendRequest(requestCtx, requestID, baseCommand(cmdType, message), func(response *pb.BaseCommand, err error) {
		select {
		case ch <- result{&RPCResult{
			Cnx:      cnx,
			Response: response,
		}, err}:
		case <-done:
		}
	})

	// Handle a synchronous response/error from SendRequest before entering the
	// wait loop so an un-enqueued context cancellation or timeout returns
	// directly without needlessly calling CloseRequest (which would record the id
	// in cancelledReqs).
	select {
	case res := <-ch:
		if res.error != nil {
			if errors.Is(res.error, context.DeadlineExceeded) && ctx.Err() == nil {
				return nil, ErrRequestTimeOut
			}
			return res.RPCResult, res.error
		}
		if res.Response != nil && *res.RPCResult.Response.Type == pb.BaseCommand_PRODUCER_SUCCESS &&
			!res.RPCResult.Response.ProducerSuccess.GetProducerReady() {
			cancelTimeout()
			timeoutCh = nil
			if onNotReady != nil {
				onNotReady()
			}
		} else {
			return res.RPCResult, nil
		}
	default:
	}

	for {
		select {
		case res := <-ch:
			if res.error != nil && errors.Is(res.error, context.DeadlineExceeded) && ctx.Err() == nil {
				return nil, ErrRequestTimeOut
			}
			// Ignoring producer not ready response.
			// Continue to wait for the producer to create successfully
			if res.error == nil && res.Response != nil && *res.RPCResult.Response.Type == pb.BaseCommand_PRODUCER_SUCCESS {
				if !res.RPCResult.Response.ProducerSuccess.GetProducerReady() {
					cancelTimeout()
					timeoutCh = nil
					if onNotReady != nil {
						onNotReady()
					}
					break
				}
			}
			return res.RPCResult, res.error
		case <-ctx.Done():
			err := context.Cause(ctx)
			cleanupPending(err)
			return nil, err
		case <-timeoutCh:
			err := resolveCancelErr()
			cleanupPending(err)
			return nil, err
		}
	}
}

// RequestOnCnxNoWait does not apply a client-side timeout: it returns
// context.Cause(ctx) when ctx is cancelled.
func (c *rpcClient) RequestOnCnxNoWait(
	ctx context.Context, cnx Connection, cmdType pb.BaseCommand_Type, message proto.Message,
) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	c.metrics.RPCRequestCount.Inc()
	return cnx.SendRequestNoWait(ctx, baseCommand(cmdType, message))
}

func (c *rpcClient) NewRequestID() uint64 {
	return atomic.AddUint64(&c.requestIDGenerator, 1)
}

func (c *rpcClient) NewProducerID() uint64 {
	return atomic.AddUint64(&c.producerIDGenerator, 1)
}

func (c *rpcClient) NewConsumerID() uint64 {
	return atomic.AddUint64(&c.consumerIDGenerator, 1)
}

func (c *rpcClient) LookupService(URL string) (LookupService, error) {
	if URL == "" {
		return c.lookupService, nil
	}
	c.urlLookupServiceMapLock.Lock()
	defer c.urlLookupServiceMapLock.Unlock()
	lookupService, ok := c.urlLookupServiceMap[URL]
	if ok {
		return lookupService, nil
	}

	lookupService, err := c.newLookupService(URL)
	if err != nil {
		return nil, fmt.Errorf("failed to create lookup service for URL '%s': %w", URL, err)
	}
	c.urlLookupServiceMap[URL] = lookupService
	return lookupService, nil
}

func (c *rpcClient) newLookupService(serviceURL string) (LookupService, error) {
	serviceNameResolver, err := NewPulsarServiceNameResolver(serviceURL)
	if err != nil {
		return nil, fmt.Errorf("failed to create service name resolver for URL '%s': %w", serviceURL, err)
	}

	if serviceNameResolver.GetServiceURI().IsHTTP() {
		httpClient, err := NewHTTPClient(serviceNameResolver, c.tlsConfig,
			c.requestTimeout, c.log, c.metrics, c.authProvider)
		if err != nil {
			return nil, err
		}

		return NewHTTPLookupService(
			httpClient, serviceNameResolver, c.tlsConfig != nil, c.log, c.metrics), nil
	}

	return NewLookupService(c, serviceNameResolver,
		c.tlsConfig != nil, c.listenerName, c.lookupProperties, c.log, c.metrics), nil
}

func (c *rpcClient) Close() {
	c.lookupService.Close()
	c.urlLookupServiceMapLock.Lock()
	defer c.urlLookupServiceMapLock.Unlock()
	for _, value := range c.urlLookupServiceMap {
		value.Close()
	}
}
