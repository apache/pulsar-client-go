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

package pulsar

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/backoff"

	"github.com/apache/pulsar-client-go/pulsar/internal/compression"
	internalcrypto "github.com/apache/pulsar-client-go/pulsar/internal/crypto"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"

	uAtomic "go.uber.org/atomic"
)

type producerState int32

const (
	// producer states
	producerInit = iota
	producerConnecting
	producerReady
	producerClosing
	producerClosed
)

var (
	ErrFailAddToBatch               = newError(AddToBatchFailed, "message add to batch failed")
	ErrSendTimeout                  = newError(TimeoutError, "message send timeout")
	ErrSendQueueIsFull              = newError(ProducerQueueIsFull, "producer send queue is full")
	ErrContextExpired               = newError(TimeoutError, "message send context expired")
	ErrMessageTooLarge              = newError(MessageTooBig, "message size exceeds MaxMessageSize")
	ErrMetaTooLarge                 = newError(InvalidMessage, "message metadata size exceeds MaxMessageSize")
	ErrProducerClosed               = newError(ProducerClosed, "producer already been closed")
	ErrMemoryBufferIsFull           = newError(ClientMemoryBufferIsFull, "client memory buffer is full")
	ErrSchema                       = newError(SchemaFailure, "schema error")
	ErrTransaction                  = errors.New("transaction error")
	ErrInvalidMessage               = newError(InvalidMessage, "invalid message")
	ErrTopicNotfound                = newError(TopicNotFound, "topic not found")
	ErrTopicTerminated              = newError(TopicTerminated, "topic terminated")
	ErrProducerBlockedQuotaExceeded = newError(ProducerBlockedQuotaExceededException, "producer blocked")
	ErrProducerFenced               = newError(ProducerFenced, "producer fenced")

	errBrokerClosedDuringConnect = errors.New("broker closed resource during connection")

	buffersPool     internal.BuffersPool
	sendRequestPool *sync.Pool
)

const (
	errMsgTopicNotFound                         = "TopicNotFound"
	errMsgTopicTerminated                       = "TopicTerminatedError"
	errMsgProducerBlockedQuotaExceededException = "ProducerBlockedQuotaExceededException"
	errMsgProducerFenced                        = "ProducerFenced"
	errMsgTopicEpochMoved                       = "Topic epoch has already moved"
)

func init() {
	sendRequestPool = &sync.Pool{
		New: func() interface{} {
			return &sendRequest{}
		},
	}
	buffersPool = internal.NewBufferPool()
}

type partitionProducer struct {
	lastSequenceID int64

	state  uAtomic.Int32
	client *client
	topic  string
	log    log.Logger

	conn         atomic.Pointer[internal.Connection]
	cnxKeySuffix int32

	options                  *ProducerOptions
	producerName             string
	userProvidedProducerName bool
	producerID               uint64
	batchBuilder             internal.BatchBuilder
	sequenceIDGenerator      *uint64
	batchFlushTicker         *time.Ticker
	encryptor                internalcrypto.Encryptor
	compressionProvider      compression.Provider

	// Channel where app is posting messages to be published
	dataChan chan *sendRequest
	cmdChan  chan interface{}
	// closedCh is closed once, when doClose has finished its internal cleanup, to tell senders, Close and the event
	// loop that the producer is closed. The callbacks of the messages failed by doClose run after it is closed.
	// dataChan and cmdChan are never closed, so a send on them cannot panic.
	closedCh chan struct{}
	// closingCh is closed once, when the producer starts closing, to stop senders and the event loop.
	closingCh chan struct{}
	// loopDone is closed when the event loop exits.
	loopDone chan struct{}
	// sendMu guards dataChan against late senders. Senders add to dataChan under the read lock, and
	// takeQueuedSendRequests takes the write lock after closingCh is closed.
	sendMu sync.RWMutex
	// sendErrorCallbacks runs the callbacks of the sends that the event loop failed, off the loop.
	sendErrorCallbacks callbackQueue
	// flushFailure is the first error with which the event loop failed sends since the last internalFlush started, so
	// that the flush reports it. Only the event loop touches it.
	flushFailure error
	// skippedItems holds the messages that the event loop did not write because Close had already cancelled the
	// producer context, in order. They are not in pendingQueue, so no receipt, send timeout, backlog-quota failure or
	// reconnect can complete or write them: the teardown of that Close fails them. Only the event loop touches
	// skippedItems, and the teardown once the event loop no longer runs.
	skippedItems         []*pendingItem
	connectClosedCh      chan *connectionClosed
	publishSemaphore     internal.Semaphore
	pendingQueue         internal.BlockingQueue
	schemaInfo           *SchemaInfo
	partitionIdx         int32
	metrics              *internal.LeveledMetrics
	epoch                uint64
	schemaCache          *schemaCache
	topicEpoch           *uint64
	redirectedClusterURI atomic.Pointer[string]
	connectCanceler      connectCanceler
	ctx                  context.Context
	cancelFunc           context.CancelFunc
	backOffPolicyFunc    func() backoff.Policy
}

type schemaCache struct {
	schemas sync.Map
}

func newSchemaCache() *schemaCache {
	return &schemaCache{}
}

func (s *schemaCache) Put(schema *SchemaInfo, schemaVersion []byte) {
	key := schema.hash()
	s.schemas.Store(key, schemaVersion)
}

func (s *schemaCache) Get(schema *SchemaInfo) (schemaVersion []byte) {
	val, ok := s.schemas.Load(schema.hash())
	if !ok {
		return nil
	}
	return val.([]byte)
}

func newPartitionProducer(client *client, topic string, options *ProducerOptions, partitionIdx int,
	metrics *internal.LeveledMetrics) (
	*partitionProducer, error) {

	var boFunc func() backoff.Policy
	if options.BackOffPolicyFunc != nil {
		boFunc = options.BackOffPolicyFunc
	} else {
		boFunc = backoff.NewDefaultBackoff
	}

	var batchingMaxPublishDelay time.Duration
	if options.BatchingMaxPublishDelay != 0 {
		batchingMaxPublishDelay = options.BatchingMaxPublishDelay
	} else {
		batchingMaxPublishDelay = defaultBatchingMaxPublishDelay
	}

	var maxPendingMessages int
	if options.MaxPendingMessages == 0 {
		maxPendingMessages = 1000
	} else {
		maxPendingMessages = options.MaxPendingMessages
	}

	logger := client.log.SubLogger(log.Fields{"topic": topic})

	ctx, cancelFunc := context.WithCancel(context.Background())
	p := &partitionProducer{
		client:           client,
		topic:            topic,
		log:              logger,
		cnxKeySuffix:     client.cnxPool.GenerateRoundRobinIndex(),
		options:          options,
		producerID:       client.rpcClient.NewProducerID(),
		dataChan:         make(chan *sendRequest, maxPendingMessages),
		cmdChan:          make(chan interface{}, 10),
		closedCh:         make(chan struct{}),
		closingCh:        make(chan struct{}),
		loopDone:         make(chan struct{}),
		connectClosedCh:  make(chan *connectionClosed, 1),
		batchFlushTicker: time.NewTicker(batchingMaxPublishDelay),
		compressionProvider: internal.GetCompressionProvider(pb.CompressionType(options.CompressionType),
			compression.Level(options.CompressionLevel)),
		publishSemaphore:  internal.NewSemaphore(int32(maxPendingMessages)),
		pendingQueue:      internal.NewBlockingQueue(maxPendingMessages),
		lastSequenceID:    -1,
		partitionIdx:      int32(partitionIdx),
		metrics:           metrics,
		epoch:             0,
		schemaCache:       newSchemaCache(),
		ctx:               ctx,
		cancelFunc:        cancelFunc,
		backOffPolicyFunc: boFunc,
	}
	if p.options.DisableBatching {
		p.batchFlushTicker.Stop()
	}
	p.setProducerState(producerInit)

	if options.Schema != nil && options.Schema.GetSchemaInfo() != nil &&
		!isUntypedSchema(options.Schema.GetSchemaInfo()) {
		p.schemaInfo = options.Schema.GetSchemaInfo()
	} else {
		p.schemaInfo = nil
	}

	if options.Name != "" {
		p.producerName = options.Name
		p.userProvidedProducerName = true
	} else {
		p.userProvidedProducerName = false
	}
	p.setProducerState(producerConnecting)
	err := p.grabCnx(assignedBrokerTarget{})
	if errors.Is(err, errBrokerClosedDuringConnect) && p.getRedirectedClusterURI() != "" {
		// The broker redirected this producer to a migrated cluster while handling
		// the initial CommandProducer request; retry once against the migrated cluster.
		err = p.grabCnx(assignedBrokerTarget{})
	}
	if err != nil {
		p.batchFlushTicker.Stop()
		logger.WithError(err).Error("Failed to create producer at newPartitionProducer")
		return nil, err
	}

	p.log = p.log.SubLogger(log.Fields{
		"producer_name": p.producerName,
		"producerID":    p.producerID,
	})

	p.log.WithField("cnx", p._getConn().ID()).Info("Created producer")
	p.setProducerState(producerReady)

	if p.options.SendTimeout > 0 {
		go p.failTimeoutMessages()
	}

	go p.runEventsLoop()

	return p, nil
}

func (p *partitionProducer) lookupTopic(target assignedBrokerTarget) (*internal.LookupResult, error) {
	redirectedURI := p.getRedirectedClusterURI()
	if len(target.url) == 0 {
		lookupService, err := p.client.rpcClient.LookupService(redirectedURI)
		if err != nil {
			return nil, fmt.Errorf("failed to get lookup service: %w", err)
		}
		lr, err := lookupService.Lookup(p.topic)
		if err != nil {
			p.log.WithError(err).Warn("Failed to lookup topic")
			return nil, err
		}

		p.log.Debug("Lookup result: ", lr)
		return lr, err
	}
	lookupService, err := p.client.rpcClient.LookupService(redirectedURI)
	if err != nil {
		return nil, fmt.Errorf("failed to get lookup service: %w", err)
	}
	if target.hasProxy {
		return lookupService.GetBrokerAddress(target.url, target.isProxied)
	}
	cnx := p.loadConn()
	if cnx == nil {
		// Proxy mode cannot be inferred without an existing connection; fall back to fresh lookup.
		return lookupService.Lookup(p.topic)
	}
	return lookupService.GetBrokerAddress(target.url, cnx.IsProxied())
}

func (p *partitionProducer) grabCnx(assignedBroker assignedBrokerTarget) error {
	if !p.casProducerState(producerReady, producerConnecting) && p.isClosingOrClosed() {
		// closing or closed
		return ErrProducerClosed
	}
	lr, err := p.lookupTopic(assignedBroker)
	if err != nil {
		return err
	}
	id := p.client.rpcClient.NewRequestID()

	// set schema info for producer

	var pbSchema *pb.Schema
	if p.schemaInfo != nil {
		tmpSchemaType := pb.Schema_Type(int32(p.schemaInfo.Type))
		pbSchema = &pb.Schema{
			Name:       proto.String(p.schemaInfo.Name),
			Type:       &tmpSchemaType,
			SchemaData: []byte(p.schemaInfo.Schema),
			Properties: internal.ConvertFromStringMap(p.schemaInfo.Properties),
		}
		p.log.Debugf("The partition producer schema name is: %s", pbSchema.Name)
	} else {
		p.log.Debug("The partition producer schema is nil")
	}

	cmdProducer := &pb.CommandProducer{
		RequestId:                proto.Uint64(id),
		Topic:                    proto.String(p.topic),
		Encrypted:                nil,
		ProducerId:               proto.Uint64(p.producerID),
		Schema:                   pbSchema,
		Epoch:                    proto.Uint64(atomic.LoadUint64(&p.epoch)),
		UserProvidedProducerName: proto.Bool(p.userProvidedProducerName),
		ProducerAccessMode:       toProtoProducerAccessMode(p.options.ProducerAccessMode).Enum(),
		InitialSubscriptionName:  proto.String(p.options.initialSubscriptionName),
	}

	if p.topicEpoch != nil {
		cmdProducer.TopicEpoch = proto.Uint64(*p.topicEpoch)
	}

	if p.producerName != "" {
		cmdProducer.ProducerName = proto.String(p.producerName)
	}

	if len(p.options.Properties) > 0 {
		cmdProducer.Metadata = toKeyValues(p.options.Properties)
	}

	cnx, err := p.client.cnxPool.GetConnection(lr.LogicalAddr, lr.PhysicalAddr, p.cnxKeySuffix)
	// registering the producer first in case broker sends commands in the middle
	if err != nil {
		p.log.Error("Failed to get connection")
		return err
	}

	p._setConn(cnx)
	connectCtx, finishConnect := p.connectCanceler.start(p.ctx, cnx)
	err = p._getConn().RegisterListener(p.producerID, p)
	if err != nil {
		p.log.WithError(err).Errorf("Failed to register listener: {%d}", p.producerID)
	}

	res, err := p.client.rpcClient.RequestOnCnx(connectCtx, cnx, id, pb.BaseCommand_PRODUCER, cmdProducer)
	err = mergeConnectCancelError(err, finishConnect())
	if err != nil {
		p._getConn().UnregisterListener(p.producerID)
		p.log.WithError(err).Error("Failed to create producer at send PRODUCER request")
		if errors.Is(err, internal.ErrRequestTimeOut) {
			id := p.client.rpcClient.NewRequestID()
			_, _ = p.client.rpcClient.RequestOnCnx(context.Background(), cnx, id, pb.BaseCommand_CLOSE_PRODUCER,
				&pb.CommandCloseProducer{
					ProducerId: &p.producerID,
					RequestId:  &id,
				})
		}
		return err
	}

	p.producerName = res.Response.ProducerSuccess.GetProducerName()
	if res.Response.ProducerSuccess.TopicEpoch != nil {
		p.topicEpoch = proto.Uint64(res.Response.ProducerSuccess.GetTopicEpoch())
	} else {
		// Drop any previously tracked epoch if the broker did not assign one.
		p.topicEpoch = nil
	}

	if p.options.Encryption != nil {
		p.encryptor = internalcrypto.NewProducerEncryptor(p.options.Encryption.Keys,
			p.options.Encryption.KeyReader,
			p.options.Encryption.MessageCrypto,
			p.options.Encryption.ProducerCryptoFailureAction, p.log)
	} else {
		p.encryptor = internalcrypto.NewNoopEncryptor()
	}

	if p.sequenceIDGenerator == nil {
		nextSequenceID := uint64(res.Response.ProducerSuccess.GetLastSequenceId() + 1)
		p.sequenceIDGenerator = &nextSequenceID
	}
	p.raiseLastSequenceID(res.Response.ProducerSuccess.GetLastSequenceId())

	schemaVersion := res.Response.ProducerSuccess.GetSchemaVersion()
	if len(schemaVersion) != 0 {
		p.schemaCache.Put(p.schemaInfo, schemaVersion)
	}

	if !p.options.DisableBatching && p.batchBuilder == nil {
		provider, err := GetBatcherBuilderProvider(p.options.BatcherBuilderType)
		if err != nil {
			return err
		}
		maxMessageSize := uint32(p._getConn().GetMaxMessageSize())
		p.batchBuilder, err = provider(p.options.BatchingMaxMessages, p.options.BatchingMaxSize,
			maxMessageSize, p.producerName, p.producerID, pb.CompressionType(p.options.CompressionType),
			compression.Level(p.options.CompressionLevel),
			buffersPool,
			p.client.metrics,
			p.log,
			p.encryptor)
		if err != nil {
			return err
		}
	}

	p.log.WithFields(log.Fields{
		"cnx":   res.Cnx.ID(),
		"epoch": atomic.LoadUint64(&p.epoch),
	}).Info("Connected producer")

	p.pendingQueue.Lock()
	defer p.pendingQueue.Unlock()
	p.pendingQueue.IterateUnsafe(func(item any) {
		pi := item.(*pendingItem)
		if pi.refusal() != nil {
			// The broker already refused this message. It stays queued to fail at the head with the
			// broker's error; sending it again would be refused again.
			return
		}
		// when resending pending batches, we update the sendAt timestamp to record the metric.
		pi.Lock()
		pi.sentAt = time.Now()
		pi.Unlock()
		pi.buffer.Retain() // Retain for writing to the connection
		p._getConn().WriteData(pi.ctx, pi.buffer)
	})

	if !p.casProducerState(producerConnecting, producerReady) && p.isClosingOrClosed() {
		return ErrProducerClosed
	}
	return nil
}

type assignedBrokerTarget struct {
	url       string
	hasProxy  bool
	isProxied bool
}

func newAssignedBrokerTarget(url string, cnx internal.Connection) assignedBrokerTarget {
	target := assignedBrokerTarget{url: url}
	if url != "" && cnx != nil {
		target.hasProxy = true
		target.isProxied = cnx.IsProxied()
	}
	return target
}

type connectionClosed struct {
	cnx               internal.Connection
	assignedBrokerURL string
}

func (cc *connectionClosed) HasURL() bool {
	return len(cc.assignedBrokerURL) > 0
}

type brokerClosedDuringConnectError struct {
	assignedBroker assignedBrokerTarget
}

func (e *brokerClosedDuringConnectError) Error() string {
	return errBrokerClosedDuringConnect.Error()
}

func (e *brokerClosedDuringConnectError) Unwrap() error {
	return errBrokerClosedDuringConnect
}

type assignedBrokerError struct {
	err            error
	assignedBroker assignedBrokerTarget
}

func (e *assignedBrokerError) Error() string {
	return e.err.Error()
}

func (e *assignedBrokerError) Unwrap() error {
	return e.err
}

func extractAssignedBrokerTarget(err error) assignedBrokerTarget {
	var closedErr *brokerClosedDuringConnectError
	if errors.As(err, &closedErr) {
		return closedErr.assignedBroker
	}
	var assignedErr *assignedBrokerError
	if errors.As(err, &assignedErr) {
		return assignedErr.assignedBroker
	}
	return assignedBrokerTarget{}
}

func mergeConnectCancelError(err error, cancelCause *brokerClosedDuringConnectError) error {
	if cancelCause == nil {
		return err
	}
	if err == nil {
		return cancelCause
	}
	if cancelCause.assignedBroker.url != "" && extractAssignedBrokerTarget(err).url == "" {
		return &assignedBrokerError{err: err, assignedBroker: cancelCause.assignedBroker}
	}
	return err
}

type connectCancelResult int

const (
	connectCancelNone connectCancelResult = iota
	connectCancelMatched
	connectCancelOtherConn
)

type connectCanceler struct {
	mu          sync.Mutex
	seq         uint64
	cnx         internal.Connection
	cancel      context.CancelCauseFunc
	cancelCause *brokerClosedDuringConnectError
}

func (c *connectCanceler) start(
	parent context.Context, cnx internal.Connection,
) (context.Context, func() *brokerClosedDuringConnectError) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancelCause(parent)
	c.mu.Lock()
	c.seq++
	seq := c.seq
	c.cnx = cnx
	c.cancel = cancel
	c.cancelCause = nil
	c.mu.Unlock()

	return ctx, func() *brokerClosedDuringConnectError {
		c.mu.Lock()
		var cause *brokerClosedDuringConnectError
		if c.seq == seq {
			cause = c.cancelCause
			c.cnx = nil
			c.cancel = nil
			c.cancelCause = nil
		}
		c.mu.Unlock()
		cancel(nil)
		return cause
	}
}

func (c *connectCanceler) cancelInFlight(
	cnx internal.Connection, cause *brokerClosedDuringConnectError,
) connectCancelResult {
	c.mu.Lock()
	if c.cancel == nil {
		c.mu.Unlock()
		return connectCancelNone
	}
	if c.cnx != cnx {
		c.mu.Unlock()
		return connectCancelOtherConn
	}
	fn := c.cancel
	c.cnx = nil
	c.cancel = nil
	c.cancelCause = cause
	c.mu.Unlock()

	fn(cause)
	return connectCancelMatched
}

func enqueueConnectionClosed(
	ch chan *connectionClosed,
	ev *connectionClosed,
	loadConn func() internal.Connection,
) {
	if cap(ch) == 0 {
		select {
		case ch <- ev:
		default:
		}
		return
	}

	for {
		cur := loadConn()
		if ev.cnx != nil && cur != nil && ev.cnx != cur {
			return
		}
		select {
		case ch <- ev:
			return
		default:
		}
		select {
		case existing := <-ch:
			cur = loadConn()
			if existing != nil && existing.cnx != nil && cur != nil && existing.cnx != cur {
				// Evict stale notification from a superseded connection so a newer
				// connection's close event is never dropped.
				continue
			}
			evIsStale := ev.cnx != nil && cur != nil && ev.cnx != cur
			if existing != nil && (evIsStale || (existing.HasURL() && !ev.HasURL())) {
				ev = existing
			}
		default:
		}
	}
}

func (p *partitionProducer) ConnectionClosed(cnx internal.Connection, closeProducer *pb.CommandCloseProducer) {
	// Trigger reconnection in the produce goroutine
	if cur := p.loadConn(); cur != nil {
		p.log.WithField("cnx", cur.ID()).Warn("Connection was closed")
	} else {
		p.log.Warn("Connection was closed")
	}

	var assignedBrokerURL string
	if closeProducer != nil {
		assignedBrokerURL = p.client.selectServiceURL(
			closeProducer.GetAssignedBrokerServiceUrl(), closeProducer.GetAssignedBrokerServiceUrlTls())
	}

	// If a CommandProducer RPC is currently in flight on this connection (for example,
	// the broker sent CommandTopicMigrated + CommandCloseProducer instead of a
	// CommandProducer response), cancel its context immediately so grabCnx does not
	// stall until OperationTimeout. Ignore closes from stale connections.
	if closeProducer != nil {
		switch p.connectCanceler.cancelInFlight(cnx, &brokerClosedDuringConnectError{
			assignedBroker: newAssignedBrokerTarget(assignedBrokerURL, cnx),
		}) {
		case connectCancelMatched, connectCancelOtherConn:
			return
		}
	}

	if cur := p.loadConn(); cnx != nil && cur != nil && cur != cnx {
		return
	}

	enqueueConnectionClosed(p.connectClosedCh, &connectionClosed{
		cnx:               cnx,
		assignedBrokerURL: assignedBrokerURL,
	}, p.loadConn)
}

func (p *partitionProducer) SetRedirectedClusterURI(redirectedClusterURI string) {
	uri := redirectedClusterURI
	p.redirectedClusterURI.Store(&uri)
}

func (p *partitionProducer) getRedirectedClusterURI() string {
	if uri := p.redirectedClusterURI.Load(); uri != nil {
		return *uri
	}
	return ""
}

func (p *partitionProducer) getOrCreateSchema(schemaInfo *SchemaInfo) (schemaVersion []byte, err error) {

	tmpSchemaType := pb.Schema_Type(int32(schemaInfo.Type))
	pbSchema := &pb.Schema{
		Name:       proto.String(schemaInfo.Name),
		Type:       &tmpSchemaType,
		SchemaData: []byte(schemaInfo.Schema),
		Properties: internal.ConvertFromStringMap(schemaInfo.Properties),
	}
	id := p.client.rpcClient.NewRequestID()
	req := &pb.CommandGetOrCreateSchema{
		RequestId: proto.Uint64(id),
		Topic:     proto.String(p.topic),
		Schema:    pbSchema,
	}
	res, err := p.client.rpcClient.RequestOnCnx(
		context.Background(), p._getConn(), id, pb.BaseCommand_GET_OR_CREATE_SCHEMA, req)
	if err != nil {
		return
	}
	if res.Response.Error != nil {
		err = errors.New(res.Response.GetError().String())
		return
	}
	if res.Response.GetOrCreateSchemaResponse.ErrorCode != nil {
		err = errors.New(*res.Response.GetOrCreateSchemaResponse.ErrorMessage)
		return
	}
	return res.Response.GetOrCreateSchemaResponse.SchemaVersion, nil
}

func (p *partitionProducer) reconnectToBroker(connectionClosed *connectionClosed) {
	if connectionClosed != nil && connectionClosed.cnx != nil {
		if cur := p.loadConn(); cur != nil && cur != connectionClosed.cnx {
			p.log.Debug("Ignoring stale connectionClosed event for superseded connection")
			return
		}
	}

	var (
		maxRetry int
	)
	if p.options.MaxReconnectToBroker == nil {
		maxRetry = -1
	} else {
		maxRetry = int(*p.options.MaxReconnectToBroker)
	}

	bo := p.backOffPolicyFunc()

	var assignedBroker assignedBrokerTarget
	if connectionClosed != nil && connectionClosed.HasURL() {
		assignedBroker = newAssignedBrokerTarget(connectionClosed.assignedBrokerURL, connectionClosed.cnx)
	}

	if maxRetry == 0 || p.isClosingOrClosed() {
		return
	}

	// Match Java client's ConnectionHandler.connectionClosed behavior:
	// when the broker did not assign a target broker URL (e.g. generic disconnect
	// or cluster migration), wait one initial backoff before the first reconnect
	// attempt instead of immediately hammering the closing broker.
	if assignedBroker.url == "" {
		initialDelay := bo.Next()
		p.log.WithFields(log.Fields{
			"assignedBrokerURL":  assignedBroker.url,
			"delayReconnectTime": initialDelay,
		}).Info("Reconnecting to broker")
		timer := time.NewTimer(initialDelay)
		select {
		case <-p.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}

	seenRedirects := map[string]struct{}{}
	if initialRedirect := p.getRedirectedClusterURI(); initialRedirect != "" {
		seenRedirects[initialRedirect] = struct{}{}
	}
	seenAssigned := map[string]struct{}{}

	var immediateRetry bool
	opFn := func() (struct{}, error) {
		immediateRetry = false
		if maxRetry == 0 {
			return struct{}{}, nil
		}

		if p.isClosingOrClosed() {
			// Producer is already closing
			p.log.Info("producer state is in closing or closed, exit reconnect")
			return struct{}{}, nil
		}

		redirectedBeforeAttempt := p.getRedirectedClusterURI()
		if assignedBroker.url != "" {
			seenAssigned[assignedBroker.url] = struct{}{}
		}
		atomic.AddUint64(&p.epoch, 1)
		err := p.grabCnx(assignedBroker)
		if assignedBroker.url != "" {
			// Only attempt once
			assignedBroker = assignedBrokerTarget{}
		}
		if err == nil {
			// Successfully reconnected
			p.log.WithField("cnx", p._getConn().ID()).Info("Reconnected producer to broker")
			bo.Reset()
			return struct{}{}, nil
		}
		redirectedAfterAttempt := p.getRedirectedClusterURI()
		redirectedThisAttempt := redirectedAfterAttempt != "" && redirectedAfterAttempt != redirectedBeforeAttempt
		_, redirectAlreadySeen := seenRedirects[redirectedAfterAttempt]
		isNewRedirect := redirectedThisAttempt && !redirectAlreadySeen
		if isNewRedirect {
			seenRedirects[redirectedAfterAttempt] = struct{}{}
		}
		if errors.Is(err, errBrokerClosedDuringConnect) && isNewRedirect {
			immediateRetry = true
			p.log.WithField("redirectedClusterURI", redirectedAfterAttempt).
				Info("Producer redirected to migrated cluster during reconnect, retrying")
			return struct{}{}, err
		}
		errMsg := err.Error()
		if strings.Contains(errMsg, errMsgTopicNotFound) {
			// when topic is deleted, we should give up reconnection.
			p.log.Warn("Topic not found, stop reconnecting, close the producer")
			p.doClose(errors.Join(ErrTopicNotfound, err))
			return struct{}{}, nil
		}

		if strings.Contains(errMsg, errMsgTopicTerminated) {
			if isNewRedirect {
				immediateRetry = true
				p.log.WithField("redirectedClusterURI", redirectedAfterAttempt).
					Warn("Topic reported terminated on source cluster after redirect was received, retrying on migrated cluster")
				return struct{}{}, err
			}
			if redirectedThisAttempt {
				p.log.WithField("redirectedClusterURI", redirectedAfterAttempt).
					Warn("Topic reported terminated on source cluster during repeated redirect, will retry with backoff")
			} else {
				p.log.Warn("Topic was terminated, failing pending messages, stop reconnecting, close the producer")
				p.doClose(errors.Join(ErrTopicTerminated, err))
				return struct{}{}, nil
			}
		}

		if strings.Contains(errMsg, errMsgProducerBlockedQuotaExceededException) {
			//	ProducerBlockedQuotaExceededException is a retryable exception,
			//	we only fail pending messages but continue trying to reconnect
			p.log.Warn("Producer was blocked by quota exceed exception, failing pending messages, will retry reconnecting")
			p.failPendingMessages(errors.Join(ErrProducerBlockedQuotaExceeded, err))
		}

		if strings.Contains(errMsg, errMsgProducerFenced) {
			if p.canRecoverFromFenced(errMsg) {
				p.log.Warn("Producer was fenced because the topic epoch has already moved, " +
					"dropping the stale topic epoch and retrying")
				p.topicEpoch = nil
			} else {
				p.log.Warn("Producer was fenced, failing pending messages, stop reconnecting")
				p.doClose(errors.Join(ErrProducerFenced, err))
				return struct{}{}, nil
			}
		}
		p.log.WithError(err).Warn("Failed to reconnect to broker, will retry later.")

		if !redirectedThisAttempt {
			if nextAssigned := extractAssignedBrokerTarget(err); nextAssigned.url != "" {
				assignedBroker = nextAssigned
				if _, seen := seenAssigned[nextAssigned.url]; !seen {
					immediateRetry = true
				}
			}
		}

		if maxRetry > 0 {
			maxRetry--
		}
		p.metrics.ProducersReconnectFailure.Inc()
		if maxRetry == 0 || bo.IsMaxBackoffReached() {
			p.metrics.ProducersReconnectMaxRetry.Inc()
		}
		if maxRetry == 0 {
			return struct{}{}, nil
		}

		return struct{}{}, err
	}
	_, _ = internal.Retry(p.ctx, opFn, func(_ error) time.Duration {
		if immediateRetry {
			return 0
		}
		delayReconnectTime := bo.Next()
		p.log.WithFields(log.Fields{
			"assignedBrokerURL":  assignedBroker.url,
			"delayReconnectTime": delayReconnectTime,
		}).Info("Reconnecting to broker")
		return delayReconnectTime
	})
}

// canRecoverFromFenced reports whether a ProducerFenced failure received while
// reconnecting can be recovered from by dropping the stale topic epoch and
// retrying, instead of permanently fencing the producer. This only applies to
// WaitForExclusive producers rejected because the topic epoch has already
// moved forward: on the next attempt the broker either grants the ownership
// back with a new epoch or queues the producer behind the current owner.
func (p *partitionProducer) canRecoverFromFenced(errMsg string) bool {
	return p.options.ProducerAccessMode == ProducerAccessModeWaitForExclusive &&
		p.topicEpoch != nil &&
		strings.Contains(errMsg, errMsgTopicEpochMoved)
}

func (p *partitionProducer) runEventsLoop() {
	defer close(p.loopDone)

	go func() {
		for {
			select {
			case connectionClosed := <-p.connectClosedCh:
				p.log.Info("runEventsLoop will reconnect in producer")
				p.reconnectToBroker(connectionClosed)
			case <-p.ctx.Done():
				p.log.Info("Producer is shutting down. Close the reconnect event loop")
				return
			}
		}
	}()
	for {
		select {
		case <-p.closingCh:
			// The producer is closing itself. doClose waits for the loop to exit before it fails what is left.
			return
		case data := <-p.dataChan:
			p.internalSend(data)
		case cmd := <-p.cmdChan:
			switch v := cmd.(type) {
			case *flushRequest:
				p.internalFlush(v)
			case *closeProducer:
				p.internalClose(v)
				return
			}
		case <-p.batchFlushTicker.C:
			p.internalFlushCurrentBatch()
		}
	}
}

func (p *partitionProducer) Topic() string {
	return p.topic
}

func (p *partitionProducer) Name() string {
	return p.producerName
}

func runCallback(cb func(MessageID, *ProducerMessage, error), id MessageID, msg *ProducerMessage, err error) {
	if cb == nil {
		return
	}

	cb(id, msg, err)
}

func (p *partitionProducer) internalSend(sr *sendRequest) {
	p.log.Debug("Received send request: ", *sr.msg)

	if sr.sendAsBatch {
		smm := p.genSingleMessageMetadataInBatch(sr.msg, int(sr.uncompressedSize))
		multiSchemaEnabled := !p.options.DisableMultiSchema

		added := addRequestToBatch(
			smm, p, sr.uncompressedPayload, sr, sr.msg, sr.deliverAt, sr.schemaVersion, multiSchemaEnabled)
		if !added {
			// The current batch is full. flush it and retry
			p.internalFlushCurrentBatch()

			// after flushing try again to add the current payload
			ok := addRequestToBatch(
				smm, p, sr.uncompressedPayload, sr, sr.msg, sr.deliverAt, sr.schemaVersion, multiSchemaEnabled)
			if !ok {
				p.log.WithField("size", sr.uncompressedSize).
					WithField("properties", sr.msg.Properties).
					Error("unable to add message to batch")
				p.failRequestsOffLoop(ErrFailAddToBatch, []interface{}{sr})
				return
			}
		}

		if sr.flushImmediately {
			p.internalFlushCurrentBatch()
		}
		return
	}

	// Write the messages buffered in the batch before this one, which then takes the next sequence
	// id. Sequence ids go out in increasing order, so the broker's deduplication never sees an id
	// below the highest_sequence_id of a batch it has already persisted. A chunking producer has
	// no batch and already took its id in updateMetaData, where the chunks were sized with it.
	if !p.options.EnableChunking {
		p.internalFlushCurrentBatch()
		p.updateMetadataSeqID(sr.mm, sr.msg)
	}

	if sr.totalChunks <= 1 {
		p.internalSingleSend(sr.mm, sr.compressedPayload, sr, uint32(sr.maxMessageSize))
		return
	}

	var lhs, rhs int
	uuid := fmt.Sprintf("%s-%s", p.producerName, strconv.FormatUint(*sr.mm.SequenceId, 10))
	sr.mm.Uuid = proto.String(uuid)
	sr.mm.NumChunksFromMsg = proto.Int32(int32(sr.totalChunks))
	sr.mm.TotalChunkMsgSize = proto.Int32(int32(sr.compressedSize))
	cr := newChunkRecorder()
	for chunkID := 0; chunkID < sr.totalChunks; chunkID++ {
		lhs = chunkID * sr.payloadChunkSize
		if rhs = lhs + sr.payloadChunkSize; rhs > sr.compressedSize {
			rhs = sr.compressedSize
		}
		// update chunk id
		sr.mm.ChunkId = proto.Int32(int32(chunkID))
		nsr := sendRequestPool.Get().(*sendRequest)
		*nsr = sendRequest{
			pool:                sendRequestPool,
			ctx:                 sr.ctx,
			msg:                 sr.msg,
			producer:            sr.producer,
			callback:            sr.callback,
			callbackOnce:        sr.callbackOnce,
			publishTime:         sr.publishTime,
			flushImmediately:    sr.flushImmediately,
			totalChunks:         sr.totalChunks,
			chunkID:             chunkID,
			uuid:                uuid,
			chunkRecorder:       cr,
			transaction:         sr.transaction,
			memLimit:            sr.memLimit,
			semaphore:           sr.semaphore,
			reservedSemaphore:   1,
			reservedMem:         int64(rhs - lhs),
			sendAsBatch:         sr.sendAsBatch,
			schema:              sr.schema,
			schemaVersion:       sr.schemaVersion,
			uncompressedPayload: sr.uncompressedPayload,
			uncompressedSize:    sr.uncompressedSize,
			compressedPayload:   sr.compressedPayload,
			compressedSize:      sr.compressedSize,
			payloadChunkSize:    sr.payloadChunkSize,
			mm:                  sr.mm,
			deliverAt:           sr.deliverAt,
			maxMessageSize:      sr.maxMessageSize,
		}

		p.internalSingleSend(nsr.mm, nsr.compressedPayload[lhs:rhs], nsr, uint32(nsr.maxMessageSize))
	}
}

func addRequestToBatch(smm *pb.SingleMessageMetadata, p *partitionProducer,
	uncompressedPayload []byte,
	request *sendRequest, msg *ProducerMessage, deliverAt time.Time,
	schemaVersion []byte, multiSchemaEnabled bool) bool {
	var useTxn bool
	var mostSigBits uint64
	var leastSigBits uint64
	if request.transaction != nil {
		txnID := request.transaction.GetTxnID()
		useTxn = true
		mostSigBits = txnID.MostSigBits
		leastSigBits = txnID.LeastSigBits
	}

	return p.batchBuilder.Add(smm, p.sequenceIDGenerator, uncompressedPayload, request,
		msg.ReplicationClusters, deliverAt, schemaVersion, multiSchemaEnabled, useTxn, mostSigBits,
		leastSigBits)
}

func (p *partitionProducer) genMetadata(msg *ProducerMessage,
	uncompressedSize int,
	deliverAt time.Time) (mm *pb.MessageMetadata) {
	mm = &pb.MessageMetadata{
		ProducerName:     &p.producerName,
		PublishTime:      proto.Uint64(internal.TimestampMillis(time.Now())),
		ReplicateTo:      msg.ReplicationClusters,
		UncompressedSize: proto.Uint32(uint32(uncompressedSize)),
	}

	if msg.Value == nil && msg.Payload == nil {
		mm.NullValue = proto.Bool(true)
	}

	if !msg.EventTime.IsZero() {
		mm.EventTime = proto.Uint64(internal.TimestampMillis(msg.EventTime))
	}

	if msg.Key != "" {
		mm.PartitionKey = proto.String(msg.Key)
	}

	if len(msg.OrderingKey) != 0 {
		mm.OrderingKey = []byte(msg.OrderingKey)
	}

	if msg.Properties != nil {
		mm.Properties = internal.ConvertFromStringMap(msg.Properties)
	}

	if deliverAt.UnixNano() > 0 {
		mm.DeliverAtTime = proto.Int64(int64(internal.TimestampMillis(deliverAt)))
	}

	return
}

// updateMetadataSeqID sets the sequence id of a message sent outside a batch. It runs on the event
// loop, so it takes the id in write order.
func (p *partitionProducer) updateMetadataSeqID(mm *pb.MessageMetadata, msg *ProducerMessage) {
	mm.SequenceId = proto.Uint64(p.takeSequenceIDInWriteOrder(msg))
}

// updateSingleMessageMetadataSeqID sets the sequence id of a message added to the batch. It runs on
// the event loop, so it takes the id in write order.
func (p *partitionProducer) updateSingleMessageMetadataSeqID(smm *pb.SingleMessageMetadata, msg *ProducerMessage) {
	smm.SequenceId = proto.Uint64(p.takeSequenceIDInWriteOrder(msg))
}

// takeSequenceID returns the sequence id msg is sent with: the one the application set, or else the
// next automatic one.
func (p *partitionProducer) takeSequenceID(msg *ProducerMessage) uint64 {
	if msg.SequenceID == nil {
		return internal.GetAndAdd(p.sequenceIDGenerator, 1)
	}
	return uint64(*msg.SequenceID)
}

// takeSequenceIDInWriteOrder is takeSequenceID for a message that takes its id on the event loop,
// where messages take their ids in the order they are written. With deduplication the broker drops a
// message whose id is not above the highest id it persisted for the producer, application-provided
// ids included, so an application-provided id moves the automatic ids taken after it above it. Only
// an id taken in write order may raise them: if a send that is not enqueued yet raised them, a send
// written before it could take an automatic id above its own, and the broker would then drop the
// raising send as a duplicate.
func (p *partitionProducer) takeSequenceIDInWriteOrder(msg *ProducerMessage) uint64 {
	if msg.SequenceID != nil {
		p.raiseSequenceIDGenerator(*msg.SequenceID)
	}
	return p.takeSequenceID(msg)
}

// raiseSequenceIDGenerator makes the next automatic sequence id at least sequenceID+1; it never
// lowers it. A negative id is not a valid sequence id and is ignored.
func (p *partitionProducer) raiseSequenceIDGenerator(sequenceID int64) {
	if sequenceID < 0 {
		return
	}
	next := uint64(sequenceID) + 1
	for {
		current := atomic.LoadUint64(p.sequenceIDGenerator)
		if next <= current || atomic.CompareAndSwapUint64(p.sequenceIDGenerator, current, next) {
			return
		}
	}
}

func (p *partitionProducer) genSingleMessageMetadataInBatch(
	msg *ProducerMessage,
	uncompressedSize int,
) (smm *pb.SingleMessageMetadata) {
	smm = &pb.SingleMessageMetadata{
		PayloadSize: proto.Int32(int32(uncompressedSize)),
	}

	if msg.Value == nil && msg.Payload == nil {
		smm.NullValue = proto.Bool(true)
	}

	if !msg.EventTime.IsZero() {
		smm.EventTime = proto.Uint64(internal.TimestampMillis(msg.EventTime))
	}

	if msg.Key != "" {
		smm.PartitionKey = proto.String(msg.Key)
	}

	if len(msg.OrderingKey) != 0 {
		smm.OrderingKey = []byte(msg.OrderingKey)
	}

	if msg.Properties != nil {
		smm.Properties = internal.ConvertFromStringMap(msg.Properties)
	}

	p.updateSingleMessageMetadataSeqID(smm, msg)

	return
}

func (p *partitionProducer) internalSingleSend(
	mm *pb.MessageMetadata,
	compressedPayload []byte,
	sr *sendRequest,
	maxMessageSize uint32,
) {
	msg := sr.msg

	payloadBuf := internal.NewBuffer(len(compressedPayload))
	payloadBuf.Write(compressedPayload)

	buffer := buffersPool.GetBuffer(int(payloadBuf.ReadableBytes() * 3 / 2))
	bufferCount := p.client.metrics.SendingBuffersCount
	bufferCount.Inc()
	buffer.SetReleaseCallback(func() { bufferCount.Dec() })

	sid := *mm.SequenceId
	var useTxn bool
	var mostSigBits uint64
	var leastSigBits uint64

	if sr.transaction != nil {
		txnID := sr.transaction.GetTxnID()
		useTxn = true
		mostSigBits = txnID.MostSigBits
		leastSigBits = txnID.LeastSigBits
	}

	err := internal.SingleSend(
		buffer,
		p.producerID,
		sid,
		mm,
		payloadBuf,
		p.encryptor,
		maxMessageSize,
		useTxn,
		mostSigBits,
		leastSigBits,
	)

	if err != nil {
		p.log.WithError(err).Errorf("Single message serialize failed %s", msg.Value)
		p.failRequestsOffLoop(err, []interface{}{sr})
		return
	}

	p.writeData(buffer, sid, sid, []interface{}{sr})
}

type pendingItem struct {
	sync.Mutex
	ctx        context.Context
	cancel     context.CancelFunc
	buffer     internal.Buffer
	sequenceID uint64
	// highestSequenceID is the last sequence id the broker answers this item's SEND with: the
	// highest_sequence_id the SEND carries, or sequenceID when it carries none.
	highestSequenceID uint64
	createdAt         time.Time
	sentAt            time.Time
	sendRequests      []interface{}
	isDone            bool
	flushCallbacks    []func(err error)
	// refused holds the error the broker returned for this message when it arrived before the messages
	// written before it were receipted. The message stays in pendingQueue until it reaches the head, where
	// failRefusedHead fails it with this error. Guarded by the item's mutex.
	refused error
}

func (p *partitionProducer) internalFlushCurrentBatch() {
	if p.batchBuilder == nil {
		// batch is not enabled
		// the batch flush ticker should be stopped but it might still called once
		// depends on when stop() is called concurrently
		// so we add check to prevent the flow continues on a nil batchBuilder
		return
	}
	if p.batchBuilder.IsMultiBatches() {
		p.internalFlushCurrentBatches()
		return
	}

	batch := p.batchBuilder.Flush()
	if batch == nil {
		return
	}
	batchData, sequenceID, callbacks, err := batch.BatchData, batch.SequenceID, batch.Callbacks, batch.Error

	// error occurred in batch flush
	// report it using callback
	if err != nil {
		p.failRequestsOffLoop(err, callbacks)

		if errors.Is(err, internal.ErrExceedMaxMessageSize) {
			p.log.WithError(ErrMessageTooLarge).Errorf("internal err: %s", err)
		}

		return
	}

	p.writeData(batchData, sequenceID, batch.HighestSequenceID, callbacks)
}

func (p *partitionProducer) writeData(buffer internal.Buffer, sequenceID, highestSequenceID uint64,
	callbacks []interface{}) {
	now := time.Now()
	if highestSequenceID == 0 {
		// A single message, or a batch that carries no highest_sequence_id, is answered with its
		// first sequence id.
		highestSequenceID = sequenceID
	}
	if p.ctx.Err() != nil {
		// Close was called, so do not send, now or on a reconnect. Close queues a close request after cancelling the
		// context, and its teardown fails these messages before Close returns. Keep them out of pendingQueue, where a
		// receipt for an earlier message with the same sequence ID, the send timeout, a backlog-quota failure or a
		// reconnect could reach them.
		p.log.Debug("Skipping write to connection, producer is closing")
		p.skippedItems = append(p.skippedItems, &pendingItem{
			createdAt:         now,
			sentAt:            now,
			buffer:            buffer,
			sequenceID:        sequenceID,
			highestSequenceID: highestSequenceID,
			sendRequests:      callbacks,
		})
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	buffer.Retain()
	p.pendingQueue.Lock()
	defer p.pendingQueue.Unlock()
	conn := p._getConn()
	if p.getProducerState() == producerReady {
		// If the producer is reconnecting, we should not write to the connection.
		// We just need to push the buffer to the pending queue, it will be sent during the reconnecting.
		conn.WriteData(ctx, buffer)
	} else {
		p.log.Debug("Skipping write to connection, producer state: ", p.getProducerState())
	}
	p.pendingQueue.PutUnsafe(&pendingItem{
		ctx:               ctx,
		cancel:            cancel,
		createdAt:         now,
		sentAt:            now,
		buffer:            buffer,
		sequenceID:        sequenceID,
		highestSequenceID: highestSequenceID,
		sendRequests:      callbacks,
	})
}

func (p *partitionProducer) failTimeoutMessages() {
	diff := func(sentAt time.Time) time.Duration {
		return p.options.SendTimeout - time.Since(sentAt)
	}

	t := time.NewTimer(p.options.SendTimeout)
	defer t.Stop()

	for range t.C {
		if p.isClosingOrClosed() {
			return
		}

		// A message the broker refused behind the head fails with the broker's error once it is at the
		// head, even when its send timeout comes first.
		p.failRefusedHead()

		item := p.pendingQueue.Peek()
		if item == nil {
			// pending queue is empty
			t.Reset(p.options.SendTimeout)
			continue
		}
		oldestItem := item.(*pendingItem)
		if nextWaiting := diff(oldestItem.createdAt); nextWaiting > 0 {
			// none of these pending messages have timed out, wait and retry
			t.Reset(nextWaiting)
			continue
		}

		// since pending queue is not thread safe because of there is no global iteration lock
		// to control poll from pending queue, current goroutine and connection receipt handler
		// iterate pending queue at the same time, this maybe a performance trade-off
		// see https://github.com/apache/pulsar-client-go/pull/301
		curViewItems := p.pendingQueue.ReadableSlice()
		viewSize := len(curViewItems)
		if viewSize <= 0 {
			// double check
			t.Reset(p.options.SendTimeout)
			continue
		}
		p.log.Infof("Failing %d messages on timeout %s", viewSize, p.options.SendTimeout)
		lastViewItem := curViewItems[viewSize-1].(*pendingItem)

		// iterate at most viewSize items
		for i := 0; i < viewSize; i++ {
			tickerNeedWaiting := time.Duration(0)
			item := p.pendingQueue.CompareAndPoll(
				func(m interface{}) bool {
					if m == nil {
						return false
					}

					pi := m.(*pendingItem)
					pi.Lock()
					defer pi.Unlock()
					if nextWaiting := diff(pi.createdAt); nextWaiting > 0 {
						// current and subsequent items not timeout yet, stop iterating
						tickerNeedWaiting = nextWaiting
						return false
					}
					return true
				})

			if item == nil {
				t.Reset(p.options.SendTimeout)
				break
			}

			if tickerNeedWaiting > 0 {
				t.Reset(tickerNeedWaiting)
				break
			}

			pi := item.(*pendingItem)
			if refused := pi.refusal(); refused != nil {
				p.failRefusedItem(pi, refused)
			} else {
				failPendingItem(pi, ErrSendTimeout)
			}

			// finally reached the last view item, current iteration ends
			if pi == lastViewItem {
				t.Reset(p.options.SendTimeout)
				break
			}
		}
	}
}

func (p *partitionProducer) internalFlushCurrentBatches() {
	flushBatches := p.batchBuilder.FlushBatches()
	if flushBatches == nil {
		return
	}

	for _, b := range flushBatches {
		// error occurred in processing batch
		// report it using callback
		if b.Error != nil {
			p.failRequestsOffLoop(b.Error, b.Callbacks)

			if errors.Is(b.Error, internal.ErrExceedMaxMessageSize) {
				p.log.WithError(ErrMessageTooLarge).Errorf("internal err: %s", b.Error)
			}

			continue
		}
		if b.BatchData == nil {
			continue
		}
		p.writeData(b.BatchData, b.SequenceID, b.HighestSequenceID, b.Callbacks)
	}

}

func (p *partitionProducer) internalFlush(fr *flushRequest) {
	p.flushFailure = nil
	p.clearPendingSendRequests()

	if !p.options.DisableBatching {
		p.internalFlushCurrentBatch()
	}

	// The callbacks of the sends that the event loop failed run on another goroutine, so they may not have run when
	// this flush completes. Report the failure instead of success, without waiting for them: the sends this flush
	// failed, or else earlier failed sends whose callbacks have not finished yet.
	failure := p.flushFailure
	if failure == nil {
		failure = p.sendErrorCallbacks.pendingErr()
	}

	pi, ok := p.lastPendingItem()
	if !ok {
		fr.err = firstError(failure, p.errIfClosing())
		close(fr.doneCh)
		return
	}

	// lock the pending item while adding the flush callback, since its owner completes it concurrently
	pi.Lock()
	defer pi.Unlock()

	if pi.isDone {
		// The last item in the queue has been completed while we were
		// looking at it. It's safe at this point to assume that every
		// message enqueued before Flush() was called are now persisted,
		// unless the producer is closing.
		fr.err = firstError(failure, p.errIfClosing())
		close(fr.doneCh)
		return
	}

	pi.flushCallbacks = append(pi.flushCallbacks, func(err error) {
		fr.err = firstError(err, failure)
		close(fr.doneCh)
	})
}

// lastPendingItem returns the last message that the event loop wrote, or skipped because Close had cancelled the
// producer context. The skipped messages come after every message in pendingQueue.
func (p *partitionProducer) lastPendingItem() (*pendingItem, bool) {
	if n := len(p.skippedItems); n > 0 {
		return p.skippedItems[n-1], true
	}
	pi, ok := p.pendingQueue.PeekLast().(*pendingItem)
	return pi, ok
}

// firstError returns the first of errs that is not nil, or nil.
func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// errIfClosing returns ErrProducerClosed once the producer is closing, and nil otherwise. internalFlush uses it when it
// finds no pending message left to wait for. The teardown waits for the event loop to exit before it takes the
// pending messages out of pendingQueue, so the loop never finds them taken. A flush that the loop handles once the
// producer is closing still reports the close rather than success, as FlushWithCtx does once closedCh is closed.
func (p *partitionProducer) errIfClosing() error {
	if p.isClosingOrClosed() {
		return ErrProducerClosed
	}
	return nil
}

// clearPendingSendRequests makes sure to push forward previous sending requests
// by emptying the data channel.
func (p *partitionProducer) clearPendingSendRequests() {
	sizeBeforeFlushing := len(p.dataChan)

	// Bound the for loop to the current length of the channel to ensure that it
	// will eventually stop as we only want to ensure that existing messages are
	// flushed.
	for i := 0; i < sizeBeforeFlushing; i++ {
		select {
		case pendingData := <-p.dataChan:
			p.internalSend(pendingData)

		default:
			return
		}
	}
}

func (p *partitionProducer) Send(ctx context.Context, msg *ProducerMessage) (MessageID, error) {
	var err error
	var msgID MessageID

	// use atomic bool to avoid race
	isDone := uAtomic.NewBool(false)
	doneCh := make(chan struct{})

	p.internalSendAsync(ctx, msg, func(ID MessageID, _ *ProducerMessage, e error) {
		if isDone.CompareAndSwap(false, true) {
			err = e
			msgID = ID
			close(doneCh)
		}
	}, true)

	// wait for send request to finish
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-doneCh:
		// send request has been finished
		return msgID, err
	}
}

func (p *partitionProducer) SendAsync(ctx context.Context, msg *ProducerMessage,
	callback func(MessageID, *ProducerMessage, error)) {
	p.internalSendAsync(ctx, msg, callback, false)
}

func (p *partitionProducer) validateMsg(msg *ProducerMessage) error {
	if msg == nil {
		return errors.Join(ErrInvalidMessage, fmt.Errorf("message is nil"))
	}

	if msg.Value != nil && msg.Payload != nil {
		return errors.Join(ErrInvalidMessage, fmt.Errorf("can not set Value and Payload both"))
	}

	if p.options.DisableMultiSchema {
		if msg.Schema != nil && p.options.Schema != nil &&
			msg.Schema.GetSchemaInfo().hash() != p.options.Schema.GetSchemaInfo().hash() {
			p.log.Errorf("The producer %s of the topic %s is disabled the `MultiSchema`", p.producerName, p.topic)
			return errors.Join(ErrSchema, fmt.Errorf("msg schema can not match with producer schema"))
		}
	}

	return nil
}

func (p *partitionProducer) prepareTransaction(sr *sendRequest) error {
	if sr.msg.Transaction == nil {
		return nil
	}

	txn := (sr.msg.Transaction).(*transaction)
	if txn.state.Load() != int32(TxnOpen) {
		p.log.WithField("state", txn.state.Load()).Error("Failed to send message" +
			" by a non-open transaction.")
		return errors.Join(ErrTransaction,
			fmt.Errorf("failed to send message by a non-open transaction"))
	}

	if err := txn.registerProducerTopic(p.topic); err != nil {
		return errors.Join(ErrTransaction, err)
	}

	if err := txn.registerSendOrAckOp(); err != nil {
		return errors.Join(ErrTransaction, err)
	}

	sr.transaction = txn
	return nil
}

func (p *partitionProducer) updateSchema(sr *sendRequest) error {
	var schema Schema
	var schemaVersion []byte
	var err error

	if sr.msg.Schema != nil {
		schema = sr.msg.Schema
	} else if p.options.Schema != nil {
		schema = p.options.Schema
	}

	if schema == nil {
		return nil
	}

	// Messages of an untyped schema carry no schema version, as in the Java client.
	if isUntypedSchema(schema.GetSchemaInfo()) {
		sr.schema = schema
		return nil
	}

	schemaVersion = p.schemaCache.Get(schema.GetSchemaInfo())
	if schemaVersion == nil {
		schemaVersion, err = p.getOrCreateSchema(schema.GetSchemaInfo())
		if err != nil {
			return errors.Join(ErrSchema, fmt.Errorf("get schema version fail, err: %w", err))
		}
		p.schemaCache.Put(schema.GetSchemaInfo(), schemaVersion)
	}

	sr.schema = schema
	sr.schemaVersion = schemaVersion
	return nil
}

func (p *partitionProducer) updateUncompressedPayload(sr *sendRequest) error {
	// read payload from message
	sr.uncompressedPayload = sr.msg.Payload

	if sr.msg.Value != nil {
		if sr.schema == nil {
			p.log.Errorf("Schema encode message failed %s", sr.msg.Value)
			return errors.Join(ErrSchema, fmt.Errorf("set schema value without setting schema"))
		}

		// payload and schema are mutually exclusive
		// try to get payload from schema value only if payload is not set
		schemaPayload, err := sr.schema.Encode(sr.msg.Value)
		if err != nil {
			p.log.WithError(err).Errorf("Schema encode message failed %s", sr.msg.Value)
			return errors.Join(ErrSchema, err)
		}

		sr.uncompressedPayload = schemaPayload
	}

	sr.uncompressedSize = int64(len(sr.uncompressedPayload))
	return nil
}

func (p *partitionProducer) updateMetaData(sr *sendRequest) {
	deliverAt := sr.msg.DeliverAt
	if sr.msg.DeliverAfter.Nanoseconds() > 0 {
		deliverAt = time.Now().Add(sr.msg.DeliverAfter)
	}

	// set default ReplicationClusters when DisableReplication
	if sr.msg.DisableReplication {
		sr.msg.ReplicationClusters = []string{"__local__"}
	}

	sr.mm = p.genMetadata(sr.msg, int(sr.uncompressedSize), deliverAt)
	sr.mm.SchemaVersion = sr.schemaVersion

	sr.sendAsBatch = !p.options.DisableBatching &&
		sr.msg.ReplicationClusters == nil &&
		deliverAt.UnixNano() < 0

	if p.options.EnableChunking {
		// Chunking requires batching to be disabled, so there is no batch to keep the sequence ids
		// in order with. Take the id now so that the chunks are sized, and the queue permits charged,
		// for the exact metadata that is sent. Other unbatched sends take their id on the event
		// loop, in internalSend, after the batch buffered before them is written. The request is not
		// enqueued yet, so an application-provided id leaves the automatic ids as they are: raising
		// them here could give a send written before this one an id above its own, and the broker
		// would then drop this one as a duplicate.
		sr.mm.SequenceId = proto.Uint64(p.takeSequenceID(sr.msg))
	}

	sr.deliverAt = deliverAt
}

func (p *partitionProducer) updateChunkInfo(sr *sendRequest) error {
	checkSize := sr.uncompressedSize
	if !sr.sendAsBatch {
		sr.compressedPayload = p.compressionProvider.Compress(nil, sr.uncompressedPayload)
		sr.compressedSize = len(sr.compressedPayload)

		// set the compress type in msgMetaData
		compressionType := pb.CompressionType(p.options.CompressionType)
		if compressionType != pb.CompressionType_NONE {
			sr.mm.Compression = &compressionType
		}

		checkSize = int64(sr.compressedSize)
	}

	sr.maxMessageSize = p._getConn().GetMaxMessageSize()

	// if msg is too large and chunking is disabled
	if checkSize > int64(sr.maxMessageSize) && !p.options.EnableChunking {
		p.log.WithError(ErrMessageTooLarge).
			WithField("size", checkSize).
			WithField("properties", sr.msg.Properties).
			Errorf("MaxMessageSize %d", sr.maxMessageSize)
		return ErrMessageTooLarge
	}

	if sr.sendAsBatch || !p.options.EnableChunking {
		sr.totalChunks = 1
		sr.payloadChunkSize = int(sr.maxMessageSize)
	} else {
		sr.payloadChunkSize = int(sr.maxMessageSize) - proto.Size(sr.mm)
		if sr.payloadChunkSize <= 0 {
			p.log.WithError(ErrMetaTooLarge).
				WithField("metadata size", proto.Size(sr.mm)).
				WithField("properties", sr.msg.Properties).
				Errorf("MaxMessageSize %d", int(p._getConn().GetMaxMessageSize()))
			return ErrMetaTooLarge
		}
		// set ChunkMaxMessageSize
		if p.options.ChunkMaxMessageSize != 0 {
			sr.payloadChunkSize = int(math.Min(float64(sr.payloadChunkSize), float64(p.options.ChunkMaxMessageSize)))
		}
		sr.totalChunks = int(math.Max(1, math.Ceil(float64(sr.compressedSize)/float64(sr.payloadChunkSize))))
	}

	return nil
}

func (p *partitionProducer) internalSendAsync(
	ctx context.Context,
	msg *ProducerMessage,
	callback func(MessageID, *ProducerMessage, error),
	flushImmediately bool,
) {
	if err := p.validateMsg(msg); err != nil {
		p.log.Error(err)
		runCallback(callback, nil, msg, err)
		return
	}

	sr := sendRequestPool.Get().(*sendRequest)
	*sr = sendRequest{
		pool:             sendRequestPool,
		ctx:              ctx,
		msg:              msg,
		producer:         p,
		callback:         callback,
		callbackOnce:     &sync.Once{},
		flushImmediately: flushImmediately,
		publishTime:      time.Now(),
		chunkID:          -1,
	}

	if err := p.prepareTransaction(sr); err != nil {
		sr.done(nil, err)
		return
	}

	if p.isClosingOrClosed() {
		sr.done(nil, ErrProducerClosed)
		return
	}

	if err := ctx.Err(); err != nil {
		sr.done(nil, ctx.Err())
		return
	}

	p.options.Interceptors.BeforeSend(p, msg)

	if err := p.updateSchema(sr); err != nil {
		p.log.Error(err)
		sr.done(nil, err)
		return
	}

	if err := p.updateUncompressedPayload(sr); err != nil {
		p.log.Error(err)
		sr.done(nil, err)
		return
	}

	p.updateMetaData(sr)

	if err := p.updateChunkInfo(sr); err != nil {
		p.log.Error(err)
		sr.done(nil, err)
		return
	}

	if err := p.reserveResources(sr); err != nil {
		p.log.Error(err)
		sr.done(nil, err)
		return
	}

	if err := p.enqueueSendRequest(ctx, sr); err != nil {
		sr.done(nil, err)
	}
}

// enqueueSendRequest adds sr to dataChan for the event loop. It fails once the producer is closing.
func (p *partitionProducer) enqueueSendRequest(ctx context.Context, sr *sendRequest) error {
	p.sendMu.RLock()
	defer p.sendMu.RUnlock()

	// closingCh is closed before takeQueuedSendRequests takes the write lock, so a sender that gets the read lock
	// after that sees closingCh and fails here instead of adding a request nobody will drain.
	select {
	case <-p.closingCh:
		return ErrProducerClosed
	default:
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closingCh:
		return ErrProducerClosed
	case p.dataChan <- sr:
		return nil
	}
}

// brokerSendError returns the error a message the broker refused fails with. It is a *Error with its own
// Result, as the send timeout, queue-full and producer-closed failures are, so a caller can tell a permanent
// refusal from a transient failure without matching the message text.
func brokerSendError(sendError *pb.CommandSendError) error {
	return &Error{
		msg:    fmt.Sprintf("server error: %s: %s", sendError.GetError(), sendError.GetMessage()),
		result: NotAllowedError,
	}
}

// matchesSendSequenceID reports whether a send error the broker returned for sequenceID is about this item.
// The broker answers a batch with its highest_sequence_id when the SEND carried one, and with the first
// sequence id otherwise, as for a key-based batch.
func (i *pendingItem) matchesSendSequenceID(sequenceID uint64) bool {
	return sequenceID == i.sequenceID || sequenceID == i.highestSequenceID
}

// refusal returns the error the broker returned for this message, or nil while the broker has not refused it.
func (i *pendingItem) refusal() error {
	i.Lock()
	defer i.Unlock()
	return i.refused
}

// setRefusal remembers the error the broker returned for this message. The first refusal is kept.
func (i *pendingItem) setRefusal(err error) {
	i.Lock()
	defer i.Unlock()
	if i.refused == nil {
		i.refused = err
	}
}

// ReceivedSendError fails the pending message the broker refused with the error the broker
// returned, while the later pending messages stay queued for their receipts and the producer
// stays registered on the connection. The broker answers a refused batch with the
// highest_sequence_id the batch was sent with, and it can report the refusal before the receipts
// of the messages written before it, so the whole pending queue is searched. A message behind the
// head is remembered and failed once it reaches the head.
func (p *partitionProducer) ReceivedSendError(sendError *pb.CommandSendError) {
	sequenceID := sendError.GetSequenceId()
	for _, item := range p.pendingQueue.ReadableSlice() {
		pi, ok := item.(*pendingItem)
		if !ok || !pi.matchesSendSequenceID(sequenceID) {
			continue
		}
		pi.setRefusal(brokerSendError(sendError))
		p.failRefusedHead()
		return
	}
	p.log.Warnf("Got send error %v: %s for a message that is not pending",
		sendError.GetError(), sendError.GetMessage())
}

// failRefusedHead fails, in order from the head, the pending messages the broker already refused. It runs
// before ReceivedSendReceipt compares the head's sequence id with a receipt, and after ReceivedSendError
// records a refusal, so a refused message fails with the broker's error instead of letting the receipt of
// a later message look ahead of the head and close the connection.
func (p *partitionProducer) failRefusedHead() {
	for {
		pi, ok := p.pendingQueue.Peek().(*pendingItem)
		if !ok {
			return
		}
		err := pi.refusal()
		if err == nil {
			return
		}
		// Only the owner that removes this exact item may complete its requests. A
		// timeout, close, or receipt may have claimed it since Peek().
		if p.pendingQueue.CompareAndPoll(func(item any) bool {
			return item == pi
		}) != pi {
			return
		}
		p.failRefusedItem(pi, err)
	}
}

// failRefusedItem fails the message the broker refused with the error the broker returned. Its callback
// runs on the send error callbacks goroutine, off the connection's read goroutine, so a callback that
// calls Close does not wait for a response only the read goroutine can receive.
func (p *partitionProducer) failRefusedItem(pi *pendingItem, err error) {
	p.log.Warnf("Failing message with sequence id %d: %s", pi.sequenceID, err)
	p.sendErrorCallbacks.run(err, func() {
		failPendingItem(pi, err)
	})
}

func (p *partitionProducer) ReceivedSendReceipt(response *pb.CommandSendReceipt) {
	// A message the broker refused may already be at the head, from a refusal that raced with the
	// receipt of the message before it. It fails with the broker's error, not against this receipt.
	p.failRefusedHead()
	pi, ok := p.pendingQueue.Peek().(*pendingItem)

	if !ok {
		// if we receive a receipt although the pending queue is empty, the state of the broker and the producer differs.
		p.log.Warnf("Got ack %v for timed out msg", response.GetMessageId())
		return
	}

	if pi.sequenceID < response.GetSequenceId() {
		// Force connection closing so that messages can be re-transmitted in a new connection
		p.log.Warnf("Received ack for %v on sequenceId %v - expected: %v, local < remote, closing connection",
			response.GetMessageId(), response.GetSequenceId(), pi.sequenceID)
		p._getConn().Close()
		return
	} else if pi.sequenceID > response.GetSequenceId() {
		// Ignoring the ack since it's referring to a message that has already timed out.
		p.log.Warnf("Received ack for %v on sequenceId %v - expected: %v, local > remote, ignore it",
			response.GetMessageId(), response.GetSequenceId(), pi.sequenceID)
		return
	}
	// Only the owner that removes this exact item may complete its requests. A
	// timeout, close, or another receipt may have claimed it since Peek().
	if p.pendingQueue.CompareAndPoll(func(item any) bool {
		return item == pi
	}) != pi {
		return
	}

	now := time.Now().UnixNano()

	pi.Lock()
	isDone, sentAt := pi.isDone, pi.sentAt
	pi.Unlock()
	if isDone {
		return
	}
	// This receipt owns pi now. Run the callbacks without pi's lock: the event loop takes it in internalFlush, and a
	// callback may call Close or Flush, which wait for the event loop. A flush that found pi still waits for these
	// callbacks, because pi.done runs its flush callbacks after them.
	p.metrics.PublishRPCLatency.Observe(float64(now-sentAt.UnixNano()) / 1.0e9)
	batchSize := int32(len(pi.sendRequests))
	// For a batch, pi.sequenceID is the first message's id and the receipt's highest_sequence_id
	// is the last message's id.
	lastSequenceID := int64(pi.sequenceID)
	if highest := int64(response.GetHighestSequenceId()); highest > lastSequenceID {
		lastSequenceID = highest
	}
	for idx, i := range pi.sendRequests {
		sr := i.(*sendRequest)
		p.updateLastSequenceID(response, lastSequenceID)

		msgID := newMessageID(
			int64(response.MessageId.GetLedgerId()),
			int64(response.MessageId.GetEntryId()),
			int32(idx),
			p.partitionIdx,
			batchSize,
		)

		if sr.totalChunks > 1 {
			switch sr.chunkID {
			case 0:
				sr.chunkRecorder.setFirstChunkID(
					&messageID{
						int64(response.MessageId.GetLedgerId()),
						int64(response.MessageId.GetEntryId()),
						-1,
						p.partitionIdx,
						0,
					})
			case sr.totalChunks - 1:
				sr.chunkRecorder.setLastChunkID(
					&messageID{
						int64(response.MessageId.GetLedgerId()),
						int64(response.MessageId.GetEntryId()),
						-1,
						p.partitionIdx,
						0,
					})
				// use chunkMsgID to set msgID
				msgID = &sr.chunkRecorder.chunkedMsgID
			}
		}

		sr.done(msgID, nil)
	}

	// Mark this pending item as done
	pi.Lock()
	pi.done(nil)
	pi.Unlock()

	// The message now at the head may have been refused while this one was pending.
	p.failRefusedHead()
}

// internalClose closes the producer on the event loop, for Close.
func (p *partitionProducer) internalClose(req *closeProducer) {
	defer close(req.doneCh)

	if !p.startClosing() {
		return
	}
	p.finishClose(ErrProducerClosed)
}

// doClose closes the producer from outside the event loop, when it closes itself. The event loop exits once
// closingCh is closed. Wait for it, so that from here on this goroutine is the only one touching the batch builder
// and dataChan.
func (p *partitionProducer) doClose(reason error) {
	if !p.startClosing() {
		return
	}
	<-p.loopDone
	p.finishClose(reason)
}

// startClosing moves the producer to closing and closes closingCh. It reports false if the producer was already
// closing or closed.
func (p *partitionProducer) startClosing() bool {
	if !p.casProducerState(producerReady, producerClosing) && !p.casProducerState(producerConnecting, producerClosing) {
		return false
	}
	p.log.Info("Closing producer")
	close(p.closingCh)
	return true
}

// finishClose runs once the event loop no longer touches the producer state.
func (p *partitionProducer) finishClose(reason error) {
	id := p.client.rpcClient.NewRequestID()
	_, err := p.client.rpcClient.RequestOnCnx(
		context.Background(), p._getConn(), id, pb.BaseCommand_CLOSE_PRODUCER, &pb.CommandCloseProducer{
			ProducerId: &p.producerID,
			RequestId:  &id,
		})

	if err != nil {
		p.log.WithError(err).Warn("Failed to close producer")
	} else {
		p.log.Info("Closed producer")
	}
	pending := append(p.takePendingItems(), p.takeSkippedItems()...)
	batched := p.takeBatchedRequests()
	queued := p.takeQueuedSendRequests()

	if p.batchBuilder != nil {
		if err = p.batchBuilder.Close(); err != nil {
			p.log.WithError(err).Warn("Failed to close batch builder")
		}
	}

	p.setProducerState(producerClosed)
	p._getConn().UnregisterListener(p.producerID)
	p.batchFlushTicker.Stop()
	close(p.closedCh)

	// Run the callbacks only now. A callback may call Close, which waits for closedCh, or a public Close that
	// waits for another Close to leave closeOnce.
	p.failPendingItems(pending, reason)
	failRequests(batched, reason)
	failRequests(queued, reason)
}

// failPendingMessages fails the messages in pendingQueue while the producer keeps running. Each item stays in
// pendingQueue until its callbacks have run, so a concurrent Flush waits for the last one and gets err.
func (p *partitionProducer) failPendingMessages(err error) {
	curViewItems := p.pendingQueue.ReadableSlice()
	viewSize := len(curViewItems)
	if viewSize <= 0 {
		return
	}
	p.log.Infof("Failing %d messages on closing producer", viewSize)
	lastViewItem := curViewItems[viewSize-1].(*pendingItem)

	// iterate at most viewSize items
	for i := 0; i < viewSize; i++ {
		item := p.pendingQueue.CompareAndPoll(
			func(m interface{}) bool {
				return m != nil
			})

		if item == nil {
			return
		}

		pi := item.(*pendingItem)
		failPendingItem(pi, err)

		// finally reached the last view item, current iteration ends
		if pi == lastViewItem {
			p.log.Infof("%d messages complete failed", viewSize)
			return
		}
	}
}

// takePendingItems removes the items currently in pendingQueue and releases the publish permits of their send
// requests, so that senders blocked on this producer's permits do not wait for the callbacks. Each send request
// keeps its memory reservation until failPendingItems fails it: it still holds its payload, and the client memory
// limit is shared with the other producers. The caller owns the items and must complete them with failPendingItems.
// Only the teardown uses it, once the event loop no longer handles flushes.
func (p *partitionProducer) takePendingItems() []*pendingItem {
	curViewItems := p.pendingQueue.ReadableSlice()
	viewSize := len(curViewItems)
	if viewSize <= 0 {
		return nil
	}
	lastViewItem := curViewItems[viewSize-1].(*pendingItem)

	// iterate at most viewSize items
	items := make([]*pendingItem, 0, viewSize)
	for i := 0; i < viewSize; i++ {
		item := p.pendingQueue.CompareAndPoll(
			func(m interface{}) bool {
				return m != nil
			})

		if item == nil {
			break
		}

		pi := item.(*pendingItem)
		pi.Lock()
		for _, i := range pi.sendRequests {
			i.(*sendRequest).releasePermits()
		}
		pi.Unlock()
		items = append(items, pi)

		// finally reached the last view item, current iteration ends
		if pi == lastViewItem {
			break
		}
	}
	return items
}

// takeSkippedItems takes the messages that the event loop skipped because Close had cancelled the producer context,
// and releases their publish permits, like takePendingItems. The caller must fail them with failPendingItems.
func (p *partitionProducer) takeSkippedItems() []*pendingItem {
	items := p.skippedItems
	p.skippedItems = nil
	for _, pi := range items {
		for _, i := range pi.sendRequests {
			i.(*sendRequest).releasePermits()
		}
	}
	return items
}

// failPendingItems fails the send requests of items taken by takePendingItems or takeSkippedItems.
func (p *partitionProducer) failPendingItems(items []*pendingItem, err error) {
	if len(items) == 0 {
		return
	}
	p.log.Infof("Failing %d messages on closing producer", len(items))
	for _, pi := range items {
		failPendingItem(pi, err)
	}
}

// failPendingItem fails the send requests of pi with err, then marks pi done. The caller owns pi: it took pi out of
// pendingQueue, or pi was never in it, so nothing else completes pi. The callbacks run without pi's lock. The event
// loop takes that lock in internalFlush, and a callback may call Close or Flush, which wait for the event loop. A
// flush that found pi still waits for these callbacks, because pi.done runs its flush callbacks after them.
func failPendingItem(pi *pendingItem, err error) {
	for _, i := range pi.sendRequests {
		i.(*sendRequest).done(nil, err)
	}

	// flag the sending has completed with error, flush make no effect
	pi.Lock()
	pi.done(err)
	pi.Unlock()
}

// takeBatchedRequests discards the open batch without encoding it, and releases the publish permits of its send
// requests. They were never sent, so no receipt will complete them. The caller must fail them with failRequests,
// which releases the memory of each one.
func (p *partitionProducer) takeBatchedRequests() []*sendRequest {
	if p.batchBuilder == nil {
		return nil
	}
	return takeSendRequests(p.batchBuilder.Discard())
}

// takeQueuedSendRequests removes the send requests still buffered in dataChan, and releases their publish permits.
// The event loop no longer reads dataChan. The caller must fail them with failRequests, which releases the memory of
// each one.
func (p *partitionProducer) takeQueuedSendRequests() []*sendRequest {
	var queued []*sendRequest

	p.sendMu.Lock()
	// No sender can add to dataChan while the write lock is held, so len is stable and only this goroutine receives.
	for len(p.dataChan) > 0 {
		sr := <-p.dataChan
		sr.releasePermits()
		queued = append(queued, sr)
	}
	p.sendMu.Unlock()

	return queued
}

// takeSendRequests returns the send requests among callbacks, after releasing their publish permits. Each request
// keeps its memory reservation until it is failed, like the pending messages in takePendingItems.
func takeSendRequests(callbacks []interface{}) []*sendRequest {
	requests := sendRequestsOf(callbacks)
	releasePermits(requests)
	return requests
}

// sendRequestsOf returns the send requests among callbacks.
func sendRequestsOf(callbacks []interface{}) []*sendRequest {
	requests := make([]*sendRequest, 0, len(callbacks))
	for _, cb := range callbacks {
		if sr, ok := cb.(*sendRequest); ok {
			requests = append(requests, sr)
		}
	}
	return requests
}

// releasePermits returns the publish permits of requests. Each request keeps its memory reservation.
func releasePermits(requests []*sendRequest) {
	for _, sr := range requests {
		sr.releasePermits()
	}
}

// failRequests completes requests with err.
func failRequests(requests []*sendRequest, err error) {
	for _, sr := range requests {
		sr.done(nil, err)
	}
}

// failRequestsOffLoop fails send requests that the event loop could not send. Their callbacks run on the
// sendErrorCallbacks goroutine, because a callback may call Close or Flush, which wait for the event loop. The
// callbacks of one failure run after those of the failures before it, as when they ran on the loop, and the requests
// keep their publish permits until their failure starts. So MaxPendingMessages still bounds the sends that wait for
// an error callback: while a callback is slow, new sends wait for permits, as when that callback blocked the event
// loop, but the loop keeps running. Each request keeps its memory until its own callback. Close still waits for these
// callbacks, as it did when they ran on the event loop, unless one of them calls it.
func (p *partitionProducer) failRequestsOffLoop(err error, callbacks []interface{}) {
	requests := sendRequestsOf(callbacks)
	if len(requests) == 0 {
		return
	}
	if p.flushFailure == nil {
		p.flushFailure = err
	}
	p.sendErrorCallbacks.run(err, func() {
		// Return the permits of the requests that failed together before the first of their callbacks, so that a
		// callback that sends again does not wait for the permit of a request whose callback comes after its own.
		releasePermits(requests)
		failRequests(requests, err)
	})
}

// callbackQueue runs callbacks one at a time, in the order they were queued, on a goroutine that it starts when there
// is a callback to run and that exits once there is none left. Close waits for them, unless one of them calls Close.
// A WaitGroup alone cannot tell a Close called from a callback, which must not wait for that callback, from a Close
// called anywhere else, so it also records the id of the goroutine that runs the callbacks.
type callbackQueue struct {
	mu sync.Mutex
	// queued holds the callbacks that have not started yet.
	queued []queuedCallback
	// running is true while the goroutine runs, and id is its id. current is the error reported by the callback that
	// runs now, or nil between callbacks.
	running bool
	id      uint64
	current error
	// pending counts the callbacks queued that have not returned yet, the one that runs now included, and
	// cond wakes wait once it reaches zero. A count with a condition rather than a WaitGroup, so that a
	// connection goroutine may queue a callback while Close waits for the callbacks already queued.
	pending int
	cond    *sync.Cond
}

type queuedCallback struct {
	err error
	run func()
}

// run queues f, which reports err to the callbacks it runs. err must not be nil. The event loop and the
// connection's read goroutine call it; Close waits for the callbacks queued before it waits.
func (c *callbackQueue) run(err error, f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queued = append(c.queued, queuedCallback{err: err, run: f})
	c.pending++
	if !c.running {
		c.running = true
		go c.runQueued()
	}
}

func (c *callbackQueue) runQueued() {
	id := goroutineID()
	c.mu.Lock()
	c.id = id
	for len(c.queued) > 0 {
		next := c.queued[0]
		c.queued[0] = queuedCallback{}
		c.queued = c.queued[1:]
		c.current = next.err
		c.mu.Unlock()
		next.run()
		c.mu.Lock()
		c.current = nil
		c.pending--
		if c.pending == 0 && c.cond != nil {
			c.cond.Broadcast()
		}
	}
	c.queued, c.running, c.id = nil, false, 0
	c.mu.Unlock()
}

// pendingErr returns the error reported by the oldest callback that has not returned yet, or nil if there is none.
func (c *callbackQueue) pendingErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current != nil {
		return c.current
	}
	if len(c.queued) > 0 {
		return c.queued[0].err
	}
	return nil
}

// wait waits until the queued callbacks have returned. Called from one of them, it returns right away, because that
// callback cannot return before this call does.
func (c *callbackQueue) wait() {
	id := goroutineID()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running && c.id == id {
		return
	}
	for c.pending > 0 {
		if c.cond == nil {
			c.cond = sync.NewCond(&c.mu)
		}
		c.cond.Wait()
	}
}

// goroutineID returns the id of the calling goroutine, read from the first line of its stack trace,
// "goroutine 18 [running]:". It returns 0 if that line cannot be parsed. Then every goroutine gets the same id, so
// callbackQueue.wait returns right away while a callback runs, and never waits for its own caller.
func goroutineID() uint64 {
	var buf [64]byte
	fields := strings.Fields(string(buf[:runtime.Stack(buf[:], false)]))
	if len(fields) < 2 || fields[0] != "goroutine" {
		return 0
	}
	id, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	return id
}

func (p *partitionProducer) LastSequenceID() int64 {
	return atomic.LoadInt64(&p.lastSequenceID)
}

// updateLastSequenceID records the sequence id acknowledged by a send receipt. An ordinary receipt
// stores it as is, so LastSequenceID reports the most recently published id even when explicit
// sequence ids go backwards. On a persistent topic, a receipt for a send the broker deduplicated
// (ledger and entry id -1) may be a replay of a message persisted before a reconnect whose receipt was
// lost; it only raises the value, so it cannot move LastSequenceID behind the id recovered from
// ProducerSuccess.
func (p *partitionProducer) updateLastSequenceID(response *pb.CommandSendReceipt, sequenceID int64) {
	if isDuplicateSendReceipt(response) && !internal.IsNonPersistentTopic(p.topic) {
		p.raiseLastSequenceID(sequenceID)
		return
	}
	atomic.StoreInt64(&p.lastSequenceID, sequenceID)
}

// isDuplicateSendReceipt reports whether the receipt carries ledger and entry id -1. On a persistent
// topic the broker sends that for a duplicate. Non-persistent topics have no deduplication; there the
// broker sends it when it drops the send at its per-connection in-flight limit.
func isDuplicateSendReceipt(response *pb.CommandSendReceipt) bool {
	id := response.GetMessageId()
	return int64(id.GetLedgerId()) == -1 && int64(id.GetEntryId()) == -1
}

// raiseLastSequenceID sets lastSequenceID to sequenceID if that is greater; it never lowers the value.
// It is fed by the last sequence id the broker reports in ProducerSuccess, so that a recreated producer
// reports the previous session's last message, and by deduplicated send receipts.
func (p *partitionProducer) raiseLastSequenceID(sequenceID int64) {
	for {
		current := atomic.LoadInt64(&p.lastSequenceID)
		if sequenceID <= current ||
			atomic.CompareAndSwapInt64(&p.lastSequenceID, current, sequenceID) {
			return
		}
	}
}

func (p *partitionProducer) Flush() error {
	return p.FlushWithCtx(context.Background())
}

func (p *partitionProducer) FlushWithCtx(ctx context.Context) error {
	if p.isClosingOrClosed() {
		return ErrProducerClosed
	}

	flushReq := &flushRequest{
		doneCh: make(chan struct{}),
		err:    nil,
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closedCh:
		return ErrProducerClosed
	case p.cmdChan <- flushReq:
	}

	// wait for the flush request to complete
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closedCh:
		// The flush may have completed just before the close, so prefer its result.
		select {
		case <-flushReq.doneCh:
			return flushReq.err
		default:
			return ErrProducerClosed
		}
	case <-flushReq.doneCh:
		return flushReq.err
	}
}

func (p *partitionProducer) getProducerState() producerState {
	return producerState(p.state.Load())
}

func (p *partitionProducer) isClosingOrClosed() bool {
	state := p.getProducerState()
	return state == producerClosing || state == producerClosed
}

func (p *partitionProducer) setProducerState(state producerState) {
	p.state.Swap(int32(state))
}

// set a new producerState and return the last state
// returns bool if the new state has been set or not
func (p *partitionProducer) casProducerState(oldState, newState producerState) bool {
	return p.state.CompareAndSwap(int32(oldState), int32(newState))
}

func (p *partitionProducer) Close() {
	p.startClose()()
}

// startClose closes the producer and returns once its internal cleanup is done, that is, once closedCh is closed.
// It returns a function that waits until the close it requested has finished, including the callbacks of the
// messages it failed, and the callbacks of the sends that the event loop failed before. producer.Close calls that
// function after it leaves closeOnce, so a callback that calls the public Close does not wait for itself.
func (p *partitionProducer) startClose() (wait func()) {
	if p.isClosingOrClosed() {
		// Another close has started, and this may be a callback of its teardown. Do not wait for the send error
		// callbacks: one of them may be in a Close that waits for that teardown.
		<-p.closedCh
		return func() {}
	}
	p.cancelFunc()

	// The event loop closes the producer. If the producer closes itself instead, the loop may exit without taking
	// the request, so stop waiting to queue it once the producer is closed.
	cp := &closeProducer{doneCh: make(chan struct{})}
	select {
	case p.cmdChan <- cp:
	case <-p.closedCh:
		return p.sendErrorCallbacks.wait
	}

	// The event loop runs no callbacks before it takes the request, and the self-close does not wait for them
	// either, so closedCh is closed in both cases.
	<-p.closedCh
	return func() {
		// When the loop takes the request, wait for it to finish. When the producer closed itself instead, the loop
		// exits without it, and the callbacks of that teardown run after closedCh, as they did before.
		select {
		case <-cp.doneCh:
		case <-p.loopDone:
		}
		// The event loop ran the callbacks of the sends it failed on other goroutines, so that they can call Close.
		// Wait for them as well, as when they ran on the loop before it took the request.
		p.sendErrorCallbacks.wait()
	}
}

type sendRequest struct {
	pool             *sync.Pool
	ctx              context.Context
	msg              *ProducerMessage
	producer         *partitionProducer
	callback         func(MessageID, *ProducerMessage, error)
	callbackOnce     *sync.Once
	publishTime      time.Time
	flushImmediately bool
	totalChunks      int
	chunkID          int
	uuid             string
	chunkRecorder    *chunkRecorder

	// resource management

	memLimit          internal.MemoryLimitController
	reservedMem       int64
	semaphore         internal.Semaphore
	reservedSemaphore int

	// convey settable state

	sendAsBatch         bool
	transaction         *transaction
	schema              Schema
	schemaVersion       []byte
	uncompressedPayload []byte
	uncompressedSize    int64
	compressedPayload   []byte
	compressedSize      int
	payloadChunkSize    int
	mm                  *pb.MessageMetadata
	deliverAt           time.Time
	maxMessageSize      int32
}

func (sr *sendRequest) done(msgID MessageID, err error) {
	if err == nil {
		sr.producer.metrics.PublishLatency.Observe(float64(time.Now().UnixNano()-sr.publishTime.UnixNano()) / 1.0e9)
		sr.producer.metrics.MessagesPublished.Inc()
		sr.producer.metrics.BytesPublished.Add(float64(sr.reservedMem))

		if sr.totalChunks <= 1 || sr.chunkID == sr.totalChunks-1 {
			if sr.producer.options.Interceptors != nil {
				sr.producer.options.Interceptors.OnSendAcknowledgement(sr.producer, sr.msg, msgID)
			}
		}
	}

	if err != nil {
		sr.producer.log.WithError(err).
			WithField("size", sr.reservedMem).
			WithField("properties", sr.msg.Properties)
	}

	if errors.Is(err, ErrSendTimeout) {
		sr.producer.metrics.PublishErrorsTimeout.Inc()
	}

	if errors.Is(err, ErrMessageTooLarge) {
		sr.producer.metrics.PublishErrorsMsgTooLarge.Inc()
	}

	sr.releaseResources()

	// sr.chunkID == -1 means a chunked message is not yet prepared, so that we should fail it immediately
	if sr.totalChunks <= 1 || sr.chunkID == -1 || sr.chunkID == sr.totalChunks-1 {
		sr.callbackOnce.Do(func() {
			runCallback(sr.callback, msgID, sr.msg, err)
		})

		if sr.transaction != nil {
			sr.transaction.endSendOrAckOp(err)
		}
	}

	pool := sr.pool
	if pool != nil {
		// reset all the fields
		*sr = sendRequest{}
		pool.Put(sr)
	}
}

// releaseResources returns the publish permits and the memory reserved by sr. It does nothing for what was already
// returned, so done can call it again.
func (sr *sendRequest) releaseResources() {
	sr.releasePermits()
	sr.releaseMemory()
}

// releasePermits returns the publish permits held by sr, if it still holds them. A chunked request that has not been
// split yet holds one permit per chunk. Once split, each chunk's request holds one.
func (sr *sendRequest) releasePermits() {
	if sr.semaphore != nil {
		for i := 0; i < sr.reservedSemaphore; i++ {
			sr.semaphore.Release()
			sr.producer.metrics.MessagesPending.Dec()
		}
		sr.semaphore = nil
	}
}

// releaseMemory returns the client memory reserved by sr, if it still holds it.
func (sr *sendRequest) releaseMemory() {
	if sr.memLimit != nil {
		sr.memLimit.ReleaseMemory(sr.reservedMem)
		sr.producer.metrics.BytesPending.Sub(float64(sr.reservedMem))
		sr.memLimit = nil
	}
}

func (p *partitionProducer) blockIfQueueFull() bool {
	// DisableBlockIfQueueFull == false means enable block
	return !p.options.DisableBlockIfQueueFull
}

// contextExpiredError is returned when the send context ends while a send waits for resources.
// It is a *Error with the TimeoutError result, like ErrContextExpired, and errors.Is matches both
// ErrContextExpired and the context error, so errors.Is(err, context.Canceled) holds no matter
// whether the cancellation was noticed before or during the reservation.
func contextExpiredError(ctx context.Context) error {
	cause := fmt.Errorf("%w: %w", ErrContextExpired, ctx.Err())
	return &Error{
		msg:    cause.Error(),
		result: TimeoutError,
		cause:  cause,
	}
}

func (p *partitionProducer) reserveSemaphore(sr *sendRequest) error {
	for i := 0; i < sr.totalChunks; i++ {
		if p.blockIfQueueFull() {
			if !p.publishSemaphore.Acquire(sr.ctx) {
				return contextExpiredError(sr.ctx)
			}

			// update sr.semaphore and sr.reservedSemaphore here so that we can release semaphore in the case
			// of that only a part of the chunks acquire succeed
			sr.semaphore = p.publishSemaphore
			sr.reservedSemaphore++
			p.metrics.MessagesPending.Inc()
		} else {
			if !p.publishSemaphore.TryAcquire() {
				return ErrSendQueueIsFull
			}

			// update sr.semaphore and sr.reservedSemaphore here so that we can release semaphore in the case
			// of that only a part of the chunks acquire succeed
			sr.semaphore = p.publishSemaphore
			sr.reservedSemaphore++
			p.metrics.MessagesPending.Inc()
		}
	}

	return nil
}

func (p *partitionProducer) reserveMem(sr *sendRequest) error {
	requiredMem := sr.uncompressedSize
	if !sr.sendAsBatch {
		requiredMem = int64(sr.compressedSize)
	}

	if p.blockIfQueueFull() {
		if !p.client.memLimit.ReserveMemory(sr.ctx, requiredMem) {
			return contextExpiredError(sr.ctx)
		}
	} else {
		if !p.client.memLimit.TryReserveMemory(requiredMem) {
			return ErrMemoryBufferIsFull
		}
	}

	sr.memLimit = p.client.memLimit
	sr.reservedMem += requiredMem
	p.metrics.BytesPending.Add(float64(requiredMem))
	return nil
}

func (p *partitionProducer) reserveResources(sr *sendRequest) error {
	if err := p.reserveSemaphore(sr); err != nil {
		return err
	}
	if err := p.reserveMem(sr); err != nil {
		return err
	}
	return nil
}

type closeProducer struct {
	doneCh chan struct{}
}

type flushRequest struct {
	doneCh chan struct{}
	err    error
}

func (i *pendingItem) done(err error) {
	if i.isDone {
		return
	}

	i.isDone = true
	// return the buffer to the pool after all callbacks have been called.
	defer i.buffer.Release()
	for _, callback := range i.flushCallbacks {
		callback(err)
	}

	if i.cancel != nil {
		i.cancel()
	}
}

// _setConn sets the internal connection field of this partition producer atomically.
// Note: should only be called by this partition producer when a new connection is available.
func (p *partitionProducer) _setConn(conn internal.Connection) {
	p.conn.Store(&conn)
}

// _getConn returns internal connection field of this partition producer atomically.
// Note: should only be called by this partition producer before attempting to use the connection
func (p *partitionProducer) _getConn() internal.Connection {
	// Invariant: The conn must be non-nil for the lifetime of the partitionProducer.
	//            For this reason we leave this cast unchecked and panic() if the
	//            invariant is broken
	return *p.conn.Load()
}

func (p *partitionProducer) loadConn() internal.Connection {
	if v := p.conn.Load(); v != nil {
		return *v
	}
	return nil
}

type chunkRecorder struct {
	chunkedMsgID chunkMessageID
}

func newChunkRecorder() *chunkRecorder {
	return &chunkRecorder{
		chunkedMsgID: chunkMessageID{},
	}
}

func (c *chunkRecorder) setFirstChunkID(msgID *messageID) {
	c.chunkedMsgID.firstChunkID = msgID
}

func (c *chunkRecorder) setLastChunkID(msgID *messageID) {
	c.chunkedMsgID.messageID = msgID
}

func toProtoProducerAccessMode(accessMode ProducerAccessMode) pb.ProducerAccessMode {
	switch accessMode {
	case ProducerAccessModeShared:
		return pb.ProducerAccessMode_Shared
	case ProducerAccessModeExclusive:
		return pb.ProducerAccessMode_Exclusive
	case ProducerAccessModeWaitForExclusive:
		return pb.ProducerAccessMode_WaitForExclusive
	}

	return pb.ProducerAccessMode_Shared
}
