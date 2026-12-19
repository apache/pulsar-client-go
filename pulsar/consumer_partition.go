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
	"container/list"
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/backoff"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/compression"
	cryptointernal "github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/bits-and-blooms/bitset"
	"github.com/pkg/errors"

	uAtomic "go.uber.org/atomic"
)

type consumerState int

const (
	// consumer states
	consumerInit = iota
	consumerReady
	consumerClosing
	consumerClosed
)

var (
	ErrInvalidAck = errors.New("invalid ack")
)

func (s consumerState) String() string {
	switch s {
	case consumerInit:
		return "Initializing"
	case consumerReady:
		return "Ready"
	case consumerClosing:
		return "Closing"
	case consumerClosed:
		return "Closed"
	default:
		return "Unknown"
	}
}

type SubscriptionMode int

const (
	// Make the subscription to be backed by a durable cursor that will retain messages and persist the current
	// position
	Durable SubscriptionMode = iota

	// Lightweight subscription mode that doesn't have a durable cursor associated
	NonDurable
)

const (
	initialReceiverQueueSize           = 1
	receiverQueueExpansionMemThreshold = 0.75
)

const (
	noMessageEntry = -1
)

// Broker error markers. When the broker reports any of these in response
// to a Subscribe command, retrying will not recover — the consumer must give up and notify
// the application. errMsgTopicNotFound and errMsgTopicTerminated are reused from the producer
// path; the rest are consumer-specific.
const (
	errMsgConsumerSubscriptionNotFound = "SubscriptionNotFound"
	errMsgConsumerAuthorizationError   = "AuthorizationError"
	errMsgConsumerBusy                 = "ConsumerBusy"
	errMsgConsumerInvalidTopicName     = "InvalidTopicName"
	errMsgConsumerIncompatibleSchema   = "IncompatibleSchema"
	errMsgConsumerAssignError          = "ConsumerAssignError"
	errMsgConsumerNotAllowedError      = "NotAllowedError"
)

// nonRetriableSubscribeErrorMarkers is the full set of broker error names that should
// terminate the reconnect loop immediately. Detection is by substring match on the
// error message, since the broker error arrives wire-formatted as "<ServerError>: <msg>"
// (see grabConn -> BaseCommand_ERROR handling).
var nonRetriableSubscribeErrorMarkers = []string{
	errMsgTopicNotFound,
	errMsgTopicTerminated,
	errMsgConsumerSubscriptionNotFound,
	errMsgConsumerAuthorizationError,
	errMsgConsumerBusy,
	errMsgConsumerInvalidTopicName,
	errMsgConsumerIncompatibleSchema,
	errMsgConsumerAssignError,
	errMsgConsumerNotAllowedError,
}

func isNonRetriableSubscribeError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, marker := range nonRetriableSubscribeErrorMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// causalCloser is implemented by Consumer wrappers that can record the reason
// they were closed and forward it to a ConsumerCloseInterceptor. The reconnect
// loop uses this to surface the underlying error when it gives up.
type causalCloser interface {
	closeWithCause(err error)
}

type partitionConsumerOpts struct {
	startupContext              context.Context
	topic                       string
	consumerName                string
	subscription                string
	subscriptionType            SubscriptionType
	subscriptionInitPos         SubscriptionInitialPosition
	partitionIdx                int
	priorityLevel               int
	receiverQueueSize           int
	autoReceiverQueueSize       bool
	nackRedeliveryDelay         time.Duration
	nackBackoffPolicy           NackBackoffPolicy
	nackPrecisionBit            *int64
	metadata                    map[string]string
	subProperties               map[string]string
	replicateSubscriptionState  bool
	startMessageID              *trackingMessageID
	startMessageIDInclusive     bool
	subscriptionMode            SubscriptionMode
	readCompacted               bool
	disableForceTopicCreation   bool
	interceptors                ConsumerInterceptors
	maxReconnectToBroker        *uint
	backOffPolicyFunc           func() backoff.Policy
	keySharedPolicy             *KeySharedPolicy
	schema                      Schema
	decryption                  *MessageDecryptionInfo
	ackWithResponse             bool
	maxPendingChunkedMessage    int
	expireTimeOfIncompleteChunk time.Duration
	autoAckIncompleteChunk      bool
	// in failover mode, this callback will be called when consumer change
	consumerEventListener      ConsumerEventListener
	enableBatchIndexAck        bool
	ackGroupingOptions         *AckGroupingOptions
	enableZeroQueueConsumer    bool
	zeroQueueReconnectedPolicy func(*partitionConsumer)
}

type ConsumerEventListener interface {
	BecameActive(consumer Consumer, topicName string, partition int32)
	BecameInactive(consumer Consumer, topicName string, partition int32)
}

// inflightAckRequest is the ack-with-response currently being waited for
// by the events loop.
type inflightAckRequest struct {
	requestID uint64
	cnx       internal.Connection
}

var errAckConsumerClosed = errors.New("consumer closed before ack response was received")

// errEventsLoopExited is returned when a request cannot be served because the events loop has exited.
var errEventsLoopExited = errors.New("failed to send the request to a closing or closed consumer")

type partitionConsumer struct {
	client *client

	// this is needed for sending ConsumerMessage on the messageCh
	parentConsumer Consumer
	state          uAtomic.Int32
	options        *partitionConsumerOpts

	// reachedEndOfTopic is set once the broker reports that all messages of a
	// terminated topic have been consumed.
	reachedEndOfTopic uAtomic.Bool

	conn         atomic.Pointer[internal.Connection]
	cnxKeySuffix int32

	inflightAck atomic.Pointer[inflightAckRequest]
	// Connections on which the broker closed this consumer. Acks that would
	// go out on them fail fast with errAckConsumerClosed instead of waiting
	// for a broker that no longer answers. grabConn takes them before it
	// registers a new subscription and puts them back if that fails.
	closedAckConnsMu sync.Mutex
	closedAckConns   map[internal.Connection]struct{}

	topic        string
	name         string
	consumerID   uint64
	partitionIdx int32

	// shared channel
	messageCh chan ConsumerMessage

	// the number of message slots available
	availablePermits *availablePermits
	// permitMu serializes receiver queue resizes, permit accounting, and the
	// fresh permit window granted on (re)connect. permitsInitialized is guarded
	// by permitMu. connectGen is only written under permitMu, but the flow
	// sender reads it atomically to drop grants of a superseded window.
	permitMu           sync.Mutex
	permitsInitialized bool
	connectGen         uAtomic.Uint64

	// flowQueueMu guards flowQueue. Grants are queued under permitMu and drained
	// by flowSender, so permit accounting never waits for a FLOW enqueue.
	flowQueueMu sync.Mutex
	flowQueue   []permitGrant
	flowWakeCh  chan struct{}
	// flowSendMu orders FLOW enqueues with connection replacement. A blocked
	// enqueue holds it for its duration, so the connection reader must never
	// take it.
	flowSendMu sync.Mutex

	// the size of the queue channel for buffering messages
	maxQueueSize    int32
	queueCh         chan []*message
	startMessageID  atomicMessageID
	lastDequeuedMsg *trackingMessageID

	// This is used to track the seeking message id during the seek operation.
	// It will be set to nil after seek completes and reconnected.
	seekMessageID atomicMessageID

	currentQueueSize       uAtomic.Int32
	scaleReceiverQueueHint uAtomic.Bool
	incomingMessages       uAtomic.Int32
	reconnectCount         uAtomic.Int32

	eventsCh chan interface{}
	// connectedCh carries the generation of the subscribe attempt that
	// succeeded, so a delayed notification cannot initialize the permit window
	// of a newer subscription.
	connectedCh     chan uint64
	connectClosedCh chan *connectionClosed
	closeCh         chan struct{}
	// eventsLoopDone is closed when runEventsLoop returns, after internalClose has finished.
	// closeCh is closed earlier, so that blocked senders and receivers can proceed while internalClose drains.
	eventsLoopDone chan struct{}
	// dispatcherMu guards dispatcherDone and dispatcherStopped.
	dispatcherMu sync.Mutex
	// dispatcherDone is closed when the dispatcher goroutine returns. It is nil until a dispatcher is started.
	dispatcherDone chan struct{}
	// dispatcherStopped is set once the consumer is closing, after which no dispatcher is started.
	dispatcherStopped bool
	// queueMu orders the admission of batches to queueCh against the final drain of the
	// queue on close. queueClosed is set, under the write lock, by that drain.
	queueMu      sync.RWMutex
	queueClosed  bool
	clearQueueCh chan func(id *trackingMessageID)

	nackTracker *negativeAcksTracker
	dlq         *dlqRouter

	log                  log.Logger
	compressionProviders sync.Map //map[pb.CompressionType]compression.Provider
	metrics              *internal.LeveledMetrics
	decryptor            cryptointernal.Decryptor
	schemaInfoCache      *schemaInfoCache

	chunkedMsgCtxMap   *chunkedMsgCtxMap
	unAckChunksTracker *unAckChunksTracker
	ackGroupingTracker ackGroupingTracker

	lastMessageInBroker *trackingMessageID

	redirectedClusterURI atomic.Pointer[string]
	connectCanceler      connectCanceler
	backoffPolicyFunc    func() backoff.Policy

	dispatcherSeekingControlCh chan bool
	// seekMu serializes the seeks of this partition from the pause of the dispatcher until the
	// seek has returned, so that a seek that failed only resumes its own pause.
	seekMu sync.Mutex
	// handle to the dispatcher goroutine
	isSeeking atomic.Bool
	// After executing seekByTime, the client is unaware of the startMessageId.
	// Use this flag to compare markDeletePosition with BrokerLastMessageId when checking hasMoreMessages.
	hasSoughtByTime atomic.Bool

	paused atomic.Bool

	ctx        context.Context
	cancelFunc context.CancelFunc
}

// pauseDispatchMessage used to discard the message in the dispatcher goroutine.
// This method will be called When the parent consumer performs the seek operation.
// After the seek operation, the dispatcher will continue dispatching messages automatically.
func (pc *partitionConsumer) pauseDispatchMessage() {
	select {
	case pc.dispatcherSeekingControlCh <- true:
	case <-pc.closeCh:
		// The dispatcher has exited, so nobody receives from the channel.
		// Seek and SeekByTime report the closed consumer.
	}
}

// resumeDispatchMessage resumes the dispatching paused by pauseDispatchMessage when the seek failed.
// A successful seek makes the broker close the consumer and the reconnection resumes dispatching,
// but no reconnection follows a failed seek.
func (pc *partitionConsumer) resumeDispatchMessage() {
	select {
	case pc.dispatcherSeekingControlCh <- false:
	case <-pc.closeCh:
	}
}

func (pc *partitionConsumer) Topic() string {
	return pc.topic
}

func (pc *partitionConsumer) ReachedEndOfTopic() {
	pc.reachedEndOfTopic.Store(true)
	pc.log.Info("Reached end of topic")
}

func (pc *partitionConsumer) ActiveConsumerChanged(isActive bool) {
	listener := pc.options.consumerEventListener
	if listener == nil {
		// didn't set a listener
		return
	}
	if isActive {
		listener.BecameActive(pc.parentConsumer, pc.topic, pc.partitionIdx)
	} else {
		listener.BecameInactive(pc.parentConsumer, pc.topic, pc.partitionIdx)
	}
}

type availablePermits struct {
	permits uAtomic.Int32
	pc      *partitionConsumer
}

// permitGrant is a FLOW command captured under permitMu. The generation and
// connection identify the permit window it belongs to, so a grant superseded
// by a reconnect is never sent on the connection of the new subscription.
type permitGrant struct {
	permits uint32
	gen     uint64
	conn    internal.Connection
}

func (p *availablePermits) inc() {
	p.pc.permitMu.Lock()
	defer p.pc.permitMu.Unlock()
	p.addLocked(1)
}

func (p *availablePermits) add(delta int32) {
	p.pc.permitMu.Lock()
	defer p.pc.permitMu.Unlock()
	p.addLocked(delta)
}

// addLocked records consumed slots and queues a FLOW grant if the balance
// crossed the threshold. Callers must hold permitMu.
func (p *availablePermits) addLocked(delta int32) {
	if !p.pc.permitsInitialized && !p.pc.isZeroQueueConsumer() {
		return
	}
	p.permits.Add(delta)
	p.flowIfNeedLocked()
}

func (p *availablePermits) reset() {
	p.permits.Store(0)
}

func (p *availablePermits) get() int32 {
	return p.permits.Load()
}

// flowIfNeedLocked moves the balance into a queued grant when it reached the
// threshold. Callers must hold permitMu.
func (p *availablePermits) flowIfNeedLocked() {
	if p.pc.paused.Load() {
		return
	}
	if !p.pc.permitsInitialized && !p.pc.isZeroQueueConsumer() {
		return
	}

	// TODO implement a better flow controller
	// send more permits if needed
	var flowThreshold int32
	if p.pc.options.autoReceiverQueueSize {
		flowThreshold = int32(math.Max(float64(p.pc.currentQueueSize.Load()/2), 1))
	} else {
		flowThreshold = int32(math.Max(float64(p.pc.maxQueueSize/2), 1))
	}

	current := p.get()
	if current >= flowThreshold {
		availablePermits := current
		requestedPermits := current
		// check if permits changed
		if !p.permits.CompareAndSwap(current, 0) {
			return
		}

		p.pc.log.Debugf("requesting more permits=%d available=%d", requestedPermits, availablePermits)
		p.pc.enqueueFlowLocked(uint32(requestedPermits))
	}
}

func (p *availablePermits) flush() {
	p.pc.permitMu.Lock()
	defer p.pc.permitMu.Unlock()
	p.flushLocked()
}

// flushLocked moves every withheld permit into a queued grant. Callers must
// hold permitMu.
func (p *availablePermits) flushLocked() {
	if p.pc.paused.Load() {
		return
	}
	if !p.pc.permitsInitialized && !p.pc.isZeroQueueConsumer() {
		return
	}

	for {
		current := p.get()
		if current <= 0 {
			return
		}

		if p.permits.CompareAndSwap(current, 0) {
			p.pc.log.Debugf("flushing withheld permits=%d", current)
			p.pc.enqueueFlowLocked(uint32(current))
			return
		}
	}
}

// atomicMessageID is a wrapper for trackingMessageID to make get and set atomic
type atomicMessageID struct {
	msgID *trackingMessageID
	sync.RWMutex
}

func (a *atomicMessageID) get() *trackingMessageID {
	a.RLock()
	defer a.RUnlock()
	return a.msgID
}

func (a *atomicMessageID) set(msgID *trackingMessageID) {
	a.Lock()
	defer a.Unlock()
	a.msgID = msgID
}

type schemaInfoCache struct {
	lock   sync.RWMutex
	cache  map[string]Schema
	client *client
	topic  string
}

func newSchemaInfoCache(client *client, topic string) *schemaInfoCache {
	return &schemaInfoCache{
		cache:  make(map[string]Schema),
		client: client,
		topic:  topic,
	}
}

func (s *schemaInfoCache) Get(schemaVersion []byte) (schema Schema, err error) {
	key := hex.EncodeToString(schemaVersion)
	s.lock.RLock()
	schema, ok := s.cache[key]
	s.lock.RUnlock()
	if ok {
		return schema, nil
	}

	//	cache missed, try to use lookupService to find schema info
	lookupSchema, err := s.client.lookupService.GetSchema(s.topic, schemaVersion)
	if err != nil {
		return nil, err
	}
	schema, err = NewSchema(
		//	lookupSchema.SchemaType is internal package SchemaType type,
		//	we need to cast it to pulsar.SchemaType as soon as we use it in current pulsar package
		SchemaType(lookupSchema.SchemaType),
		lookupSchema.Data,
		lookupSchema.Properties,
	)
	if err != nil {
		return nil, err
	}

	s.add(key, schema)
	return schema, nil
}

func (s *schemaInfoCache) add(schemaVersionHash string, schema Schema) {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.cache[schemaVersionHash] = schema
}

func newPartitionConsumer(parent Consumer, client *client, options *partitionConsumerOpts,
	messageCh chan ConsumerMessage, dlq *dlqRouter, metrics *internal.LeveledMetrics,
	startDispatcher bool) (*partitionConsumer, error) {
	var boFunc func() backoff.Policy
	if options.backOffPolicyFunc != nil {
		boFunc = options.backOffPolicyFunc
	} else {
		boFunc = backoff.NewDefaultBackoff
	}

	// The partition index is parsed from the topic name; guard the int32
	// conversion below against out-of-range values.
	if options.partitionIdx > math.MaxInt32 || options.partitionIdx < math.MinInt32 {
		return nil, fmt.Errorf("partition index %d is out of the valid int32 range", options.partitionIdx)
	}

	ctx, cancelFunc := context.WithCancel(context.Background())
	pc := &partitionConsumer{
		parentConsumer:             parent,
		client:                     client,
		options:                    options,
		cnxKeySuffix:               client.cnxPool.GenerateRoundRobinIndex(),
		topic:                      options.topic,
		name:                       options.consumerName,
		consumerID:                 client.rpcClient.NewConsumerID(),
		partitionIdx:               int32(options.partitionIdx),
		eventsCh:                   make(chan interface{}, 10),
		maxQueueSize:               int32(options.receiverQueueSize),
		queueCh:                    make(chan []*message, options.receiverQueueSize),
		startMessageID:             atomicMessageID{msgID: options.startMessageID},
		seekMessageID:              atomicMessageID{msgID: nil},
		connectedCh:                make(chan uint64, 1),
		flowWakeCh:                 make(chan struct{}, 1),
		messageCh:                  messageCh,
		connectClosedCh:            make(chan *connectionClosed, 1),
		closeCh:                    make(chan struct{}),
		eventsLoopDone:             make(chan struct{}),
		clearQueueCh:               make(chan func(id *trackingMessageID)),
		compressionProviders:       sync.Map{},
		dlq:                        dlq,
		metrics:                    metrics,
		schemaInfoCache:            newSchemaInfoCache(client, options.topic),
		backoffPolicyFunc:          boFunc,
		dispatcherSeekingControlCh: make(chan bool),
		ctx:                        ctx,
		cancelFunc:                 cancelFunc,
	}
	if pc.options.autoReceiverQueueSize {
		pc.currentQueueSize.Store(initialReceiverQueueSize)
		pc.client.memLimit.RegisterTrigger(pc.shrinkReceiverQueueSize)
	} else {
		pc.currentQueueSize.Store(int32(pc.options.receiverQueueSize))
	}
	pc.availablePermits = &availablePermits{pc: pc}
	pc.chunkedMsgCtxMap = newChunkedMsgCtxMap(options.maxPendingChunkedMessage, pc)
	pc.unAckChunksTracker = newUnAckChunksTracker(pc)
	if isNonPersistentTopic(pc.topic) {
		// Non-persistent topics discard acks entirely; see
		// nonPersistentAckGroupingTracker.
		pc.ackGroupingTracker = newNonPersistentAckGroupingTracker()
	} else {
		pc.ackGroupingTracker = newAckGroupingTracker(options.ackGroupingOptions,
			func(id MessageID) { pc.sendIndividualAck(id) },
			func(id MessageID) { pc.sendCumulativeAck(id) },
			func(ids []*pb.MessageIdData) {
				_ = pc.sendEvent(&ackListRequest{
					errCh:  nil, // ignore the error
					msgIDs: ids,
				})
			})
	}
	pc.setConsumerState(consumerInit)
	pc.log = client.log.SubLogger(log.Fields{
		"name":         pc.name,
		"topic":        options.topic,
		"subscription": options.subscription,
		"consumerID":   pc.consumerID,
	})

	var decryptor cryptointernal.Decryptor
	if pc.options.decryption == nil {
		decryptor = cryptointernal.NewNoopDecryptor() // default to noopDecryptor
	} else {
		decryptor = cryptointernal.NewConsumerDecryptor(
			options.decryption.KeyReader,
			options.decryption.MessageCrypto,
			pc.log,
		)
	}

	pc.decryptor = decryptor

	pc.nackTracker = newNegativeAcksTracker(pc, options.nackRedeliveryDelay, options.nackBackoffPolicy, pc.log,
		options.nackPrecisionBit)

	err := pc.grabConnWithRetry()
	if err != nil {
		pc.cancelFunc()
		pc.log.WithError(err).Error("Failed to create consumer")
		pc.nackTracker.Close()
		pc.ackGroupingTracker.close()
		pc.chunkedMsgCtxMap.Close()
		return nil, err
	}
	pc.log.Info("Created consumer")
	pc.setConsumerState(consumerReady)

	startingMessageID := pc.startMessageID.get()
	if pc.options.startMessageIDInclusive && startingMessageID != nil && startingMessageID.equal(latestMessageID) {
		msgIDResp, err := pc.requestGetLastMessageID()
		if err != nil {
			pc.Close()
			return nil, err
		}
		msgID := convertToMessageID(msgIDResp.GetLastMessageId())
		if msgID.entryID != noMessageEntry {
			pc.startMessageID.set(msgID)

			// use the WithoutClear version because the dispatcher is not started yet
			err = pc.requestSeekWithoutClear(msgID.messageID)
			if err != nil {
				pc.Close()
				return nil, err
			}
		}
	}

	go pc.runEventsLoop()
	go pc.flowSender()
	if startDispatcher {
		pc.startDispatcher()
	}

	return pc, nil
}

// grabConnWithRetry retries initial ServiceNotReady failures until the operation
// deadline, including in-flight lookup, connection and subscription attempts.
func (pc *partitionConsumer) grabConnWithRetry() error {
	timeout := pc.client.operationTimeout
	if timeout <= 0 {
		timeout = defaultOperationTimeout
	}
	ctx, cancel := context.WithTimeout(pc.ctx, timeout)
	if parent := pc.options.startupContext; parent != nil {
		stop := context.AfterFunc(parent, cancel)
		defer stop()
		if parent.Err() != nil {
			cancel()
		}
	}
	defer cancel()
	bo := pc.backoffPolicyFunc()
	var lastErr error
	retriedMigration := false
	for {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return errors.Wrap(err, lastErr.Error())
			}
			return err
		}
		lastErr = pc.grabConnWithContext(ctx, assignedBrokerTarget{})
		if lastErr == nil {
			return nil
		}
		if !retriedMigration && errors.Is(lastErr, errBrokerClosedDuringConnect) && pc.getRedirectedClusterURI() != "" {
			// Keep the initial migration retry within the same startup budget.
			retriedMigration = true
			continue
		}
		// Broker errors include the code before the message. Don't retry a
		// permanent error just because its message mentions ServiceNotReady.
		msg := strings.TrimPrefix(lastErr.Error(), "server error: ")
		code := pb.ServerError_ServiceNotReady.String()
		if msg != code && !strings.HasPrefix(msg, code+":") {
			return lastErr
		}
		timer := time.NewTimer(bo.Next())
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (pc *partitionConsumer) startDispatcher() {
	if done := pc.beginDispatcher(); done != nil {
		go func() {
			defer done()
			pc.dispatcher()
		}()
	}
}

// beginDispatcher registers a dispatcher goroutine that closeAndWait waits for. The caller runs
// pc.dispatcher() and calls the returned function when it returns. It returns nil when the consumer is
// already closing, in which case no dispatcher may run: nobody would wait for it.
func (pc *partitionConsumer) beginDispatcher() func() {
	pc.dispatcherMu.Lock()
	defer pc.dispatcherMu.Unlock()
	if pc.dispatcherStopped {
		return nil
	}
	done := make(chan struct{})
	pc.dispatcherDone = done
	return func() { close(done) }
}

// waitDispatcher waits for the dispatcher goroutine to exit, after which nothing sends to the
// application's message channel any more. closeCh must be closed, which is what makes the dispatcher return.
func (pc *partitionConsumer) waitDispatcher() {
	pc.dispatcherMu.Lock()
	pc.dispatcherStopped = true
	done := pc.dispatcherDone
	pc.dispatcherMu.Unlock()
	if done != nil {
		<-done
	}
}

func (pc *partitionConsumer) unsubscribe(force bool) error {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to unsubscribe closing or closed consumer")
		return errors.New("consumer state is closed")
	}

	req := &unsubscribeRequest{doneCh: make(chan struct{}), force: force}
	if err := pc.sendAndWait(req, req.doneCh); err != nil {
		return err
	}
	if req.unsubscribed {
		// Close() skips a consumer that is no longer ready, so release its resources here.
		pc.closeAndWait(true)
	}
	return req.err
}

// ackIDCommon handles common logic for acknowledging messages with or without transactions.
// withTxn should be set to true when dealing with transactions.
func (pc *partitionConsumer) ackIDCommon(msgID MessageID, withResponse bool, txn Transaction) error {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to ack by closing or closed consumer")
		return errors.New("consumer state is closed")
	}

	if cmid, ok := msgID.(*chunkMessageID); ok {
		pc.observeProcessingTime(cmid)
		if txn == nil {
			return pc.unAckChunksTracker.ack(cmid)
		}
		return pc.unAckChunksTracker.ackWithTxn(cmid, txn)
	}

	trackingID := toTrackingMessageID(msgID)

	if trackingID != nil && trackingID.ack() {
		// All messages in the same batch have been acknowledged, we only need to acknowledge the
		// MessageID that represents the entry that stores the whole batch
		trackingID = &trackingMessageID{
			messageID: &messageID{
				ledgerID: trackingID.ledgerID,
				entryID:  trackingID.entryID,
			},
		}
		pc.metrics.AcksCounter.Inc()
		// trackingID has just been rebuilt without a receive time, so read it from the acked ID
		pc.observeProcessingTime(msgID)
	} else if !pc.options.enableBatchIndexAck {
		return nil
	}

	var err error
	if withResponse {
		if txn != nil {
			ackReq := pc.sendIndividualAckWithTxn(trackingID, txn.(*transaction))
			if err = pc.waitEvent(ackReq.doneCh); err == nil {
				err = ackReq.err
			}
		} else {
			ackReq := pc.sendIndividualAck(trackingID)
			if err = pc.waitEvent(ackReq.doneCh); err == nil {
				err = ackReq.err
			}
		}
	} else {
		pc.ackGroupingTracker.add(trackingID)
	}
	pc.options.interceptors.OnAcknowledge(pc.parentConsumer, msgID)
	return err
}

// AckIDWithTxn acknowledges the consumption of a message with transaction.
func (pc *partitionConsumer) AckIDWithTxn(msgID MessageID, txn Transaction) error {
	return pc.ackIDCommon(msgID, true, txn)
}

// ackID acknowledges the consumption of a message and optionally waits for response from the broker.
func (pc *partitionConsumer) ackID(msgID MessageID, withResponse bool) error {
	return pc.ackIDCommon(msgID, withResponse, nil)
}

// observeProcessingTime records the time between receiving the message identified by msgID and
// acknowledging it. IDs without a receive time, such as ones built by the application or returned
// by DeserializeMessageID, are not recorded.
func (pc *partitionConsumer) observeProcessingTime(msgID MessageID) {
	var receivedTime time.Time
	switch id := msgID.(type) {
	case *trackingMessageID:
		receivedTime = id.receivedTime
	case *chunkMessageID:
		receivedTime = id.receivedTime
	}
	if receivedTime.IsZero() {
		return
	}
	pc.metrics.ProcessingTime.Observe(time.Since(receivedTime).Seconds())
}

func (pc *partitionConsumer) internalAckWithTxn(req *ackWithTxnRequest) {
	defer close(req.doneCh)
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to ack by closing or closed consumer")
		req.err = newError(ConsumerClosed, "Failed to ack by closing or closed consumer")
		return
	}
	if req.Transaction.state.Load() != int32(TxnOpen) {
		pc.log.WithField("state", req.Transaction.state.Load()).Error("Failed to ack by a non-open transaction.")
		req.err = newError(InvalidStatus, "Failed to ack by a non-open transaction.")
		return
	}
	msgID := req.msgID

	messageIDs := make([]*pb.MessageIdData, 1)
	messageIDs[0] = &pb.MessageIdData{
		LedgerId: proto.Uint64(uint64(msgID.ledgerID)),
		EntryId:  proto.Uint64(uint64(msgID.entryID)),
	}
	if pc.options.enableBatchIndexAck && msgID.tracker != nil {
		ackSet := msgID.tracker.toAckSet()
		if ackSet != nil {
			messageIDs[0].AckSet = ackSet
		}
	}

	reqID := pc.client.rpcClient.NewRequestID()
	txnID := req.Transaction.GetTxnID()
	cmdAck := &pb.CommandAck{
		ConsumerId:     proto.Uint64(pc.consumerID),
		MessageId:      messageIDs,
		AckType:        pb.CommandAck_Individual.Enum(),
		TxnidMostBits:  proto.Uint64(txnID.MostSigBits),
		TxnidLeastBits: proto.Uint64(txnID.LeastSigBits),
	}

	if err := req.Transaction.registerAckTopic(pc.options.topic, pc.options.subscription); err != nil {
		req.err = err
		return
	}

	if err := req.Transaction.registerSendOrAckOp(); err != nil {
		req.err = err
		return
	}

	cmdAck.RequestId = proto.Uint64(reqID)
	cnx := pc._getConn()
	pc.inflightAck.Store(&inflightAckRequest{requestID: reqID, cnx: cnx})
	if pc.connClosedForAck(cnx) {
		pc.inflightAck.Store(nil)
		pc.log.Debug("Skip ack on a connection that closed this consumer")
		req.Transaction.endSendOrAckOp(errAckConsumerClosed)
		req.err = errAckConsumerClosed
		return
	}
	_, err := pc.client.rpcClient.RequestOnCnx(context.Background(), cnx, reqID, pb.BaseCommand_ACK, cmdAck)
	pc.inflightAck.Store(nil)
	if err != nil {
		pc.log.WithError(err).Error("Ack with response error")
	}
	req.Transaction.endSendOrAckOp(err)
	req.err = err
}

func (pc *partitionConsumer) internalUnsubscribe(unsub *unsubscribeRequest) {
	defer close(unsub.doneCh)

	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to unsubscribe closing or closed consumer")
		return
	}

	pc.setConsumerState(consumerClosing)
	requestID := pc.client.rpcClient.NewRequestID()
	cmdUnsubscribe := &pb.CommandUnsubscribe{
		RequestId:  proto.Uint64(requestID),
		ConsumerId: proto.Uint64(pc.consumerID),
		Force:      proto.Bool(unsub.force),
	}
	_, err := pc.client.rpcClient.RequestOnCnx(
		context.Background(), pc._getConn(), requestID, pb.BaseCommand_UNSUBSCRIBE, cmdUnsubscribe)
	if err != nil {
		pc.log.WithError(err).Error("Failed to unsubscribe consumer")
		unsub.err = err
		// Set the state to ready for closing the consumer
		pc.setConsumerState(consumerReady)
		// Should'nt remove the consumer handler
		return
	}

	pc._getConn().DeleteConsumeHandler(pc.consumerID)
	if pc.nackTracker != nil {
		pc.nackTracker.Close()
	}
	pc.log.Infof("The consumer[%d] successfully unsubscribed", pc.consumerID)
	pc.setConsumerState(consumerClosed)
	unsub.unsubscribed = true
}

func (pc *partitionConsumer) getLastMessageID() (*trackingMessageID, error) {
	res, err := pc.getLastMessageIDAndMarkDeletePosition()
	if err != nil {
		return nil, err
	}
	return res.msgID, err
}

func (pc *partitionConsumer) getLastMessageIDAndMarkDeletePosition() (*getLastMsgIDResult, error) {
	errClosed := errors.New("failed to getLastMessageID for the closing or closed consumer")
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to getLastMessageID for the closing or closed consumer")
		return nil, errClosed
	}
	bo := pc.backoffPolicyFunc()

	ctx, cancel := context.WithTimeout(context.Background(), pc.client.operationTimeout)
	defer cancel()
	request := func() (*getLastMsgIDResult, error) {
		req := &getLastMsgIDRequest{doneCh: make(chan struct{})}
		// closeCh is closed when the events loop exits, after which nobody reads eventsCh or completes req
		select {
		case pc.eventsCh <- req:
		case <-pc.closeCh:
			cancel() // a closed consumer is not retriable
			return nil, errClosed
		case <-ctx.Done():
			return nil, ctx.Err()
		}

		// wait for the request to complete
		select {
		case <-req.doneCh:
		case <-pc.closeCh:
			// prefer the result when the loop completed the request before it exited
			select {
			case <-req.doneCh:
			default:
				cancel()
				return nil, errClosed
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		res := &getLastMsgIDResult{req.msgID, req.markDeletePosition}
		return res, req.err
	}

	res, err := internal.Retry(ctx, request, func(err error) time.Duration {
		nextDelay := bo.Next()
		pc.log.WithError(err).Errorf("Failed to get last message id from broker, retrying in %v...", nextDelay)
		return nextDelay
	})
	if err != nil {
		pc.log.WithError(err).Error("Failed to getLastMessageID")
		return nil, fmt.Errorf("failed to getLastMessageID due to %w", err)
	}

	return res, nil
}

func (pc *partitionConsumer) internalGetLastMessageID(req *getLastMsgIDRequest) {
	defer close(req.doneCh)
	rsp, err := pc.requestGetLastMessageID()
	if err != nil {
		req.err = err
		return
	}
	req.msgID = convertToMessageID(rsp.GetLastMessageId())
	req.markDeletePosition = convertToMessageID(rsp.GetConsumerMarkDeletePosition())
}

func (pc *partitionConsumer) requestGetLastMessageID() (*pb.CommandGetLastMessageIdResponse, error) {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to getLastMessageID closing or closed consumer")
		return nil, errors.New("failed to getLastMessageID closing or closed consumer")
	}

	requestID := pc.client.rpcClient.NewRequestID()
	cmdGetLastMessageID := &pb.CommandGetLastMessageId{
		RequestId:  proto.Uint64(requestID),
		ConsumerId: proto.Uint64(pc.consumerID),
	}
	res, err := pc.client.rpcClient.RequestOnCnx(context.Background(), pc._getConn(), requestID,
		pb.BaseCommand_GET_LAST_MESSAGE_ID, cmdGetLastMessageID)
	if err != nil {
		pc.log.WithError(err).Error("Failed to get last message id")
		return nil, err
	}
	return res.Response.GetLastMessageIdResponse, nil
}

func (pc *partitionConsumer) sendIndividualAck(msgID MessageID) *ackRequest {
	ackReq := &ackRequest{
		doneCh:  make(chan struct{}),
		ackType: individualAck,
		msgID:   *msgID.(*trackingMessageID),
	}
	if err := pc.sendEvent(ackReq); err != nil {
		ackReq.err = err
		close(ackReq.doneCh)
	}
	return ackReq
}

func (pc *partitionConsumer) sendIndividualAckWithTxn(msgID MessageID, txn *transaction) *ackWithTxnRequest {
	ackReq := &ackWithTxnRequest{
		Transaction: txn,
		doneCh:      make(chan struct{}),
		ackType:     individualAck,
		msgID:       *msgID.(*trackingMessageID),
	}
	if err := pc.sendEvent(ackReq); err != nil {
		ackReq.err = err
		close(ackReq.doneCh)
	}
	return ackReq
}

func (pc *partitionConsumer) AckIDWithResponse(msgID MessageID) error {
	if !checkMessageIDType(msgID) {
		pc.log.Errorf("invalid message id type %T", msgID)
		return fmt.Errorf("invalid message id type %T", msgID)
	}
	return pc.ackID(msgID, true)
}

func (pc *partitionConsumer) AckID(msgID MessageID) error {
	if !checkMessageIDType(msgID) {
		pc.log.Errorf("invalid message id type %T", msgID)
		return fmt.Errorf("invalid message id type %T", msgID)
	}
	return pc.ackID(msgID, false)
}

// isNonPartitionedTopicMessageID reports whether msgID identifies a message of the non-partitioned
// topic consumed by pc although its partition index is -1 rather than pc's index 0. Message ids from
// the Java client use -1 for non-partitioned topics, and so does a serialized id that omits the
// partition field. A -1 partition index never belongs to a partition of a partitioned topic, and the
// earliest and latest message ids are seek markers rather than messages, so both are excluded. The
// markers are matched by ledger and entry id because a deserialized marker is a different instance.
func (pc *partitionConsumer) isNonPartitionedTopicMessageID(msgID MessageID) bool {
	if msgID.PartitionIdx() != -1 || pc.partitionIdx != 0 || internal.IsPartitionTopicName(pc.topic) {
		return false
	}
	ledgerID, entryID := msgID.LedgerID(), msgID.EntryID()
	isEarliest := ledgerID == earliestMessageID.ledgerID && entryID == earliestMessageID.entryID
	isLatest := ledgerID == latestMessageID.ledgerID && entryID == latestMessageID.entryID
	return !isEarliest && !isLatest
}

func (pc *partitionConsumer) AckIDList(msgIDs []MessageID) error {
	if !pc.options.ackWithResponse {
		for _, msgID := range msgIDs {
			if err := pc.AckID(msgID); err != nil {
				return err
			}
		}
		return nil
	}

	chunkedMsgIDs := make([]*chunkMessageID, 0) // we need to remove them after acknowledging
	pendingAcks := make(map[position]*bitset.BitSet)
	validMsgIDs := make([]MessageID, 0, len(msgIDs))

	// They might be complete after the whole for loop
	for _, msgID := range msgIDs {
		if msgID.PartitionIdx() != pc.partitionIdx && !pc.isNonPartitionedTopicMessageID(msgID) {
			pc.log.Errorf("%v inconsistent partition index %v (current: %v)", msgID, msgID.PartitionIdx(), pc.partitionIdx)
		} else if msgID.BatchIdx() >= 0 && msgID.BatchSize() > 0 &&
			msgID.BatchIdx() >= msgID.BatchSize() {
			pc.log.Errorf("%v invalid batch index %v (size: %v)", msgID, msgID.BatchIdx(), msgID.BatchSize())
		} else {
			valid := true
			switch convertedMsgID := msgID.(type) {
			case *trackingMessageID:
				position := newPosition(msgID)
				if convertedMsgID.ack() {
					pendingAcks[position] = nil
					pc.observeProcessingTime(convertedMsgID)
				} else if pc.options.enableBatchIndexAck {
					pendingAcks[position] = convertedMsgID.tracker.getAckBitSet()
				}
			case *chunkMessageID:
				for _, id := range pc.unAckChunksTracker.get(convertedMsgID) {
					pendingAcks[newPosition(id)] = nil
				}
				chunkedMsgIDs = append(chunkedMsgIDs, convertedMsgID)
				pc.observeProcessingTime(convertedMsgID)
			case *messageID:
				pendingAcks[newPosition(msgID)] = nil
			default:
				pc.log.Errorf("invalid message id type %T: %v", msgID, msgID)
				valid = false
			}
			if valid {
				validMsgIDs = append(validMsgIDs, msgID)
			}
		}
	}

	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to ack by closing or closed consumer")
		return toAckError(map[error][]MessageID{errors.New("consumer state is closed"): validMsgIDs})
	}

	pc.metrics.AcksCounter.Add(float64(len(validMsgIDs)))

	req := &ackListRequest{
		errCh:  make(chan error),
		msgIDs: toMsgIDDataList(pendingAcks),
	}
	err := pc.sendEvent(req)
	if err == nil {
		select {
		case err = <-req.errCh:
		case <-pc.closeCh:
			err = errEventsLoopExited
		}
	}
	if err != nil {
		return toAckError(map[error][]MessageID{err: validMsgIDs})
	}
	for _, id := range chunkedMsgIDs {
		pc.unAckChunksTracker.remove(id)
	}
	for _, id := range msgIDs {
		pc.options.interceptors.OnAcknowledge(pc.parentConsumer, id)
	}
	return nil
}

func toAckError(errorMap map[error][]MessageID) AckError {
	e := AckError{}
	for err, ids := range errorMap {
		for _, id := range ids {
			e[id] = err
		}
	}
	return e
}

func (pc *partitionConsumer) AckIDCumulative(msgID MessageID) error {
	if !checkMessageIDType(msgID) {
		pc.log.Errorf("invalid message id type %T", msgID)
		return fmt.Errorf("invalid message id type %T", msgID)
	}
	return pc.internalAckIDCumulative(msgID, false)
}

func (pc *partitionConsumer) AckIDWithResponseCumulative(msgID MessageID) error {
	if !checkMessageIDType(msgID) {
		pc.log.Errorf("invalid message id type %T", msgID)
		return fmt.Errorf("invalid message id type %T", msgID)
	}
	return pc.internalAckIDCumulative(msgID, true)
}

func (pc *partitionConsumer) isAllowAckCumulative() bool {
	return pc.options.subscriptionType != Shared && pc.options.subscriptionType != KeyShared
}

func (pc *partitionConsumer) internalAckIDCumulative(msgID MessageID, withResponse bool) error {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to ack by closing or closed consumer")
		return errors.New("consumer state is closed")
	}

	if !pc.isAllowAckCumulative() {
		return errors.Wrap(ErrInvalidAck, "cumulative ack is not allowed for the Shared/KeyShared subscription type")
	}

	// chunk message id will be converted to tracking message id
	trackingID := toTrackingMessageID(msgID)
	if trackingID == nil {
		return errors.New("failed to convert trackingMessageID")
	}

	var msgIDToAck *trackingMessageID
	if trackingID.ackCumulative() || pc.options.enableBatchIndexAck {
		msgIDToAck = trackingID
	} else if !trackingID.tracker.hasPrevBatchAcked() {
		// get previous batch message id
		msgIDToAck = trackingID.prev()
		trackingID.tracker.setPrevBatchAcked()
	} else {
		// waiting for all the msgs are acked in this batch
		return nil
	}

	pc.metrics.AcksCounter.Inc()
	pc.observeProcessingTime(msgID)

	var ackReq *ackRequest
	if withResponse {
		ackReq = pc.sendCumulativeAck(msgIDToAck)
		if err := pc.waitEvent(ackReq.doneCh); err != nil {
			return err
		}
	} else {
		pc.ackGroupingTracker.addCumulative(msgIDToAck)
	}

	pc.options.interceptors.OnAcknowledge(pc.parentConsumer, msgID)

	if cmid, ok := msgID.(*chunkMessageID); ok {
		pc.unAckChunksTracker.remove(cmid)
	}

	if ackReq == nil {
		return nil
	}
	return ackReq.err
}

func (pc *partitionConsumer) sendCumulativeAck(msgID MessageID) *ackRequest {
	ackReq := &ackRequest{
		doneCh:  make(chan struct{}),
		ackType: cumulativeAck,
		msgID:   *msgID.(*trackingMessageID),
	}
	if err := pc.sendEvent(ackReq); err != nil {
		ackReq.err = err
		close(ackReq.doneCh)
	}
	return ackReq
}

func (pc *partitionConsumer) NackID(msgID MessageID) {
	if !checkMessageIDType(msgID) {
		pc.log.Warnf("invalid message id type %T", msgID)
		return
	}

	if cmid, ok := msgID.(*chunkMessageID); ok {
		pc.unAckChunksTracker.nack(cmid)
		return
	}

	trackingID := toTrackingMessageID(msgID)

	pc.nackTracker.Add(trackingID.messageID)
	pc.metrics.NacksCounter.Inc()
}

func (pc *partitionConsumer) NackMsg(msg Message) {
	pc.nackTracker.AddMessage(msg)
	pc.metrics.NacksCounter.Inc()
}

func (pc *partitionConsumer) Redeliver(msgIDs []messageID) {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to redeliver closing or closed consumer")
		return
	}
	if err := pc.sendEvent(&redeliveryRequest{msgIDs}); err != nil {
		pc.log.WithError(err).Error("Failed to redeliver")
		return
	}

	iMsgIDs := make([]MessageID, len(msgIDs))
	for i := range iMsgIDs {
		iMsgIDs[i] = &msgIDs[i]
	}
	pc.options.interceptors.OnNegativeAcksSend(pc.parentConsumer, iMsgIDs)
}

func (pc *partitionConsumer) internalRedeliver(req *redeliveryRequest) {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to redeliver closing or closed consumer")
		return
	}
	msgIDs := req.msgIDs
	pc.log.Debug("Request redelivery after negative ack for messages", msgIDs)

	msgIDDataList := make([]*pb.MessageIdData, len(msgIDs))
	for i := 0; i < len(msgIDs); i++ {
		msgIDDataList[i] = &pb.MessageIdData{
			LedgerId: proto.Uint64(uint64(msgIDs[i].ledgerID)),
			EntryId:  proto.Uint64(uint64(msgIDs[i].entryID)),
		}
	}

	err := pc.client.rpcClient.RequestOnCnxNoWait(context.Background(), pc._getConn(),
		pb.BaseCommand_REDELIVER_UNACKNOWLEDGED_MESSAGES, &pb.CommandRedeliverUnacknowledgedMessages{
			ConsumerId: proto.Uint64(pc.consumerID),
			MessageIds: msgIDDataList,
		})
	if err != nil {
		pc.log.Error("Connection was closed when request redeliver cmd")
	}
}

func (pc *partitionConsumer) getConsumerState() consumerState {
	return consumerState(pc.state.Load())
}

func (pc *partitionConsumer) setConsumerState(state consumerState) {
	pc.state.Store(int32(state))
}

func (pc *partitionConsumer) Close() {

	if pc.getConsumerState() != consumerReady {
		return
	}

	pc.closeAndWait(false)
}

// closeAndWait stops the consumer's timers and goroutines and waits for the events loop and the dispatcher to exit.
// unsubscribed skips closing the consumer on the broker, which already removed it.
func (pc *partitionConsumer) closeAndWait(unsubscribed bool) {
	pc.cancelFunc()

	// flush all pending ACK requests and terminate the timer goroutine
	pc.ackGroupingTracker.close()

	// close chunkedMsgCtxMap
	pc.chunkedMsgCtxMap.Close()

	req := &closeRequest{doneCh: make(chan struct{}), unsubscribed: unsubscribed}
	// A send error only says that the events loop is exiting. Either way, wait for the loop itself rather than
	// for closeCh or req.doneCh: closeCh is closed before internalClose finishes draining the local queue,
	// and req.doneCh is never closed when the loop exited without handling the request.
	_ = pc.sendEvent(req)
	<-pc.eventsLoopDone
	// The dispatcher may still be about to send to the application's message channel, which the
	// application is free to close once Close returns.
	pc.waitDispatcher()
}

// sendEvent hands req to the events loop. It fails when the events loop has exited (closeCh is closed),
// because nobody is left to read eventsCh.
func (pc *partitionConsumer) sendEvent(req interface{}) error {
	select {
	case pc.eventsCh <- req:
		return nil
	case <-pc.closeCh:
		return errEventsLoopExited
	}
}

// waitEvent waits for doneCh to be closed by the events loop. It fails when the events loop exits first.
func (pc *partitionConsumer) waitEvent(doneCh <-chan struct{}) error {
	select {
	case <-doneCh:
		return nil
	case <-pc.closeCh:
		// prefer the result when the request was completed before the loop exited
		select {
		case <-doneCh:
			return nil
		default:
			return errEventsLoopExited
		}
	}
}

func (pc *partitionConsumer) sendAndWait(req interface{}, doneCh <-chan struct{}) error {
	if err := pc.sendEvent(req); err != nil {
		return err
	}
	return pc.waitEvent(doneCh)
}

func (pc *partitionConsumer) Seek(msgID MessageID) error {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to seek by closing or closed consumer")
		return errors.New("failed to seek by closing or closed consumer")
	}

	if !checkMessageIDType(msgID) {
		pc.log.Errorf("invalid message id type %T", msgID)
		return fmt.Errorf("invalid message id type %T", msgID)
	}

	req := &seekRequest{
		doneCh: make(chan struct{}),
	}
	if cmid, ok := msgID.(*chunkMessageID); ok {
		req.msgID = cmid.firstChunkID
	} else {
		tmid := toTrackingMessageID(msgID)
		req.msgID = tmid.messageID
	}

	pc.ackGroupingTracker.flushAndClean()
	if err := pc.sendAndWait(req, req.doneCh); err != nil {
		return err
	}
	return req.err
}

func (pc *partitionConsumer) internalSeek(seek *seekRequest) {
	defer close(seek.doneCh)
	seek.err = pc.requestSeek(seek.msgID)
}
func (pc *partitionConsumer) requestSeek(msgID *messageID) error {
	if err := pc.requestSeekWithoutClear(msgID); err != nil {
		return err
	}
	// When the seek operation is successful, it indicates:
	// 1. The broker has reset the cursor and sent a request to close the consumer on the client side.
	//    Since this method is in the same goroutine as the reconnectToBroker,
	//    we can safely clear the messages in the queue (at this point, it won't contain messages after the seek).
	// 2. The startMessageID is reset to ensure accurate judgment when calling hasNext next time.
	//    Since the messages in the queue are cleared here reconnection won't reset startMessageId.
	pc.lastDequeuedMsg = nil
	pc.seekMessageID.set(toTrackingMessageID(msgID))
	pc.clearQueueAndGetNextMessage()
	pc.clearZeroQueueMessageCh()
	return nil
}

func (pc *partitionConsumer) requestSeekWithoutClear(msgID *messageID) error {
	state := pc.getConsumerState()
	if state == consumerClosing || state == consumerClosed {
		pc.log.WithField("state", state).Error("failed seek by consumer is closing or has closed")
		return nil
	}

	id := &pb.MessageIdData{}
	err := proto.Unmarshal(msgID.Serialize(), id)
	if err != nil {
		pc.log.WithError(err).Errorf("deserialize message id error: %s", err.Error())
		return err
	}

	requestID := pc.client.rpcClient.NewRequestID()
	cmdSeek := &pb.CommandSeek{
		ConsumerId: proto.Uint64(pc.consumerID),
		RequestId:  proto.Uint64(requestID),
		MessageId:  id,
	}

	_, err = pc.client.rpcClient.RequestOnCnx(context.Background(), pc._getConn(), requestID, pb.BaseCommand_SEEK, cmdSeek)
	if err != nil {
		pc.log.WithError(err).Error("Failed to reset to message id")
		return err
	}
	return nil
}

func (pc *partitionConsumer) SeekByTime(time time.Time) error {
	if state := pc.getConsumerState(); state == consumerClosing || state == consumerClosed {
		pc.log.WithField("state", pc.state).Error("Failed seekByTime by consumer is closing or has closed")
		return errors.New("failed seekByTime by consumer is closing or has closed")
	}
	req := &seekByTimeRequest{
		doneCh:      make(chan struct{}),
		publishTime: time,
	}
	pc.ackGroupingTracker.flushAndClean()
	if err := pc.sendAndWait(req, req.doneCh); err != nil {
		return err
	}
	return req.err
}

func (pc *partitionConsumer) internalSeekByTime(seek *seekByTimeRequest) {
	defer close(seek.doneCh)

	state := pc.getConsumerState()
	if state == consumerClosing || state == consumerClosed {
		pc.log.WithField("state", pc.state).Error("Failed seekByTime by consumer is closing or has closed")
		return
	}

	requestID := pc.client.rpcClient.NewRequestID()
	cmdSeek := &pb.CommandSeek{
		ConsumerId:         proto.Uint64(pc.consumerID),
		RequestId:          proto.Uint64(requestID),
		MessagePublishTime: proto.Uint64(uint64(seek.publishTime.UnixNano() / int64(time.Millisecond))),
	}

	_, err := pc.client.rpcClient.RequestOnCnx(
		context.Background(), pc._getConn(), requestID, pb.BaseCommand_SEEK, cmdSeek)
	if err != nil {
		pc.log.WithError(err).Error("Failed to reset to message publish time")
		seek.err = err
		return
	}
	pc.lastDequeuedMsg = nil
	pc.hasSoughtByTime.Store(true)
	pc.clearQueueAndGetNextMessage()
	pc.clearZeroQueueMessageCh()
}

// clearZeroQueueMessageCh discards the messages of a zero-queue consumer that wait in messageCh when
// a seek succeeds. It runs on the events loop, before the seek returns, so it cannot discard a message
// of the new position: the reconnect that grants the permit of a pending Receive again runs on the
// same loop, after the seek. A pending Receive may take a message from messageCh at the same time,
// which drainMessageCh tolerates.
func (pc *partitionConsumer) clearZeroQueueMessageCh() {
	if !pc.isZeroQueueConsumer() {
		return
	}
	drainMessageCh(pc.messageCh)
}

func (pc *partitionConsumer) internalAck(req *ackRequest) {
	defer close(req.doneCh)
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to ack by closing or closed consumer")
		return
	}
	msgID := req.msgID

	messageIDs := make([]*pb.MessageIdData, 1)
	messageIDs[0] = &pb.MessageIdData{
		LedgerId: proto.Uint64(uint64(msgID.ledgerID)),
		EntryId:  proto.Uint64(uint64(msgID.entryID)),
	}
	if pc.options.enableBatchIndexAck && msgID.tracker != nil {
		ackSet := msgID.tracker.toAckSet()
		if ackSet != nil {
			messageIDs[0].AckSet = ackSet
		}
	}

	reqID := pc.client.rpcClient.NewRequestID()
	cmdAck := &pb.CommandAck{
		ConsumerId: proto.Uint64(pc.consumerID),
		MessageId:  messageIDs,
	}

	switch req.ackType {
	case individualAck:
		cmdAck.AckType = pb.CommandAck_Individual.Enum()
	case cumulativeAck:
		cmdAck.AckType = pb.CommandAck_Cumulative.Enum()
	}

	if pc.options.ackWithResponse {
		cmdAck.RequestId = proto.Uint64(reqID)
		cnx := pc._getConn()
		pc.inflightAck.Store(&inflightAckRequest{requestID: reqID, cnx: cnx})
		// Checked after the store so a close landing in between is still
		// caught by ConnectionClosed.
		if pc.connClosedForAck(cnx) {
			pc.inflightAck.Store(nil)
			pc.log.Debug("Skip ack on a connection that closed this consumer")
			req.err = errAckConsumerClosed
			return
		}
		_, err := pc.client.rpcClient.RequestOnCnx(context.Background(), cnx, reqID, pb.BaseCommand_ACK, cmdAck)
		pc.inflightAck.Store(nil)
		if err != nil {
			pc.log.WithError(err).Error("Ack with response error")
			req.err = err
		}
		return
	}

	err := pc.client.rpcClient.RequestOnCnxNoWait(context.Background(), pc._getConn(), pb.BaseCommand_ACK, cmdAck)
	if err != nil {
		pc.log.Error("Connection was closed when request ack cmd")
		req.err = err
	}
}

func (pc *partitionConsumer) internalAckList(request *ackListRequest) {
	if request.errCh != nil {
		reqID := pc.client.rpcClient.NewRequestID()
		cnx := pc._getConn()
		pc.inflightAck.Store(&inflightAckRequest{requestID: reqID, cnx: cnx})
		if pc.connClosedForAck(cnx) {
			pc.inflightAck.Store(nil)
			pc.log.Debug("Skip ack list on a connection that closed this consumer")
			request.errCh <- errAckConsumerClosed
			return
		}
		_, err := pc.client.rpcClient.RequestOnCnx(context.Background(), cnx, reqID, pb.BaseCommand_ACK, &pb.CommandAck{
			AckType:    pb.CommandAck_Individual.Enum(),
			ConsumerId: proto.Uint64(pc.consumerID),
			MessageId:  request.msgIDs,
			RequestId:  &reqID,
		})
		pc.inflightAck.Store(nil)
		request.errCh <- err
		return
	}
	pc.client.rpcClient.RequestOnCnxNoWait(context.Background(), pc._getConn(), pb.BaseCommand_ACK, &pb.CommandAck{
		AckType:    pb.CommandAck_Individual.Enum(),
		ConsumerId: proto.Uint64(pc.consumerID),
		MessageId:  request.msgIDs,
	})
}

func (pc *partitionConsumer) MessageReceived(response *pb.CommandMessage, headersAndPayload internal.Buffer) error {
	pbMsgID := response.GetMessageId()

	reader := internal.NewMessageReader(headersAndPayload)
	brokerMetadata, err := reader.ReadBrokerMetadata()
	if err != nil {
		// todo optimize use more appropriate error codes
		pc.discardCorruptedMessage(pbMsgID, pb.CommandAck_BatchDeSerializeError)
		return err
	}
	msgMeta, err := reader.ReadMessageMetadata()
	if err != nil {
		pc.discardCorruptedMessage(pbMsgID, pb.CommandAck_ChecksumMismatch)
		return err
	}
	decryptedPayload, err := pc.decryptor.Decrypt(headersAndPayload.ReadableSlice(), pbMsgID, msgMeta)
	// error decrypting the payload
	if err != nil {
		// default crypto failure action
		cryptoFailureAction := crypto.ConsumerCryptoFailureActionFail
		if pc.options.decryption != nil {
			cryptoFailureAction = pc.options.decryption.ConsumerCryptoFailureAction
		}

		switch cryptoFailureAction {
		case crypto.ConsumerCryptoFailureActionFail:
			pc.log.Errorf("consuming message failed due to decryption err: %v", err)
			pc.NackID(newTrackingMessageID(int64(pbMsgID.GetLedgerId()), int64(pbMsgID.GetEntryId()), 0, 0, 0, nil))
			return err
		case crypto.ConsumerCryptoFailureActionDiscard:
			pc.discardCorruptedMessage(pbMsgID, pb.CommandAck_DecryptionError)
			return fmt.Errorf("discarding message on decryption error: %w", err)
		case crypto.ConsumerCryptoFailureActionConsume:
			pc.log.Warnf("consuming encrypted message due to error in decryption: %v", err)
			messages := []*message{
				{
					publishTime:  timeFromUnixTimestampMillis(msgMeta.GetPublishTime()),
					eventTime:    timeFromUnixTimestampMillis(msgMeta.GetEventTime()),
					key:          msgMeta.GetPartitionKey(),
					producerName: msgMeta.GetProducerName(),
					properties:   internal.ConvertToStringMap(msgMeta.GetProperties()),
					topic:        pc.topic,
					msgID: newMessageID(
						int64(pbMsgID.GetLedgerId()),
						int64(pbMsgID.GetEntryId()),
						pbMsgID.GetBatchIndex(),
						pc.partitionIdx,
						pbMsgID.GetBatchSize(),
					),
					payLoad:             headersAndPayload.ReadableSlice(),
					schema:              pc.options.schema,
					replicationClusters: msgMeta.GetReplicateTo(),
					replicatedFrom:      msgMeta.GetReplicatedFrom(),
					redeliveryCount:     response.GetRedeliveryCount(),
					encryptionContext:   createEncryptionContext(msgMeta),
					orderingKey:         string(msgMeta.OrderingKey),
				},
			}
			if pc.options.autoReceiverQueueSize {
				pc.client.memLimit.ForceReserveMemory(int64(messages[0].size()))
				pc.incomingMessages.Inc()
				pc.markScaleIfNeed()
			}

			pc.enqueueMessages(messages)
			return nil
		}
	}

	isChunkedMsg := false
	if msgMeta.GetNumChunksFromMsg() > 1 {
		isChunkedMsg = true
	}

	processedPayloadBuffer := internal.NewBufferWrapper(decryptedPayload)
	if isChunkedMsg {
		processedPayloadBuffer = pc.processMessageChunk(processedPayloadBuffer, msgMeta, pbMsgID)
		if processedPayloadBuffer == nil {
			return nil
		}
	}

	var uncompressedHeadersAndPayload internal.Buffer
	// decryption is success, decompress the payload, but only if payload is not empty
	if n := msgMeta.UncompressedSize; n != nil && *n > 0 {
		uncompressedHeadersAndPayload, err = pc.Decompress(msgMeta, processedPayloadBuffer)
		if err != nil {
			pc.discardCorruptedMessage(pbMsgID, pb.CommandAck_DecompressionError)
			return err
		}

		// Reset the reader on the uncompressed buffer
		reader.ResetBuffer(uncompressedHeadersAndPayload)
	} else {
		// Reset the reader on the decrypted buffer when no decompression
		// is needed. Producers that send encrypted, uncompressed messages
		// without UncompressedSize (e.g. the C++ client with
		// CompressionNone) would otherwise leave the reader positioned
		// over the ciphertext in the original wire buffer.
		reader.ResetBuffer(processedPayloadBuffer)
	}

	numMsgs := 1
	if msgMeta.NumMessagesInBatch != nil {
		numMsgs = int(msgMeta.GetNumMessagesInBatch())
	}

	var ackSet *bitset.BitSet
	if response.GetAckSet() != nil {
		ackSetFromResponse := response.GetAckSet()
		buf := make([]uint64, len(ackSetFromResponse))
		for i := 0; i < len(buf); i++ {
			buf[i] = uint64(ackSetFromResponse[i])
		}
		ackSet = bitset.From(buf)
	}

	messages := make([]*message, 0)
	var ackTracker *ackTracker
	// are there multiple messages in this batch?
	if numMsgs > 1 {
		ackTracker = newAckTracker(uint(numMsgs), ackSet)
	}

	pc.metrics.MessagesReceived.Add(float64(numMsgs))

	var skippedMessages int32
	for i := 0; i < numMsgs; i++ {
		smm, payload, err := reader.ReadMessage()
		isNullValue := msgMeta.GetNullValue() || (smm != nil && smm.GetNullValue())
		if err != nil {
			// A null-value (tombstone) message has no payload bytes on the wire, so
			// the non-batched reader returns ErrEOM. Accept it instead of discarding
			// it as corrupted, matching the Java client's behavior for compaction
			// tombstones.
			if isNullValue && err == internal.ErrEOM {
				payload = nil
				// Explicit reset to make tombstone-acceptance
				// intent unambiguous.
				err = nil //nolint:ineffassign
			} else {
				pc.discardCorruptedMessage(pbMsgID, pb.CommandAck_BatchDeSerializeError)
				return err
			}
		} else if payload == nil && !isNullValue {
			pc.discardCorruptedMessage(pbMsgID, pb.CommandAck_BatchDeSerializeError)
			return err
		}
		if isNullValue {
			payload = nil
		}
		if ackSet != nil && !ackSet.Test(uint(i)) {
			pc.log.Debugf("Ignoring message from %vth message, which has been acknowledged", i)
			skippedMessages++
			continue
		}

		pc.metrics.BytesReceived.Add(float64(len(payload)))

		trackingMsgID := newTrackingMessageID(
			int64(pbMsgID.GetLedgerId()),
			int64(pbMsgID.GetEntryId()),
			int32(i),
			pc.partitionIdx,
			int32(numMsgs),
			ackTracker)
		// set the consumer so we know how to ack the message id
		trackingMsgID.consumer = pc

		if pc.messageShouldBeDiscarded(trackingMsgID) {
			pc.AckID(trackingMsgID)
			skippedMessages++
			continue
		}

		var msgID MessageID
		if isChunkedMsg {
			ctx := pc.chunkedMsgCtxMap.get(msgMeta.GetUuid())
			if ctx == nil {
				// chunkedMsgCtxMap has closed because of consumer closed
				pc.log.Warnf("get chunkedMsgCtx for chunk with uuid %s failed because consumer has closed",
					msgMeta.Uuid)
				return nil
			}
			cmid := newChunkMessageID(ctx.firstChunkID(), ctx.lastChunkID())
			// set the consumer so we know how to ack the message id
			cmid.consumer = pc
			// clean chunkedMsgCtxMap
			pc.chunkedMsgCtxMap.remove(msgMeta.GetUuid())
			pc.unAckChunksTracker.add(cmid, ctx.chunkedMsgIDs)
			msgID = cmid
		} else {
			msgID = trackingMsgID
		}

		if pc.ackGroupingTracker.isDuplicate(msgID) {
			skippedMessages++
			continue
		}

		var messageIndex *uint64
		var brokerPublishTime *time.Time
		if brokerMetadata != nil {
			if brokerMetadata.Index != nil {
				aux := brokerMetadata.GetIndex() - uint64(numMsgs) + uint64(i) + 1
				messageIndex = &aux
			}
			if brokerMetadata.BrokerTimestamp != nil {
				aux := timeFromUnixTimestampMillis(*brokerMetadata.BrokerTimestamp)
				brokerPublishTime = &aux
			}
		}

		var msg *message
		if smm != nil {
			msg = &message{
				publishTime:         timeFromUnixTimestampMillis(msgMeta.GetPublishTime()),
				eventTime:           timeFromUnixTimestampMillis(smm.GetEventTime()),
				key:                 smm.GetPartitionKey(),
				producerName:        msgMeta.GetProducerName(),
				properties:          internal.ConvertToStringMap(smm.GetProperties()),
				topic:               pc.topic,
				msgID:               msgID,
				payLoad:             payload,
				schema:              pc.options.schema,
				replicationClusters: msgMeta.GetReplicateTo(),
				replicatedFrom:      msgMeta.GetReplicatedFrom(),
				redeliveryCount:     response.GetRedeliveryCount(),
				schemaVersion:       msgMeta.GetSchemaVersion(),
				schemaInfoCache:     pc.schemaInfoCache,
				orderingKey:         string(smm.OrderingKey),
				index:               messageIndex,
				brokerPublishTime:   brokerPublishTime,
				conn:                pc._getConn(),
				isNullValue:         isNullValue,
			}
		} else {
			msg = &message{
				publishTime:         timeFromUnixTimestampMillis(msgMeta.GetPublishTime()),
				eventTime:           timeFromUnixTimestampMillis(msgMeta.GetEventTime()),
				key:                 msgMeta.GetPartitionKey(),
				producerName:        msgMeta.GetProducerName(),
				properties:          internal.ConvertToStringMap(msgMeta.GetProperties()),
				topic:               pc.topic,
				msgID:               msgID,
				payLoad:             payload,
				schema:              pc.options.schema,
				replicationClusters: msgMeta.GetReplicateTo(),
				replicatedFrom:      msgMeta.GetReplicatedFrom(),
				redeliveryCount:     response.GetRedeliveryCount(),
				schemaVersion:       msgMeta.GetSchemaVersion(),
				schemaInfoCache:     pc.schemaInfoCache,
				orderingKey:         string(msgMeta.GetOrderingKey()),
				index:               messageIndex,
				brokerPublishTime:   brokerPublishTime,
				conn:                pc._getConn(),
				isNullValue:         isNullValue,
			}
		}

		pc.options.interceptors.BeforeConsume(ConsumerMessage{
			Consumer: pc.parentConsumer,
			Message:  msg,
		})
		messages = append(messages, msg)
		if pc.options.autoReceiverQueueSize {
			pc.client.memLimit.ForceReserveMemory(int64(msg.size()))
			pc.incomingMessages.Add(int32(1))
			pc.markScaleIfNeed()
		}
	}

	if skippedMessages > 0 {
		pc.availablePermits.add(skippedMessages)
	}

	if len(messages) == 0 {
		pc.log.Warnf("receive %d messages , all filtered", numMsgs)
		return nil
	}

	// send messages to the dispatcher
	pc.enqueueMessages(messages)
	return nil
}

// enqueueMessages hands the messages to the dispatcher. When the consumer has closed, nothing will
// ever consume them, so their reserved memory is released here instead.
func (pc *partitionConsumer) enqueueMessages(messages []*message) {
	// Count the messages as pre-fetched only now that they are queued. Every path that drops them
	// without dispatching calls releasePrefetched, which subtracts them.
	for _, m := range messages {
		pc.metrics.PrefetchedMessages.Inc()
		pc.metrics.PrefetchedBytes.Add(float64(len(m.payLoad)))
	}
	pc.queueMu.RLock()
	defer pc.queueMu.RUnlock()
	if pc.queueClosed {
		pc.releasePrefetched(messages)
		pc.releaseMessages(messages)
		return
	}
	select {
	case pc.queueCh <- messages:
	case <-pc.closeCh:
		pc.releasePrefetched(messages)
		pc.releaseMessages(messages)
	}
}

func (pc *partitionConsumer) processMessageChunk(compressedPayload internal.Buffer,
	msgMeta *pb.MessageMetadata,
	pbMsgID *pb.MessageIdData) internal.Buffer {
	uuid := msgMeta.GetUuid()
	numChunks := msgMeta.GetNumChunksFromMsg()
	totalChunksSize := int(msgMeta.GetTotalChunkMsgSize())
	chunkID := msgMeta.GetChunkId()
	msgID := &messageID{
		ledgerID:     int64(pbMsgID.GetLedgerId()),
		entryID:      int64(pbMsgID.GetEntryId()),
		batchIdx:     -1,
		partitionIdx: pc.partitionIdx,
	}

	if msgMeta.GetChunkId() != msgMeta.GetNumChunksFromMsg()-1 {
		pc.availablePermits.inc()
	}
	if chunkID == 0 {
		// Handle ack hole case when receive duplicated chunks.
		// There are two situation that receives chunks with the same sequence ID and chunk ID.
		// Situation 1 - Message redeliver:
		// For example:
		//     Chunk-1 sequence ID: 0, chunk ID: 0, msgID: 1:1
		//     Chunk-2 sequence ID: 0, chunk ID: 1, msgID: 1:2
		//     Chunk-3 sequence ID: 0, chunk ID: 0, msgID: 1:1
		//     Chunk-4 sequence ID: 0, chunk ID: 1, msgID: 1:2
		//     Chunk-5 sequence ID: 0, chunk ID: 2, msgID: 1:3
		// In this case, chunk-3 and chunk-4 have the same msgID with chunk-1 and chunk-2.
		// This may be caused by message redeliver, we can't ack any chunk in this case here.
		// Situation 2 - Corrupted chunk message
		// For example:
		//     Chunk-1 sequence ID: 0, chunk ID: 0, msgID: 1:1
		//     Chunk-2 sequence ID: 0, chunk ID: 1, msgID: 1:2
		//     Chunk-3 sequence ID: 0, chunk ID: 0, msgID: 1:3
		//     Chunk-4 sequence ID: 0, chunk ID: 1, msgID: 1:4
		//     Chunk-5 sequence ID: 0, chunk ID: 2, msgID: 1:5
		// In this case, all the chunks with different msgIDs and are persistent in the topic.
		// But Chunk-1 and Chunk-2 belong to a corrupted chunk message that must be skipped since
		// they will not be delivered to end users. So we should ack them here to avoid ack hole.
		ctx := pc.chunkedMsgCtxMap.get(uuid)
		if ctx != nil {
			isCorruptedChunkMessageDetected := true
			for _, previousChunkMsgID := range ctx.chunkedMsgIDs {
				if previousChunkMsgID == nil {
					continue
				}
				if previousChunkMsgID.equal(msgID) {
					isCorruptedChunkMessageDetected = false
					break
				}
			}
			if isCorruptedChunkMessageDetected {
				ctx.discard(pc)
			}
			// The first chunk of a new chunked-message received
			// before receiving other chunks of previous chunked-message
			// so, remove previous chunked-message from map and release buffer
			pc.log.Warnf(fmt.Sprintf(
				"[%s] [%s] Receive a duplicated chunk id=0 message with messageId [%s], sequenceId [%d], "+
					"uuid [%s]. Remove previous chunk context with lastChunkedMsgID [%d]",
				pc.name,
				pc.options.subscription,
				msgID.String(),
				msgMeta.GetSequenceId(),
				msgMeta.GetUuid(),
				ctx.lastChunkedMsgID,
			))
			ctx.chunkedMsgBuffer.Clear()
			pc.chunkedMsgCtxMap.remove(uuid)
		}
		pc.chunkedMsgCtxMap.addIfAbsent(uuid,
			numChunks,
			totalChunksSize,
		)
	}

	// discard message if chunk is out-of-order
	ctx := pc.chunkedMsgCtxMap.get(uuid)
	if ctx == nil || ctx.chunkedMsgBuffer == nil || chunkID != ctx.lastChunkedMsgID+1 {
		// Filter and ack duplicated chunks instead of discard ctx.
		// For example:
		//     Chunk-1 sequence ID: 0, chunk ID: 0, msgID: 1:1
		//     Chunk-2 sequence ID: 0, chunk ID: 1, msgID: 1:2
		//     Chunk-3 sequence ID: 0, chunk ID: 2, msgID: 1:3
		//     Chunk-4 sequence ID: 0, chunk ID: 1, msgID: 1:4
		//     Chunk-5 sequence ID: 0, chunk ID: 2, msgID: 1:5
		//     Chunk-6 sequence ID: 0, chunk ID: 3, msgID: 1:6
		// We should filter and ack chunk-4 and chunk-5.
		if ctx != nil && chunkID <= ctx.lastChunkedMsgID {
			pc.log.Warnf(fmt.Sprintf(
				"[%s] [%s] Receive a duplicated chunk message with messageId [%s], "+
					"last-chunk-Id [%d], chunkId [%d], sequenceId [%d], uuid [%s]",
				pc.name,
				pc.options.subscription,
				msgID.String(),
				ctx.lastChunkedMsgID,
				chunkID,
				msgMeta.GetSequenceId(),
				msgMeta.GetUuid(),
			))
			// Just like the above logic of receiving the first chunk again.
			// We only ack this chunk in the message duplication case.
			isCorruptedChunkMessageDetected := true
			for _, previousChunkMsgID := range ctx.chunkedMsgIDs {
				if previousChunkMsgID == nil {
					continue
				}
				if previousChunkMsgID.equal(msgID) {
					isCorruptedChunkMessageDetected = false
					break
				}
			}
			if isCorruptedChunkMessageDetected {
				pc.AckID(toTrackingMessageID(msgID))
			}
			return nil
		}
		// Chunked messages rely on TCP to ensure that chunk IDs are strictly increasing within a partition.
		// If the current chunk ID is greater than ctx.lastChunkedMsgID + 1,
		// it indicates that the current chunk is corrupted and may require resource cleanup.
		lastChunkedMsgID := -1
		totalChunks := -1
		if ctx != nil {
			lastChunkedMsgID = int(ctx.lastChunkedMsgID)
			totalChunks = int(ctx.totalChunks)
		}
		pc.log.Warnf(fmt.Sprintf(
			"[%s] [%s] Received unexpected chunk messageId [%s], last-chunk-id [%d], "+
				"chunkId = [%d], total-chunks [%d], sequenceId [%d], uuid [%s]",
			pc.Topic(),
			pc.options.subscription,
			msgID.String(),
			lastChunkedMsgID,
			chunkID,
			totalChunks,
			msgMeta.GetSequenceId(),
			msgMeta.GetUuid()),
		)
		if ctx != nil {
			ctx.chunkedMsgBuffer.Clear()
			pc.chunkedMsgCtxMap.remove(uuid)
		}
		// Consider a scenario where MaxPendingChunkedMessage is set to 1,
		// and we have two messages (A and B), each consisting of three chunks:
		// A chunks are Chunk-1, Chunk-2, Chunk-6 and B chunks are Chunk-3, Chunk-4, Chunk-5
		// The consumer receives them in the following order:
		//     Chunk-1 sequence ID: 0, chunk ID: 0, msgID: 1:1
		//     Chunk-2 sequence ID: 0, chunk ID: 1, msgID: 1:2
		//     since MaxPendingChunkedMessage is 1, the context for A is removed
		//     Chunk-3 sequence ID: 1, chunk ID: 0, msgID: 1:3
		//     Chunk-4 sequence ID: 1, chunk ID: 1, msgID: 1:4
		//     Chunk-5 sequence ID: 1, chunk ID: 2, msgID: 1:5
		//     Chunk-6 sequence ID: 0, chunk ID: 2, msgID: 1:6
		// If we acknowledge Chunk-6 here, message A would be lost.
		// This is unexpected, as the user would expect A to be successfully consumed after redelivery.
		// So the correct logic should be:
		// If AutoAckIncompleteChunk is true, then acknowledge the message.
		// Otherwise, do nothing so that the message can be redelivered in the future.
		if pc.options.autoAckIncompleteChunk {
			pc.AckID(toTrackingMessageID(msgID))
		}
		return nil
	}

	// The chunk ID meets the expected value,
	// so we add the current chunk to the corresponding chunkedMsgCtx.
	ctx.append(chunkID, msgID, compressedPayload)

	if msgMeta.GetChunkId() != msgMeta.GetNumChunksFromMsg()-1 {
		return nil
	}

	return ctx.chunkedMsgBuffer
}

func (pc *partitionConsumer) messageShouldBeDiscarded(msgID *trackingMessageID) bool {
	if pc.startMessageID.get() == nil {
		return false
	}

	// if we start at latest message, we should never discard
	if pc.startMessageID.get().equal(latestMessageID) {
		return false
	}

	if pc.options.startMessageIDInclusive {
		return pc.startMessageID.get().greater(msgID.messageID)
	}

	// Non inclusive
	return pc.startMessageID.get().greaterEqual(msgID.messageID)
}

// create EncryptionContext from message metadata
// this will be used to decrypt the message payload outside of this client
// it is the responsibility of end user to decrypt the payload
// It will be used only when  crypto failure action is set to consume i.e crypto.ConsumerCryptoFailureActionConsume
func createEncryptionContext(msgMeta *pb.MessageMetadata) *EncryptionContext {
	encCtx := EncryptionContext{
		Algorithm:        msgMeta.GetEncryptionAlgo(),
		Param:            msgMeta.GetEncryptionParam(),
		UncompressedSize: int(msgMeta.GetUncompressedSize()),
		BatchSize:        int(msgMeta.GetNumMessagesInBatch()),
	}

	if msgMeta.Compression != nil {
		encCtx.CompressionType = CompressionType(*msgMeta.Compression)
	}

	keyMap := map[string]EncryptionKey{}
	for _, k := range msgMeta.GetEncryptionKeys() {
		metaMap := map[string]string{}
		for _, m := range k.GetMetadata() {
			metaMap[*m.Key] = *m.Value
		}

		keyMap[*k.Key] = EncryptionKey{
			KeyValue: k.GetValue(),
			Metadata: metaMap,
		}
	}

	encCtx.Keys = keyMap
	return &encCtx
}

func (pc *partitionConsumer) markConnClosedForAck(cnx internal.Connection) {
	pc.closedAckConnsMu.Lock()
	defer pc.closedAckConnsMu.Unlock()
	if pc.closedAckConns == nil {
		pc.closedAckConns = make(map[internal.Connection]struct{})
	}
	pc.closedAckConns[cnx] = struct{}{}
}

func (pc *partitionConsumer) connClosedForAck(cnx internal.Connection) bool {
	pc.closedAckConnsMu.Lock()
	defer pc.closedAckConnsMu.Unlock()
	_, ok := pc.closedAckConns[cnx]
	return ok
}

// takeClosedAckConns removes and returns every close marker. grabConn takes
// them before registering the handler of a new subscription: the pool may hand
// back the connection the broker closed the consumer on (CLOSE_CONSUMER keeps
// the connection open), and a close of the new subscription can only be
// delivered once its handler exists, so nothing valid is dropped.
func (pc *partitionConsumer) takeClosedAckConns() []internal.Connection {
	pc.closedAckConnsMu.Lock()
	defer pc.closedAckConnsMu.Unlock()
	conns := make([]internal.Connection, 0, len(pc.closedAckConns))
	for c := range pc.closedAckConns {
		conns = append(conns, c)
	}
	pc.closedAckConns = nil
	return conns
}

// restoreClosedAckConns puts back the markers taken by takeClosedAckConns
// when the reconnect that took them fails, so acks queued behind it still
// fail fast.
func (pc *partitionConsumer) restoreClosedAckConns(conns []internal.Connection) {
	if len(conns) == 0 {
		return
	}
	pc.closedAckConnsMu.Lock()
	defer pc.closedAckConnsMu.Unlock()
	if pc.closedAckConns == nil {
		pc.closedAckConns = make(map[internal.Connection]struct{}, len(conns))
	}
	for _, c := range conns {
		pc.closedAckConns[c] = struct{}{}
	}
}

func (pc *partitionConsumer) ConnectionClosed(cnx internal.Connection, closeConsumer *pb.CommandCloseConsumer) {
	// The broker permit window belongs to the connection that is going away.
	// Suppress permit additions and FLOW until the next connection grants a
	// fresh window (see initializeAvailablePermits).
	pc.invalidateAvailablePermits()

	// Trigger reconnection in the consumer goroutine
	pc.log.Debug("connection closed and send to connectClosedCh")
	pc.reconnectCount.Inc()

	var assignedBrokerURL string
	if closeConsumer != nil {
		assignedBrokerURL = pc.client.selectServiceURL(
			closeConsumer.GetAssignedBrokerServiceUrl(), closeConsumer.GetAssignedBrokerServiceUrlTls())
	}

	// The broker does not always answer in-flight acks when it closes the
	// consumer, so fail the wait instead of waiting for the timeout. The
	// marker is set before cancelling/signalling the reconnect: grabConn takes
	// the markers, so one landing after that would outlive the re-subscribe.
	if closeConsumer != nil {
		pc.markConnClosedForAck(cnx)
		if ack := pc.inflightAck.Load(); ack != nil && ack.cnx == cnx {
			cnx.CloseRequest(ack.requestID, errAckConsumerClosed)
		}
	}

	// If a CommandSubscribe RPC is currently in flight on this connection (for example,
	// the broker sent CommandTopicMigrated + CommandCloseConsumer instead of a
	// CommandSubscribe response), cancel its context immediately so grabConn does not
	// stall until OperationTimeout. Ignore closes from stale connections.
	if closeConsumer != nil {
		switch pc.connectCanceler.cancelInFlight(cnx, &brokerClosedDuringConnectError{
			assignedBroker: newAssignedBrokerTarget(assignedBrokerURL, cnx),
		}) {
		case connectCancelMatched, connectCancelOtherConn:
			return
		}
	}

	if cur := pc.loadConn(); cnx != nil && cur != nil && cur != cnx {
		return
	}

	enqueueConnectionClosed(pc.connectClosedCh, &connectionClosed{
		cnx:               cnx,
		assignedBrokerURL: assignedBrokerURL,
	}, pc.loadConn)
}

func (pc *partitionConsumer) SetRedirectedClusterURI(redirectedClusterURI string) {
	uri := redirectedClusterURI
	pc.redirectedClusterURI.Store(&uri)
}

func (pc *partitionConsumer) getRedirectedClusterURI() string {
	if uri := pc.redirectedClusterURI.Load(); uri != nil {
		return *uri
	}
	return ""
}

func (pc *partitionConsumer) pause() {
	pc.paused.Store(true)
}

func (pc *partitionConsumer) resume() {
	if pc.paused.CompareAndSwap(true, false) {
		pc.availablePermits.flush()
	}
}

// enqueueFlowLocked queues a FLOW grant for the current permit window. The
// grant is sent by flowSender outside permitMu, so a stalled connection enqueue
// can never block permit accounting or the shared connection reader.
// Callers must hold permitMu.
func (pc *partitionConsumer) enqueueFlowLocked(permits uint32) {
	if permits == 0 {
		return
	}

	var conn internal.Connection
	if c := pc.conn.Load(); c != nil {
		conn = *c
	}
	grant := permitGrant{permits: permits, gen: pc.connectGen.Load(), conn: conn}

	pc.flowQueueMu.Lock()
	pc.flowQueue = append(pc.flowQueue, grant)
	pc.flowQueueMu.Unlock()

	// Non-blocking: a wake signal that is already pending will drain the queue.
	select {
	case pc.flowWakeCh <- struct{}{}:
	default:
	}
}

// flowSender drains queued FLOW grants outside permitMu, in FIFO order.
func (pc *partitionConsumer) flowSender() {
	for {
		select {
		case <-pc.closeCh:
			return
		case <-pc.flowWakeCh:
		}
		pc.drainFlowQueue()
	}
}

// drainFlowQueue sends every queued grant. It is called by flowSender and
// directly by tests that do not run the sender goroutine.
func (pc *partitionConsumer) drainFlowQueue() {
	for {
		grant, ok := pc.dequeueFlow()
		if !ok {
			return
		}

		pc.flowSendMu.Lock()
		// grabConn invalidates the permit window under flowSendMu before it
		// replaces the connection. A grant that is current here therefore
		// cannot follow the new SUBSCRIBE on a reused pooled connection, and a
		// superseded grant is dropped.
		if grant.gen == pc.connectGen.Load() {
			pc.sendFlow(grant)
		}
		pc.flowSendMu.Unlock()
	}
}

func (pc *partitionConsumer) dequeueFlow() (permitGrant, bool) {
	pc.flowQueueMu.Lock()
	defer pc.flowQueueMu.Unlock()
	if len(pc.flowQueue) == 0 {
		return permitGrant{}, false
	}
	grant := pc.flowQueue[0]
	pc.flowQueue[0] = permitGrant{}
	pc.flowQueue = pc.flowQueue[1:]
	return grant, true
}

// sendFlow enqueues a FLOW command for the permit window captured in the grant.
// It must be called with flowSendMu held; the caller owns the blocking enqueue,
// never the connection reader.
func (pc *partitionConsumer) sendFlow(grant permitGrant) {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		// Queued grants routinely drain while Close() is in progress; the
		// broker no longer needs them.
		pc.log.WithField("state", state).Debug("Dropping permits for closing or closed consumer")
		return
	}
	if grant.permits == 0 || grant.conn == nil {
		return
	}

	cmdFlow := &pb.CommandFlow{
		ConsumerId:     proto.Uint64(pc.consumerID),
		MessagePermits: proto.Uint32(grant.permits),
	}
	// Use the consumer context so a FLOW enqueue stuck behind a full outgoing
	// queue is released when the consumer closes instead of pinning the flow
	// sender (and, through flowSendMu, the reconnect waiting on it).
	if err := pc.client.rpcClient.RequestOnCnxNoWait(pc.flowContext(), grant.conn,
		pb.BaseCommand_FLOW, cmdFlow); err != nil {
		pc.log.WithError(err).Error("unable to send permits")
	}
}

// flowContext returns the context FLOW sends are issued under. Tests build
// consumers without one.
func (pc *partitionConsumer) flowContext() context.Context {
	if pc.ctx != nil {
		return pc.ctx
	}
	return context.Background()
}

// dispatcher manages the internal message queue channel
// and manages the flow control
func (pc *partitionConsumer) dispatcher() {
	defer func() {
		pc.log.Debug("exiting dispatch loop")
	}()
	var messages []*message
	for {
		var queueCh chan []*message
		var messageCh chan ConsumerMessage
		var nextMessage ConsumerMessage
		var nextMessageSize int
		var sendToDlq bool

		// are there more messages to send?
		if len(messages) > 0 {
			nextMessage = ConsumerMessage{
				Consumer: pc.parentConsumer,
				Message:  messages[0],
			}
			nextMessageSize = messages[0].size()

			if !pc.isSeeking.Load() {
				if pc.dlq.shouldSendToDlq(&nextMessage) {
					// pass the message to the DLQ router
					// we need to create a new ConsumerMessage and add dlq related metadata properties
					properties := make(map[string]string)
					properties[SysPropertyRealTopic] = messages[0].Topic()
					// the legacy key is still written for older readers; see SysPropertyOriginMessageID
					properties[SysPropertyOriginMessageID] = messages[0].msgID.String()
					properties[PropertyOriginMessageID] = messages[0].msgID.String()
					for key, value := range messages[0].properties {
						properties[key] = value
					}
					nextMessage = ConsumerMessage{
						Consumer: pc.parentConsumer,
						// Copy msgID so that dlq/rlq router can ack this msg after successfully sent to new topic
						Message: &message{
							payLoad:     messages[0].Payload(),
							key:         messages[0].Key(),
							orderingKey: messages[0].OrderingKey(),
							properties:  properties,
							eventTime:   messages[0].EventTime(),
							msgID:       messages[0].msgID,
						},
					}
					sendToDlq = true
					messageCh = pc.dlq.Chan()
				} else {
					// pass the message to application channel
					messageCh = pc.messageCh
				}
			} else {
				pc.log.Debug("skip dispatching messages when seeking")
			}
		} else {
			queueCh = pc.queueCh
		}

		select {
		case <-pc.closeCh:
			pc.releasePrefetched(messages)
			pc.releaseMessages(messages)
			return

		case gen, ok := <-pc.connectedCh:
			if !ok {
				return
			}
			pc.log.Debug("dispatcher received connection event")

			pc.releasePrefetched(messages)
			// the local batch is dropped, so release what was reserved for it in MessageReceived
			pc.releaseMessages(messages)
			messages = nil
			pc.initializeAvailablePermits(gen)

		case seeking, ok := <-pc.dispatcherSeekingControlCh:
			if !ok {
				return
			}
			pc.log.Debugf("received dispatcherSeekingControlCh, set isSeeking to %v", seeking)
			pc.isSeeking.Store(seeking)

		case msgs, ok := <-queueCh:
			if !ok {
				return
			}

			messages = msgs

		// if the messageCh is nil or the messageCh is full this will not be selected
		case messageCh <- nextMessage:
			// count the message only once it is handed to the DLQ router,
			// a message dropped before that is redelivered and counted again
			if sendToDlq {
				pc.metrics.DlqCounter.Inc()
			}
			pc.releasePrefetched(messages[:1])
			// allow this message to be garbage collected
			messages[0] = nil
			messages = messages[1:]

			// for the zeroQueueConsumer, the permits controlled by itself
			if pc.options.receiverQueueSize > 0 {
				pc.availablePermits.inc()
			}

			if pc.options.autoReceiverQueueSize {
				pc.incomingMessages.Dec()
				pc.client.memLimit.ReleaseMemory(int64(nextMessageSize))
				pc.expectMoreIncomingMessages()
			}

		case clearQueueCb := <-pc.clearQueueCh:
			// drain the message queue on any new connection by sending a
			// special nil message to the channel so we know when to stop dropping messages
			var nextMessageInQueue *trackingMessageID
			go func() {
				pc.queueCh <- nil
			}()

			for m := range pc.queueCh {
				// the queue has been drained
				if m == nil {
					break
				} else if nextMessageInQueue == nil {
					nextMessageInQueue = toTrackingMessageID(m[0].msgID)
				}
				pc.releasePrefetched(m)
				if pc.options.autoReceiverQueueSize {
					pc.incomingMessages.Sub(int32(len(m)))
				}
			}

			pc.releasePrefetched(messages)
			messages = nil

			clearQueueCb(nextMessageInQueue)
		}
	}
}

const (
	individualAck = iota
	cumulativeAck
)

type ackRequest struct {
	doneCh  chan struct{}
	msgID   trackingMessageID
	ackType int
	err     error
}

type ackListRequest struct {
	errCh  chan error
	msgIDs []*pb.MessageIdData
}

type ackWithTxnRequest struct {
	doneCh      chan struct{}
	msgID       trackingMessageID
	Transaction *transaction
	ackType     int
	err         error
}

type unsubscribeRequest struct {
	doneCh       chan struct{}
	force        bool
	err          error
	unsubscribed bool
}

type closeRequest struct {
	doneCh       chan struct{}
	unsubscribed bool
}

type redeliveryRequest struct {
	msgIDs []messageID
}

type getLastMsgIDRequest struct {
	doneCh             chan struct{}
	msgID              *trackingMessageID
	markDeletePosition *trackingMessageID
	err                error
}

type getLastMsgIDResult struct {
	msgID              *trackingMessageID
	markDeletePosition *trackingMessageID
}

type seekRequest struct {
	doneCh chan struct{}
	msgID  *messageID
	err    error
}

type seekByTimeRequest struct {
	doneCh      chan struct{}
	publishTime time.Time
	err         error
}

func (pc *partitionConsumer) runEventsLoop() {
	defer close(pc.eventsLoopDone)
	defer func() {
		pc.log.Debug("exiting events loop")
	}()
	pc.log.Debug("get into runEventsLoop")

	for {
		select {
		case <-pc.closeCh:
			pc.log.Info("close consumer, exit reconnect")
			return
		case connectionClosed := <-pc.connectClosedCh:
			pc.log.Debug("runEventsLoop will reconnect")
			pc.reconnectToBroker(connectionClosed)
		case event := <-pc.eventsCh:
			switch v := event.(type) {
			case *ackRequest:
				pc.internalAck(v)
			case *ackWithTxnRequest:
				pc.internalAckWithTxn(v)
			case *ackListRequest:
				pc.internalAckList(v)
			case *redeliveryRequest:
				pc.internalRedeliver(v)
			case *unsubscribeRequest:
				pc.internalUnsubscribe(v)
			case *getLastMsgIDRequest:
				pc.internalGetLastMessageID(v)
			case *seekRequest:
				pc.internalSeek(v)
			case *seekByTimeRequest:
				pc.internalSeekByTime(v)
			case *closeRequest:
				pc.internalClose(v)
				return
			}
		}
	}
}

func (pc *partitionConsumer) internalClose(req *closeRequest) {
	defer close(req.doneCh)
	// The buffered messages are released after closeCh is closed: receivers blocked in enqueueMessages
	// hold queueMu until closeCh is closed.
	defer pc.releaseBufferedMessages()
	// The events loop returns right after this function, so closeCh must be closed on every path:
	// requests waiting on closeCh rely on it to learn that the loop has exited.
	defer close(pc.closeCh)
	if req.unsubscribed {
		pc.closeCompressionProviders()
		return
	}

	state := pc.getConsumerState()
	if state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Consumer is closing or has closed")
		if pc.nackTracker != nil {
			pc.nackTracker.Close()
		}
		return
	}

	if state != consumerReady {
		// this might be redundant but to ensure nack tracker is closed
		if pc.nackTracker != nil {
			pc.nackTracker.Close()
		}
		return
	}

	pc.setConsumerState(consumerClosing)
	pc.log.Infof("Closing consumer=%d", pc.consumerID)

	requestID := pc.client.rpcClient.NewRequestID()
	cmdClose := &pb.CommandCloseConsumer{
		ConsumerId: proto.Uint64(pc.consumerID),
		RequestId:  proto.Uint64(requestID),
	}
	_, err := pc.client.rpcClient.RequestOnCnx(
		context.Background(), pc._getConn(), requestID, pb.BaseCommand_CLOSE_CONSUMER, cmdClose)
	if err != nil {
		pc.log.WithError(err).Warn("Failed to close consumer")
	} else {
		pc.log.Info("Closed consumer")
	}

	pc.closeCompressionProviders()

	pc.setConsumerState(consumerClosed)
	pc._getConn().DeleteConsumeHandler(pc.consumerID)
	if pc.nackTracker != nil {
		pc.nackTracker.Close()
	}
}

// releaseBufferedMessages releases the memory reserved for the messages that are still in queueCh
// when the consumer closes. They are never handed to the application, so the dispatcher never releases them.
func (pc *partitionConsumer) releaseBufferedMessages() {
	// Wait for the receivers that are enqueuing and make later ones release their own batch.
	pc.queueMu.Lock()
	defer pc.queueMu.Unlock()
	pc.queueClosed = true
	sawClearQueueMarker := false
	for {
		select {
		case msgs := <-pc.queueCh:
			if msgs == nil {
				// the marker of an in-progress clearQueueCh drain: put it back below so that drain can finish
				sawClearQueueMarker = true
				continue
			}
			pc.releasePrefetched(msgs)
			pc.releaseMessages(msgs)
		default:
			if sawClearQueueMarker {
				pc.queueCh <- nil
			}
			return
		}
	}
}

// releasePrefetched removes messages that left the pre-fetch queue from the pre-fetch gauges. It must only
// be called for messages that went through enqueueMessages, which is where they are added.
func (pc *partitionConsumer) releasePrefetched(messages []*message) {
	for _, m := range messages {
		pc.metrics.PrefetchedMessages.Dec()
		pc.metrics.PrefetchedBytes.Sub(float64(len(m.payLoad)))
	}
}

// releaseMessages releases the memory reserved for messages that were dropped without being dispatched.
func (pc *partitionConsumer) releaseMessages(messages []*message) {
	if !pc.options.autoReceiverQueueSize {
		return
	}
	pc.incomingMessages.Sub(int32(len(messages)))
	for _, m := range messages {
		pc.client.memLimit.ReleaseMemory(int64(m.size()))
	}
}

func (pc *partitionConsumer) closeCompressionProviders() {
	pc.compressionProviders.Range(func(_, v interface{}) bool {
		if provider, ok := v.(compression.Provider); ok {
			provider.Close()
		} else {
			err := fmt.Errorf("unexpected compression provider type: %T", v)
			pc.log.WithError(err).Warn("Failed to close compression provider")
		}
		return true
	})
}

func (pc *partitionConsumer) reconnectToBroker(connectionClosed *connectionClosed) {
	if connectionClosed != nil && connectionClosed.cnx != nil {
		if cur := pc.loadConn(); cur != nil && cur != connectionClosed.cnx {
			pc.log.Debug("Ignoring stale connectionClosed event for superseded connection")
			return
		}
	}

	if pc.isSeeking.CompareAndSwap(true, false) {
		pc.log.Debug("seek operation triggers reconnection, and reset isSeeking")
	}
	var (
		maxRetry int
	)

	if pc.options.maxReconnectToBroker == nil {
		maxRetry = -1
	} else {
		maxRetry = int(*pc.options.maxReconnectToBroker)
	}
	bo := pc.backoffPolicyFunc()

	var assignedBroker assignedBrokerTarget
	if connectionClosed != nil && connectionClosed.HasURL() {
		assignedBroker = newAssignedBrokerTarget(connectionClosed.assignedBrokerURL, connectionClosed.cnx)
	}

	if maxRetry == 0 || pc.getConsumerState() != consumerReady {
		return
	}

	// Match Java client's ConnectionHandler.connectionClosed behavior:
	// when the broker did not assign a target broker URL, wait one initial backoff
	// before the first reconnect attempt instead of immediately reconnecting.
	if assignedBroker.url == "" {
		initialDelay := bo.Next()
		pc.log.WithFields(log.Fields{
			"assignedBrokerURL":  assignedBroker.url,
			"delayReconnectTime": initialDelay,
		}).Info("Reconnecting to broker")
		timer := time.NewTimer(initialDelay)
		select {
		case <-pc.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}

	var giveUpNotified bool
	notifyReconnectGiveUp := func(cause error) {
		if giveUpNotified {
			return
		}
		giveUpNotified = true
		if cc, ok := pc.parentConsumer.(causalCloser); ok {
			go cc.closeWithCause(cause)
		} else {
			go pc.parentConsumer.Close()
		}
	}

	seenRedirects := map[string]struct{}{}
	if initialRedirect := pc.getRedirectedClusterURI(); initialRedirect != "" {
		seenRedirects[initialRedirect] = struct{}{}
	}
	seenAssigned := map[string]struct{}{}

	var immediateRetry bool
	opFn := func() (struct{}, error) {
		immediateRetry = false
		if maxRetry == 0 {
			return struct{}{}, nil
		}

		if pc.getConsumerState() != consumerReady {
			// Consumer is already closing
			pc.log.Info("consumer state not ready, exit reconnect")
			return struct{}{}, nil
		}

		redirectedBeforeAttempt := pc.getRedirectedClusterURI()
		if assignedBroker.url != "" {
			seenAssigned[assignedBroker.url] = struct{}{}
		}
		err := pc.grabConn(assignedBroker)
		if assignedBroker.url != "" {
			// Attempt connecting to the assigned broker just once
			assignedBroker = assignedBrokerTarget{}
		}
		if err == nil {
			// Successfully reconnected
			pc.log.Info("Reconnected consumer to broker")
			bo.Reset()
			if pc.options.enableZeroQueueConsumer && pc.options.zeroQueueReconnectedPolicy != nil {
				pc.options.zeroQueueReconnectedPolicy(pc)
			}
			return struct{}{}, nil
		}
		if pc.ctx.Err() != nil {
			// Close() cancelled this attempt; don't count it as a failed reconnect or give up.
			return struct{}{}, nil
		}
		redirectedAfterAttempt := pc.getRedirectedClusterURI()
		redirectedThisAttempt := redirectedAfterAttempt != "" && redirectedAfterAttempt != redirectedBeforeAttempt
		_, redirectAlreadySeen := seenRedirects[redirectedAfterAttempt]
		isNewRedirect := redirectedThisAttempt && !redirectAlreadySeen
		if isNewRedirect {
			seenRedirects[redirectedAfterAttempt] = struct{}{}
		}
		if errors.Is(err, errBrokerClosedDuringConnect) && isNewRedirect {
			immediateRetry = true
			pc.log.WithField("redirectedClusterURI", redirectedAfterAttempt).
				Info("Consumer redirected to migrated cluster during reconnect, retrying")
			return struct{}{}, err
		}
		if strings.Contains(err.Error(), errMsgTopicTerminated) {
			if isNewRedirect {
				immediateRetry = true
				pc.log.WithField("redirectedClusterURI", redirectedAfterAttempt).
					Warn("Topic reported terminated on source cluster after redirect was received, retrying on migrated cluster")
				return struct{}{}, err
			}
			if redirectedThisAttempt {
				pc.log.WithField("redirectedClusterURI", redirectedAfterAttempt).
					Warn("Topic reported terminated on source cluster during repeated redirect, will retry with backoff")
			} else {
				pc.log.WithError(err).Error("Failed to create consumer at reconnect")
				pc.log.WithError(err).Warn("Non-retriable error during reconnect, giving up")
				notifyReconnectGiveUp(err)
				return struct{}{}, nil
			}
		} else {
			pc.log.WithError(err).Error("Failed to create consumer at reconnect")
			if isNonRetriableSubscribeError(err) {
				pc.log.WithError(err).Warn("Non-retriable error during reconnect, giving up")
				notifyReconnectGiveUp(err)
				return struct{}{}, nil
			}
		}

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
		pc.metrics.ConsumersReconnectFailure.Inc()
		if maxRetry == 0 {
			pc.metrics.ConsumersReconnectMaxRetry.Inc()
			notifyReconnectGiveUp(errors.New("max retry attempts reached for reconnecting to broker"))
			return struct{}{}, nil
		}

		return struct{}{}, err
	}
	_, _ = internal.Retry(pc.ctx, opFn, func(_ error) time.Duration {
		if immediateRetry {
			return 0
		}
		delayReconnectTime := bo.Next()
		pc.log.WithFields(log.Fields{
			"assignedBrokerURL":  assignedBroker.url,
			"delayReconnectTime": delayReconnectTime,
		}).Info("Reconnecting to broker")
		return delayReconnectTime
	})
}

func (pc *partitionConsumer) lookupTopic(target assignedBrokerTarget) (*internal.LookupResult, error) {
	return pc.lookupTopicWithRPC(pc.client.rpcClient, target)
}

func (pc *partitionConsumer) lookupTopicWithRPC(rpc internal.RPCClient,
	target assignedBrokerTarget) (*internal.LookupResult, error) {
	redirectedURI := pc.getRedirectedClusterURI()
	if len(target.url) == 0 {
		lookupService, err := rpc.LookupService(redirectedURI)
		if err != nil {
			return nil, fmt.Errorf("failed to get lookup service: %w", err)
		}
		lr, err := lookupService.Lookup(pc.topic)
		if err != nil {
			pc.log.WithError(err).Warn("Failed to lookup topic")
			return nil, err
		}

		pc.log.Debug("Lookup result: ", lr)
		return lr, err
	}
	lookupService, err := rpc.LookupService(redirectedURI)
	if err != nil {
		return nil, fmt.Errorf("failed to get lookup service: %w", err)
	}
	if target.hasProxy {
		return lookupService.GetBrokerAddress(target.url, target.isProxied)
	}
	cnx := pc.loadConn()
	if cnx == nil {
		// Proxy mode cannot be inferred without an existing connection; fall back to fresh lookup.
		return lookupService.Lookup(pc.topic)
	}
	return lookupService.GetBrokerAddress(target.url, cnx.IsProxied())
}

func (pc *partitionConsumer) grabConn(assignedBroker assignedBrokerTarget) error {
	return pc.grabConnWithContext(nil, assignedBroker)
}

func (pc *partitionConsumer) grabConnWithContext(ctx context.Context, assignedBroker assignedBrokerTarget) error {
	rpc := pc.client.rpcClient
	if ctx != nil {
		rpc = internal.RPCClientWithContext(ctx, rpc)
	}
	lr, err := pc.lookupTopicWithRPC(rpc, assignedBroker)
	if err != nil {
		return err
	}

	subType := toProtoSubType(pc.options.subscriptionType)
	initialPosition := toProtoInitialPosition(pc.options.subscriptionInitPos)
	keySharedMeta := toProtoKeySharedMeta(pc.options.keySharedPolicy)
	requestID := pc.client.rpcClient.NewRequestID()

	var pbSchema *pb.Schema

	if pc.options.schema != nil && pc.options.schema.GetSchemaInfo() != nil &&
		!isUntypedSchema(pc.options.schema.GetSchemaInfo()) {
		tmpSchemaType := pb.Schema_Type(int32(pc.options.schema.GetSchemaInfo().Type))
		pbSchema = &pb.Schema{
			Name:       proto.String(pc.options.schema.GetSchemaInfo().Name),
			Type:       &tmpSchemaType,
			SchemaData: []byte(pc.options.schema.GetSchemaInfo().Schema),
			Properties: internal.ConvertFromStringMap(pc.options.schema.GetSchemaInfo().Properties),
		}
		pc.log.Debugf("The partition consumer schema name is: %s", pbSchema.Name)
	} else {
		pc.log.Debug("The partition consumer schema is nil")
	}

	cmdSubscribe := &pb.CommandSubscribe{
		Topic:                      proto.String(pc.topic),
		Subscription:               proto.String(pc.options.subscription),
		SubType:                    subType.Enum(),
		ConsumerId:                 proto.Uint64(pc.consumerID),
		RequestId:                  proto.Uint64(requestID),
		ConsumerName:               proto.String(pc.name),
		PriorityLevel:              proto.Int32(int32(pc.options.priorityLevel)),
		Durable:                    proto.Bool(pc.options.subscriptionMode == Durable),
		Metadata:                   internal.ConvertFromStringMap(pc.options.metadata),
		SubscriptionProperties:     internal.ConvertFromStringMap(pc.options.subProperties),
		ReadCompacted:              proto.Bool(pc.options.readCompacted),
		Schema:                     pbSchema,
		InitialPosition:            initialPosition.Enum(),
		ReplicateSubscriptionState: proto.Bool(pc.options.replicateSubscriptionState),
		KeySharedMeta:              keySharedMeta,
	}

	if seekMsgID := pc.seekMessageID.get(); seekMsgID != nil {
		pc.startMessageID.set(seekMsgID)
		pc.seekMessageID.set(nil) // Reset seekMessageID to nil to avoid persisting state across reconnects
	} else {
		pc.startMessageID.set(pc.clearReceiverQueue())
	}
	if pc.options.subscriptionMode != Durable {
		// For regular subscriptions the broker will determine the restarting point
		cmdSubscribe.StartMessageId = convertToMessageIDData(pc.startMessageID.get())
	}

	if len(pc.options.metadata) > 0 {
		cmdSubscribe.Metadata = toKeyValues(pc.options.metadata)
	}

	if len(pc.options.subProperties) > 0 {
		cmdSubscribe.SubscriptionProperties = toKeyValues(pc.options.subProperties)
	}

	// force topic creation is enabled by default so
	// we only need to set the flag when disabling it
	if pc.options.disableForceTopicCreation {
		cmdSubscribe.ForceTopicCreation = proto.Bool(false)
	}

	// Obtain the connection before sending the subscribe RPC so we can register
	// the consumer handler before the broker starts delivering frames.
	// This closes a race where MESSAGE and ACTIVE_CONSUMER_CHANGE commands
	// arriving immediately after the subscribe response were silently dropped
	// because AddConsumeHandler had not been called yet.
	cnx, err := internal.GetConnectionWithContext(ctx, pc.client.cnxPool, lr.LogicalAddr, lr.PhysicalAddr, pc.cnxKeySuffix)
	if err != nil {
		pc.log.WithError(err).Error("Failed to get connection")
		return err
	}

	// Set the connection BEFORE registering the handler so that handler
	// callbacks (e.g. MessageReceived → discardCorruptedMessage) can safely
	// call pc._getConn() without hitting a nil pointer.
	var prevConn internal.Connection
	if v := pc.conn.Load(); v != nil {
		prevConn = *v
	}
	// Wait for any FLOW enqueue in flight on the previous window, then close it
	// and swap the connection as one step: a queued grant can neither start
	// after the swap nor be captured against the new connection by a resize.
	// This waits on the flow sender, never on the connection reader. The wait
	// is bounded by one outgoing-queue slot: the SUBSCRIBE below is enqueued on
	// the same connection queue, so the reconnect cannot fall further behind
	// than the backpressure it would face anyway, and a dead connection aborts
	// the blocked enqueue through its close channel.
	pc.flowSendMu.Lock()
	pc.permitMu.Lock()
	gen := pc.invalidateAvailablePermitsLocked()
	pc._setConn(cnx)
	pc.permitMu.Unlock()
	pc.flowSendMu.Unlock()

	// restoreConn rolls back pc.conn to the previous connection (or nil on
	// the very first call) so a failed subscribe attempt doesn't leave
	// pc.conn pointing at a stale connection.
	restoreConn := func() {
		pc.flowSendMu.Lock()
		pc.permitMu.Lock()
		if prevConn != nil {
			pc._setConn(prevConn)
		} else {
			pc.conn.Store(nil)
		}
		pc.permitMu.Unlock()
		pc.flowSendMu.Unlock()
	}

	// Register handler BEFORE the subscribe RPC so no frames are missed.
	// The close markers are taken first: the pool may hand back the very
	// connection the broker closed the consumer on, and leaving its marker
	// would fail every ack from now on. A close of the new subscription can
	// only be delivered after the handler exists, so it is not wiped; a
	// failed attempt puts the markers back.
	closedAckConns := pc.takeClosedAckConns()
	connectCtx, finishConnect := pc.connectCanceler.start(pc.ctx, cnx)
	err = cnx.AddConsumeHandler(pc.consumerID, pc)
	if err != nil {
		finishConnect()
		pc.restoreClosedAckConns(closedAckConns)
		restoreConn()
		pc.log.WithError(err).Error("Failed to add consumer handler")
		return err
	}

	res, err := rpc.RequestOnCnx(connectCtx, cnx, requestID, pb.BaseCommand_SUBSCRIBE, cmdSubscribe)
	err = mergeConnectCancelError(err, finishConnect())
	if err != nil {
		cnx.DeleteConsumeHandler(pc.consumerID)
		pc.restoreClosedAckConns(closedAckConns)
		restoreConn()
		pc.log.WithError(err).Error("Failed to create consumer")
		if err == internal.ErrRequestTimeOut || (ctx != nil && ctx.Err() != nil) {
			requestID := pc.client.rpcClient.NewRequestID()
			cmdClose := &pb.CommandCloseConsumer{
				ConsumerId: proto.Uint64(pc.consumerID),
				RequestId:  proto.Uint64(requestID),
			}
			if ctx != nil {
				go func() {
					_ = pc.client.rpcClient.RequestOnCnxNoWait(
						context.Background(), cnx, pb.BaseCommand_CLOSE_CONSUMER, cmdClose)
				}()
			} else {
				_, _ = pc.client.rpcClient.RequestOnCnx(
					context.Background(), cnx, requestID, pb.BaseCommand_CLOSE_CONSUMER, cmdClose)
			}
		}
		return err
	}

	if res.Response.ConsumerStatsResponse != nil {
		pc.name = res.Response.ConsumerStatsResponse.GetConsumerName()
	}

	pc.log.Info("Connected consumer")

	msgType := res.Response.GetType()

	switch msgType {
	case pb.BaseCommand_SUCCESS:
		// notify the dispatcher we have connection, tagged with the generation
		// of this subscribe attempt. The close case keeps the send from leaking
		// when the dispatcher has already exited.
		go func() {
			select {
			case pc.connectedCh <- gen:
			case <-pc.closeCh:
			}
		}()
		return nil
	case pb.BaseCommand_ERROR:
		errMsg := res.Response.GetError()
		pc.restoreClosedAckConns(closedAckConns)
		return fmt.Errorf("%s: %s", errMsg.GetError().String(), errMsg.GetMessage())
	default:
		pc.restoreClosedAckConns(closedAckConns)
		return newUnexpectedErrMsg(msgType, requestID)
	}
}

func (pc *partitionConsumer) clearQueueAndGetNextMessage() *trackingMessageID {
	if pc.getConsumerState() != consumerReady {
		return nil
	}
	wg := &sync.WaitGroup{}
	wg.Add(1)
	var msgID *trackingMessageID

	select {
	case pc.clearQueueCh <- func(id *trackingMessageID) {
		msgID = id
		wg.Done()
	}:
	// Close() cancels the context first. Without it, the events loop would wait
	// forever for a dispatcher that may never have been started.
	case <-pc.ctx.Done():
		return nil
	}

	wg.Wait()
	return msgID
}

/**
 * Clear the internal receiver queue and returns the message id of what was the 1st message in the queue that was
 * not seen by the application
 */
func (pc *partitionConsumer) clearReceiverQueue() *trackingMessageID {
	nextMessageInQueue := pc.clearQueueAndGetNextMessage()

	if pc.startMessageID.get() == nil {
		return pc.startMessageID.get()
	}

	if nextMessageInQueue != nil {
		return getPreviousMessage(nextMessageInQueue)
	} else if pc.lastDequeuedMsg != nil {
		// If the queue was empty we need to restart from the message just after the last one that has been dequeued
		// in the past
		return pc.lastDequeuedMsg
	}
	// No message was received or dequeued by this consumer. Next message would still be the startMessageId
	return pc.startMessageID.get()
}

func getPreviousMessage(mid *trackingMessageID) *trackingMessageID {
	if mid.batchIdx >= 0 {
		return &trackingMessageID{
			messageID: &messageID{
				ledgerID:     mid.ledgerID,
				entryID:      mid.entryID,
				batchIdx:     mid.batchIdx - 1,
				partitionIdx: mid.partitionIdx,
			},
			tracker:      mid.tracker,
			consumer:     mid.consumer,
			receivedTime: mid.receivedTime,
		}
	}

	// Get on previous message in previous entry
	return &trackingMessageID{
		messageID: &messageID{
			ledgerID:     mid.ledgerID,
			entryID:      mid.entryID - 1,
			batchIdx:     mid.batchIdx,
			partitionIdx: mid.partitionIdx,
		},
		tracker:      mid.tracker,
		consumer:     mid.consumer,
		receivedTime: mid.receivedTime,
	}
}

// initializeAvailablePermits starts a fresh broker permit window for the
// subscribe attempt identified by gen. The receiver queue size is sampled and
// the initial grant is queued under permitMu, so a concurrent resize is either
// folded into the sample or applied to the window after it is granted; it can
// never book debt against the previous window. This mirrors the Java client's
// initializeReceiverQueuePermits. A notification from a superseded attempt, or
// a second notification for the same attempt, is ignored.
func (pc *partitionConsumer) initializeAvailablePermits(gen uint64) {
	pc.permitMu.Lock()
	defer pc.permitMu.Unlock()

	if gen != pc.connectGen.Load() || pc.permitsInitialized {
		pc.log.Debugf("ignoring superseded connection event gen=%d current=%d",
			gen, pc.connectGen.Load())
		return
	}

	pc.availablePermits.reset()

	var initialPermits uint32
	if pc.options.autoReceiverQueueSize {
		initialPermits = uint32(pc.currentQueueSize.Load())
	} else {
		initialPermits = uint32(pc.maxQueueSize)
	}

	pc.log.Debugf("dispatcher requesting initial permits=%d", initialPermits)
	pc.permitsInitialized = true
	if pc.paused.Load() {
		pc.availablePermits.addLocked(int32(initialPermits))
	} else {
		pc.enqueueFlowLocked(initialPermits)
	}
}

// resizeCurrentQueueSize applies a resize and its permit delta under permitMu.
// It returns false when another resize already changed the queue size.
func (pc *partitionConsumer) resizeCurrentQueueSize(oldSize, newSize int32) bool {
	pc.permitMu.Lock()
	defer pc.permitMu.Unlock()

	if !pc.currentQueueSize.CompareAndSwap(oldSize, newSize) {
		return false
	}
	if pc.permitsInitialized {
		// A negative balance is intentional debt that consumption repays, as in
		// the Java client. Resizes before the initial grant are folded into it.
		pc.availablePermits.addLocked(newSize - oldSize)
	}
	return true
}

// invalidateAvailablePermits closes the current broker permit window before the
// connection is replaced or lost. Until initializeAvailablePermits grants the
// new window, permit additions and FLOW commands are suppressed, so messages
// consumed from the previous window cannot over-grant permits on the new
// connection. The incrementing generation also supersedes pending connected
// notifications from the attempt that is going away.
func (pc *partitionConsumer) invalidateAvailablePermits() {
	pc.permitMu.Lock()
	defer pc.permitMu.Unlock()
	pc.invalidateAvailablePermitsLocked()
}

// invalidateAvailablePermitsLocked is invalidateAvailablePermits for callers
// that already hold permitMu. It returns the new generation.
func (pc *partitionConsumer) invalidateAvailablePermitsLocked() uint64 {
	gen := pc.connectGen.Inc()
	pc.permitsInitialized = false
	if pc.availablePermits != nil {
		pc.availablePermits.reset()
	}

	// Grants of the closed window must not be sent on the connection that
	// replaces it. The sender re-checks the generation before sending, so a
	// grant it already dequeued is dropped as well.
	pc.flowQueueMu.Lock()
	pc.flowQueue = nil
	pc.flowQueueMu.Unlock()
	return gen
}

func (pc *partitionConsumer) isZeroQueueConsumer() bool {
	return pc.options != nil && pc.options.enableZeroQueueConsumer
}

func (pc *partitionConsumer) expectMoreIncomingMessages() {
	if !pc.options.autoReceiverQueueSize {
		return
	}
	if pc.scaleReceiverQueueHint.CompareAndSwap(true, false) {
		oldSize := pc.currentQueueSize.Load()
		maxSize := int32(pc.options.receiverQueueSize)
		newSize := int32(math.Min(float64(maxSize), float64(oldSize*2)))
		usagePercent := pc.client.memLimit.CurrentUsagePercent()
		if usagePercent < receiverQueueExpansionMemThreshold && newSize > oldSize &&
			pc.resizeCurrentQueueSize(oldSize, newSize) {
			pc.log.Debugf("update currentQueueSize from %d -> %d", oldSize, newSize)
		}
	}
}

func (pc *partitionConsumer) markScaleIfNeed() {
	// availablePermits + incomingMessages (messages in queueCh) is the number of prefetched messages
	// The result of auto-scale we expected is currentQueueSize is slightly bigger than prefetched messages
	prev := pc.scaleReceiverQueueHint.Swap(pc.availablePermits.get()+pc.incomingMessages.Load() >=
		pc.currentQueueSize.Load())
	if prev != pc.scaleReceiverQueueHint.Load() {
		pc.log.Debugf("update scaleReceiverQueueHint from %t -> %t", prev, pc.scaleReceiverQueueHint.Load())
	}
}

func (pc *partitionConsumer) shrinkReceiverQueueSize() {
	if !pc.options.autoReceiverQueueSize {
		return
	}

	oldSize := pc.currentQueueSize.Load()
	minSize := int32(math.Min(float64(initialReceiverQueueSize), float64(pc.options.receiverQueueSize)))
	newSize := int32(math.Max(float64(minSize), float64(oldSize/2)))
	if newSize < oldSize && pc.resizeCurrentQueueSize(oldSize, newSize) {
		pc.log.Debugf("update currentQueueSize from %d -> %d", oldSize, newSize)
	}
}

func (pc *partitionConsumer) Decompress(msgMeta *pb.MessageMetadata, payload internal.Buffer) (internal.Buffer, error) {
	providerEntry, ok := pc.compressionProviders.Load(msgMeta.GetCompression())
	if !ok {
		newProvider, err := pc.initializeCompressionProvider(msgMeta.GetCompression())
		if err != nil {
			pc.log.WithError(err).Error("Failed to decompress message.")
			return nil, err
		}

		var loaded bool
		providerEntry, loaded = pc.compressionProviders.LoadOrStore(msgMeta.GetCompression(), newProvider)
		if loaded {
			// another thread already loaded this provider, so close the one we just initialized
			newProvider.Close()
		}
	}
	provider, ok := providerEntry.(compression.Provider)
	if !ok {
		err := fmt.Errorf("unexpected compression provider type: %T", providerEntry)
		pc.log.WithError(err).Error("Failed to decompress message.")
		return nil, err
	}

	uncompressed, err := provider.Decompress(nil, payload.ReadableSlice(), int(msgMeta.GetUncompressedSize()))
	if err != nil {
		return nil, fmt.Errorf("failed to decompress message: %w, compression type: %d, payload size: %d, "+
			"uncompressed size: %d",
			err,
			msgMeta.GetCompression(),
			len(payload.ReadableSlice()),
			msgMeta.GetUncompressedSize())
	}

	return internal.NewBufferWrapper(uncompressed), nil
}

func (pc *partitionConsumer) initializeCompressionProvider(
	compressionType pb.CompressionType) (compression.Provider, error) {
	switch compressionType {
	case pb.CompressionType_NONE:
		return compression.NewNoopProvider(), nil
	case pb.CompressionType_ZLIB:
		return compression.NewZLibProvider(), nil
	case pb.CompressionType_LZ4:
		return compression.NewLz4Provider(), nil
	case pb.CompressionType_ZSTD:
		return compression.NewZStdProvider(compression.Default), nil
	case pb.CompressionType_SNAPPY:
		return compression.NewSnappyProvider(), nil
	}

	return nil, fmt.Errorf("unsupported compression type: %v", compressionType)
}

func (pc *partitionConsumer) discardCorruptedMessage(msgID *pb.MessageIdData,
	validationError pb.CommandAck_ValidationError) {
	if state := pc.getConsumerState(); state == consumerClosed || state == consumerClosing {
		pc.log.WithField("state", state).Error("Failed to discardCorruptedMessage " +
			"by closing or closed consumer")
		return
	}
	pc.log.WithFields(log.Fields{
		"msgID":           msgID,
		"validationError": validationError,
	}).Error("Discarding corrupted message")

	err := pc.client.rpcClient.RequestOnCnxNoWait(context.Background(), pc._getConn(),
		pb.BaseCommand_ACK, &pb.CommandAck{
			ConsumerId:      proto.Uint64(pc.consumerID),
			MessageId:       []*pb.MessageIdData{msgID},
			AckType:         pb.CommandAck_Individual.Enum(),
			ValidationError: validationError.Enum(),
		})
	if err != nil {
		pc.log.Error("Connection was closed when request ack cmd")
	}
	pc.availablePermits.inc()
}

func (pc *partitionConsumer) hasNext() bool {

	// If a seek by time has been performed, then the `startMessageId` becomes irrelevant.
	// We need to compare `markDeletePosition` and `lastMessageId`,
	// and then reset `startMessageID` to `markDeletePosition`.
	if pc.lastDequeuedMsg == nil && pc.hasSoughtByTime.CompareAndSwap(true, false) {
		res, err := pc.getLastMessageIDAndMarkDeletePosition()
		if err != nil {
			pc.log.WithError(err).Error("Failed to get last message id")
			pc.hasSoughtByTime.CompareAndSwap(false, true)
			return false
		}
		pc.lastMessageInBroker = res.msgID
		pc.startMessageID.set(res.markDeletePosition)
		// We only care about comparing ledger ids and entry ids as mark delete position
		// doesn't have other ids such as batch index
		compareResult := pc.lastMessageInBroker.messageID.compareLedgerAndEntryID(pc.startMessageID.get().messageID)
		return compareResult > 0 || (pc.options.startMessageIDInclusive && compareResult == 0)
	}

	if pc.lastMessageInBroker != nil && pc.hasMoreMessages() {
		return true
	}

	lastMsgID, err := pc.getLastMessageID()
	if err != nil {
		return false
	}
	pc.lastMessageInBroker = lastMsgID

	return pc.hasMoreMessages()
}

func (pc *partitionConsumer) hasMoreMessages() bool {
	if pc.lastDequeuedMsg != nil {
		return pc.lastMessageInBroker.isEntryIDValid() && pc.lastMessageInBroker.greater(pc.lastDequeuedMsg.messageID)
	}

	if pc.options.startMessageIDInclusive {
		return pc.lastMessageInBroker.isEntryIDValid() &&
			pc.lastMessageInBroker.greaterEqual(pc.startMessageID.get().messageID)
	}

	// Non-inclusive
	return pc.lastMessageInBroker.isEntryIDValid() &&
		pc.lastMessageInBroker.greater(pc.startMessageID.get().messageID)
}

// _setConn sets the internal connection field of this partition consumer atomically.
// Note: should only be called by this partition consumer when a new connection is available.
func (pc *partitionConsumer) _setConn(conn internal.Connection) {
	pc.conn.Store(&conn)
}

// _getConn returns internal connection field of this partition consumer atomically.
// Note: should only be called by this partition consumer before attempting to use the connection
func (pc *partitionConsumer) _getConn() internal.Connection {
	// Invariant: conn is non-nil after the first successful grabConn (i.e. after
	//            a subscribe RPC succeeds). During grabConn itself, conn is set
	//            before AddConsumeHandler so that handler callbacks can use it.
	//            Before the first successful subscribe, conn may be nil.
	//            We leave this cast unchecked and panic() if the invariant is broken.
	return *pc.conn.Load()
}

func (pc *partitionConsumer) loadConn() internal.Connection {
	if v := pc.conn.Load(); v != nil {
		return *v
	}
	return nil
}

func convertToMessageIDData(msgID *trackingMessageID) *pb.MessageIdData {
	if msgID == nil {
		return nil
	}

	return &pb.MessageIdData{
		LedgerId: proto.Uint64(uint64(msgID.ledgerID)),
		EntryId:  proto.Uint64(uint64(msgID.entryID)),
	}
}

func convertToMessageID(id *pb.MessageIdData) *trackingMessageID {
	if id == nil {
		return nil
	}

	msgID := &trackingMessageID{
		messageID: &messageID{
			ledgerID:  int64(id.GetLedgerId()),
			entryID:   int64(id.GetEntryId()),
			batchIdx:  id.GetBatchIndex(),
			batchSize: id.GetBatchSize(),
		},
	}
	if msgID.batchIdx == -1 {
		msgID.batchIdx = 0
	}

	return msgID
}

type chunkedMsgCtx struct {
	totalChunks      int32
	chunkedMsgBuffer internal.Buffer
	lastChunkedMsgID int32
	chunkedMsgIDs    []*messageID
	receivedTime     int64

	mu sync.Mutex
}

func newChunkedMsgCtx(numChunksFromMsg int32, totalChunkMsgSize int) *chunkedMsgCtx {
	return &chunkedMsgCtx{
		totalChunks:      numChunksFromMsg,
		chunkedMsgBuffer: internal.NewBuffer(totalChunkMsgSize),
		lastChunkedMsgID: -1,
		chunkedMsgIDs:    make([]*messageID, numChunksFromMsg),
		receivedTime:     time.Now().Unix(),
	}
}

func (c *chunkedMsgCtx) append(chunkID int32, msgID *messageID, partPayload internal.Buffer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.chunkedMsgIDs[chunkID] = msgID
	c.chunkedMsgBuffer.Write(partPayload.ReadableSlice())
	c.lastChunkedMsgID = chunkID
}

func (c *chunkedMsgCtx) firstChunkID() *messageID {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.chunkedMsgIDs) == 0 {
		return nil
	}
	return c.chunkedMsgIDs[0]
}

func (c *chunkedMsgCtx) lastChunkID() *messageID {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.chunkedMsgIDs) == 0 {
		return nil
	}
	return c.chunkedMsgIDs[len(c.chunkedMsgIDs)-1]
}

func (c *chunkedMsgCtx) discard(pc *partitionConsumer) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, mid := range c.chunkedMsgIDs {
		if mid == nil {
			continue
		}
		pc.log.Info("Removing chunk message-id", mid.String())
		tmid := toTrackingMessageID(mid)
		pc.AckID(tmid)
	}
}

type chunkedMsgCtxMap struct {
	chunkedMsgCtxs map[string]*chunkedMsgCtx
	pendingQueue   *list.List
	maxPending     int
	pc             *partitionConsumer
	mu             sync.Mutex
	closed         bool
}

func newChunkedMsgCtxMap(maxPending int, pc *partitionConsumer) *chunkedMsgCtxMap {
	return &chunkedMsgCtxMap{
		chunkedMsgCtxs: make(map[string]*chunkedMsgCtx, maxPending),
		pendingQueue:   list.New(),
		maxPending:     maxPending,
		pc:             pc,
		mu:             sync.Mutex{},
	}
}

func (c *chunkedMsgCtxMap) addIfAbsent(uuid string, totalChunks int32, totalChunkMsgSize int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if _, ok := c.chunkedMsgCtxs[uuid]; !ok {
		c.chunkedMsgCtxs[uuid] = newChunkedMsgCtx(totalChunks, totalChunkMsgSize)
		c.pendingQueue.PushBack(uuid)
		go c.discardChunkIfExpire(uuid, true, c.pc.options.expireTimeOfIncompleteChunk)
	}
	if c.maxPending > 0 && c.pendingQueue.Len() > c.maxPending {
		go c.discardOldestChunkMessage(c.pc.options.autoAckIncompleteChunk)
	}
}

func (c *chunkedMsgCtxMap) get(uuid string) *chunkedMsgCtx {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	return c.chunkedMsgCtxs[uuid]
}

func (c *chunkedMsgCtxMap) remove(uuid string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	delete(c.chunkedMsgCtxs, uuid)
	e := c.pendingQueue.Front()
	for ; e != nil; e = e.Next() {
		if e.Value.(string) == uuid {
			c.pendingQueue.Remove(e)
			break
		}
	}
}

func (c *chunkedMsgCtxMap) discardOldestChunkMessage(autoAck bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || (c.maxPending > 0 && c.pendingQueue.Len() <= c.maxPending) {
		return
	}
	oldest := c.pendingQueue.Front().Value.(string)
	ctx, ok := c.chunkedMsgCtxs[oldest]
	if !ok {
		return
	}
	if autoAck {
		ctx.discard(c.pc)
	}
	ctx.chunkedMsgBuffer.Clear()
	delete(c.chunkedMsgCtxs, oldest)
	c.pc.log.Infof("Chunked message [%s] has been removed from chunkedMsgCtxMap", oldest)
}

func (c *chunkedMsgCtxMap) discardChunkMessage(uuid string, autoAck bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	ctx, ok := c.chunkedMsgCtxs[uuid]
	if !ok {
		return
	}
	if autoAck {
		ctx.discard(c.pc)
	}
	ctx.chunkedMsgBuffer.Clear()
	delete(c.chunkedMsgCtxs, uuid)
	e := c.pendingQueue.Front()
	for ; e != nil; e = e.Next() {
		if e.Value.(string) == uuid {
			c.pendingQueue.Remove(e)
			break
		}
	}
	c.pc.log.Infof("Chunked message [%s] has been removed from chunkedMsgCtxMap", uuid)
}

func (c *chunkedMsgCtxMap) discardChunkIfExpire(uuid string, autoAck bool, expire time.Duration) {
	timer := time.NewTimer(expire)
	<-timer.C
	c.discardChunkMessage(uuid, autoAck)
}

func (c *chunkedMsgCtxMap) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
}

type unAckChunksTracker struct {
	// TODO: use hash code of chunkMessageID as the key
	chunkIDs map[chunkMessageID][]*messageID
	pc       *partitionConsumer
	mu       sync.Mutex
}

func newUnAckChunksTracker(pc *partitionConsumer) *unAckChunksTracker {
	return &unAckChunksTracker{
		chunkIDs: make(map[chunkMessageID][]*messageID),
		pc:       pc,
	}
}

func (u *unAckChunksTracker) add(cmid *chunkMessageID, ids []*messageID) {
	u.mu.Lock()
	defer u.mu.Unlock()

	u.chunkIDs[*cmid] = ids
}

func (u *unAckChunksTracker) get(cmid *chunkMessageID) []*messageID {
	u.mu.Lock()
	defer u.mu.Unlock()

	return u.chunkIDs[*cmid]
}

func (u *unAckChunksTracker) remove(cmid *chunkMessageID) {
	u.mu.Lock()
	defer u.mu.Unlock()

	delete(u.chunkIDs, *cmid)
}

func (u *unAckChunksTracker) ack(cmid *chunkMessageID) error {
	return u.ackWithTxn(cmid, nil)
}

func (u *unAckChunksTracker) ackWithTxn(cmid *chunkMessageID, txn Transaction) error {
	ids := u.get(cmid)
	for _, id := range ids {
		var err error
		if txn == nil {
			err = u.pc.AckID(id)
		} else {
			err = u.pc.AckIDWithTxn(id, txn)
		}
		if err != nil {
			return err
		}
	}
	u.remove(cmid)
	return nil
}

func (u *unAckChunksTracker) nack(cmid *chunkMessageID) {
	ids := u.get(cmid)
	for _, id := range ids {
		u.pc.NackID(id)
	}
	u.remove(cmid)
}
