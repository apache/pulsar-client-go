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
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	pkgerrors "github.com/pkg/errors"
)

const defaultNackRedeliveryDelay = 1 * time.Minute

type acker interface {
	// AckID does not handle errors returned by the Broker side, so no need to wait for doneCh to finish.
	AckID(id MessageID) error
	AckIDList(msgIDs []MessageID) error
	AckIDWithResponse(id MessageID) error
	AckIDWithTxn(msgID MessageID, txn Transaction) error
	AckIDCumulative(msgID MessageID) error
	AckIDWithResponseCumulative(msgID MessageID) error
	NackID(id MessageID)
	NackMsg(msg Message)
}

type consumer struct {
	topic   string
	client  *client
	options ConsumerOptions

	consumers                 atomic.Value
	consumerName              string
	disableForceTopicCreation bool

	paused atomic.Bool

	// channel used to deliver message to clients
	messageCh chan ConsumerMessage

	dlq           *dlqRouter
	rlq           *retryRouter
	closeOnce     sync.Once
	closeMu       sync.RWMutex // orders writes to messageCh during seek before close(closeCh)
	closeCh       chan struct{}
	errorCh       chan error
	stopDiscovery func() // nil until newInternalConsumer has subscribed to all partitions

	// discoveryMu guards stopDiscovery, closing and closeCause, because a partition
	// consumer that gives up reconnecting can close this consumer while it is being built.
	discoveryMu sync.Mutex
	closing     bool
	closeCause  error

	log     log.Logger
	metrics *internal.LeveledMetrics
}

func newConsumer(client *client, options ConsumerOptions) (_ Consumer, retErr error) {

	if options.RetryEnable && options.EnableZeroQueueConsumer {
		return nil, newError(InvalidConfiguration, "ZeroQueueConsumer is not supported with RetryEnable")
	}

	if options.Topic == "" && options.Topics == nil && options.TopicsPattern == "" {
		return nil, newError(TopicNotFound, "topic is required")
	}

	if options.SubscriptionName == "" {
		return nil, newError(SubscriptionNotFound, "subscription name is required for consumer")
	}

	if options.PriorityLevel < 0 || options.PriorityLevel > math.MaxInt32 {
		return nil, newError(InvalidConfiguration, "priority level must be >= 0 and <= math.MaxInt32")
	}

	if options.ReceiverQueueSize <= 0 {
		options.ReceiverQueueSize = defaultReceiverQueueSize
	}

	if options.EnableZeroQueueConsumer {
		options.ReceiverQueueSize = 0
	}

	if options.Interceptors == nil {
		options.Interceptors = defaultConsumerInterceptors
	}

	if options.Name == "" {
		options.Name = generateRandomName()
	}

	if options.Schema != nil && options.Schema.GetSchemaInfo() != nil {
		if options.Schema.GetSchemaInfo().Type == NONE {
			options.Schema = NewBytesSchema(nil)
		}
	}

	if options.MaxPendingChunkedMessage == 0 {
		options.MaxPendingChunkedMessage = 100
	}

	if options.ExpireTimeOfIncompleteChunk == 0 {
		options.ExpireTimeOfIncompleteChunk = time.Minute
	}

	if options.NackBackoffPolicy == nil && options.EnableDefaultNackBackoffPolicy {
		options.NackBackoffPolicy = new(defaultNackBackoffPolicy)
	}

	if options.NackPrecisionBit == nil {
		options.NackPrecisionBit = ptr(defaultNackPrecisionBit)
	} else if *options.NackPrecisionBit < 0 {
		return nil, newError(InvalidConfiguration, "NackPrecisionBit cannot be negative")
	}

	// The fixed delay is only used when no NackBackoffPolicy is set.
	if options.NackBackoffPolicy == nil && options.NackRedeliveryDelay < 0 {
		return nil, newError(InvalidConfiguration, "NackRedeliveryDelay cannot be negative")
	}

	// did the user pass in a message channel?
	messageCh := options.MessageChannel
	if options.MessageChannel == nil {
		messageCh = make(chan ConsumerMessage, 10)
	}

	if options.RetryEnable {
		usingTopic := ""
		if options.Topic != "" {
			usingTopic = options.Topic
		} else if len(options.Topics) > 0 {
			usingTopic = options.Topics[0]
		}
		tn, err := internal.ParseTopicName(usingTopic)
		if err != nil {
			return nil, err
		}

		topicName := internal.TopicNameWithoutPartitionPart(tn)

		retryTopic := topicName + "-" + options.SubscriptionName + RetryTopicSuffix
		dlqTopic := topicName + "-" + options.SubscriptionName + DlqTopicSuffix

		oldRetryTopic := tn.Domain + "://" + tn.Namespace + "/" + options.SubscriptionName + RetryTopicSuffix
		oldDlqTopic := tn.Domain + "://" + tn.Namespace + "/" + options.SubscriptionName + DlqTopicSuffix

		// Check for old topic naming format.
		// When DLQ policy is not provided, check both old topics for backward compatibility.
		checkTopicIsExists := func(topic string) bool {
			r, err := client.lookupService.GetPartitionedTopicMetadata(topic)
			return err == nil && r != nil && r.Partitions > 0
		}
		resolveTopic := func(current, old, defaultTopic string) string {
			if current != "" {
				return current
			}
			if checkTopicIsExists(old) {
				return old
			}
			return defaultTopic
		}
		if options.DLQ == nil {
			options.DLQ = &DLQPolicy{
				MaxDeliveries: MaxReconsumeTimes,
			}
		}
		options.DLQ.DeadLetterTopic = resolveTopic(
			options.DLQ.DeadLetterTopic,
			oldDlqTopic,
			dlqTopic,
		)
		options.DLQ.RetryLetterTopic = resolveTopic(
			options.DLQ.RetryLetterTopic,
			oldRetryTopic,
			retryTopic,
		)

		if options.Topic != "" && len(options.Topics) == 0 {
			options.Topics = []string{options.Topic, options.DLQ.RetryLetterTopic}
			options.Topic = ""
		} else if options.Topic == "" && len(options.Topics) > 0 {
			options.Topics = append(options.Topics, options.DLQ.RetryLetterTopic)
		}
	}

	var sourceTopic string
	if options.RetryEnable && len(options.Topics) == 2 && options.Topics[1] == options.DLQ.RetryLetterTopic {
		//	when RetryEnable=true, options.Topic and RetryLetterTopic will be appended to the options.Topics
		//	we need to try to find previous options.Topic from options.Topics
		sourceTopic = options.Topics[0]
	} else {
		sourceTopic = options.Topic
	}
	dlq, err := newDlqRouter(client, options.DLQ, sourceTopic, options.SubscriptionName, options.Name,
		options.BackOffPolicyFunc, client.log)
	if err != nil {
		return nil, err
	}
	rlq, err := newRetryRouter(client, options.DLQ, options.RetryEnable, options.BackOffPolicyFunc, client.log)
	if err != nil {
		dlq.close()
		return nil, err
	}

	// The routers run their own goroutines. If the consumer cannot be created, nothing else owns them, so close them
	// here. Both close() methods are idempotent and non-blocking.
	defer func() {
		if retErr != nil {
			dlq.close()
			rlq.close()
		}
	}()

	// normalize as FQDN topics
	var tns []*internal.TopicName
	// single topic consumer
	if options.Topic != "" || len(options.Topics) == 1 {
		topic := options.Topic
		if topic == "" {
			topic = options.Topics[0]
		}

		if tns, err = validateTopicNames(topic); err != nil {
			return nil, err
		}
		topic = tns[0].Name
		err = addMessageCryptoIfMissing(client, &options, topic)
		if err != nil {
			return nil, err
		}
		return newInternalConsumer(client, options, topic, messageCh, dlq, rlq, false)
	}

	if len(options.Topics) > 1 {
		if tns, err = validateTopicNames(options.Topics...); err != nil {
			return nil, err
		}
		for i := range options.Topics {
			options.Topics[i] = tns[i].Name
		}
		options.Topics = distinct(options.Topics)

		err = addMessageCryptoIfMissing(client, &options, options.Topics)
		if err != nil {
			return nil, err
		}

		return newMultiTopicConsumer(client, options, options.Topics, messageCh, dlq, rlq)
	}

	if options.TopicsPattern != "" {
		tn, err := internal.ParseTopicName(options.TopicsPattern)
		if err != nil {
			return nil, err
		}

		pattern, err := extractTopicPattern(tn)
		if err != nil {
			return nil, err
		}

		err = addMessageCryptoIfMissing(client, &options, tn.Name)
		if err != nil {
			return nil, err
		}

		return newRegexConsumer(client, options, tn, pattern, messageCh, dlq, rlq)
	}

	return nil, newError(InvalidTopicName, "topic name is required for consumer")
}

func newInternalConsumer(client *client, options ConsumerOptions, topic string,
	messageCh chan ConsumerMessage, dlq *dlqRouter, rlq *retryRouter, disableForceTopicCreation bool) (Consumer, error) {
	partitions, err := client.TopicPartitions(topic)
	if err != nil {
		return nil, err
	}

	if len(partitions) > 1 && options.EnableZeroQueueConsumer {
		return nil, pkgerrors.New("ZeroQueueConsumer is not supported for partitioned topics")
	}

	if len(partitions) == 1 && options.EnableZeroQueueConsumer {
		return newZeroConsumer(client, options, partitions[0], messageCh, dlq, rlq, disableForceTopicCreation)
	}

	consumer := &consumer{
		topic:                     topic,
		client:                    client,
		options:                   options,
		disableForceTopicCreation: disableForceTopicCreation,
		messageCh:                 messageCh,
		closeCh:                   make(chan struct{}),
		errorCh:                   make(chan error),
		dlq:                       dlq,
		rlq:                       rlq,
		log:                       client.log.SubLogger(log.Fields{"topic": topic}),
		consumerName:              options.Name,
		metrics:                   client.metrics.GetLeveledMetrics(topic),
	}

	err = consumer.internalTopicSubscribeToPartitions()
	if err != nil {
		return nil, err
	}

	// set up timer to monitor for new partitions being added
	duration := options.AutoDiscoveryPeriod
	if duration <= 0 {
		duration = defaultAutoDiscoveryDuration
	}
	if err = consumer.startPartitionDiscovery(duration); err != nil {
		return nil, err
	}

	consumer.metrics.ConsumersOpened.Inc()
	return consumer, nil
}

// startPartitionDiscovery starts the background partition discovery of a consumer that has just
// subscribed to its partitions. It fails with ConsumerClosed if a partition consumer gave up
// reconnecting and closed this consumer while it was subscribing.
func (c *consumer) startPartitionDiscovery(period time.Duration) error {
	c.discoveryMu.Lock()
	if !c.closing {
		c.stopDiscovery = c.runBackgroundPartitionDiscovery(period)
		c.discoveryMu.Unlock()
		return nil
	}
	cause := c.closeCause
	c.discoveryMu.Unlock()

	// Wait for the concurrent close to finish first, so that no partition consumer is closed by
	// two callers at once. The partition consumers it closed are no longer ready; the ones still
	// ready were stored after it took its snapshot, so close them, and drop them from the
	// partitions gauge, here.
	<-c.closeCh
	closed := 0
	for _, pc := range c.partitionConsumers() {
		if pc.getConsumerState() == consumerReady {
			pc.Close()
			closed++
		}
	}
	c.metrics.ConsumersPartitions.Sub(float64(closed))

	msg := "consumer was closed while subscribing to the partitions"
	if cause != nil {
		msg += ": " + cause.Error()
	}
	return &Error{
		msg:    fmt.Sprintf("%s: %s", msg, getResultStr(ConsumerClosed)),
		result: ConsumerClosed,
		cause:  cause,
	}
}

// Name returns the name of consumer.
func (c *consumer) Name() string {
	return c.consumerName
}

func (c *consumer) Pause() {
	c.paused.Store(true)
	for _, pc := range c.partitionConsumers() {
		pc.pause()
	}
}

func (c *consumer) Resume() {
	c.paused.Store(false)
	for _, pc := range c.partitionConsumers() {
		pc.resume()
	}
}

func (c *consumer) Paused() bool {
	return c.paused.Load()
}

func (c *consumer) runBackgroundPartitionDiscovery(period time.Duration) (cancel func()) {
	var wg sync.WaitGroup
	stopDiscoveryCh := make(chan struct{})
	ticker := time.NewTicker(period)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopDiscoveryCh:
				return
			case <-ticker.C:
				c.log.Debug("Auto discovering new partitions")
				c.internalTopicSubscribeToPartitions()
			}
		}
	}()

	return func() {
		ticker.Stop()
		close(stopDiscoveryCh)
		wg.Wait()
	}
}

func (c *consumer) internalTopicSubscribeToPartitions() error {
	partitions, err := c.client.TopicPartitions(c.topic)
	if err != nil {
		return err
	}

	newNumPartitions := len(partitions)

	oldConsumers := c.partitionConsumers()
	oldNumPartitions := len(oldConsumers)

	if oldConsumers != nil {
		if oldNumPartitions == newNumPartitions {
			c.log.Debug("Number of partitions in topic has not changed")
			return nil
		}

		c.log.WithField("old_partitions", oldNumPartitions).
			WithField("new_partitions", newNumPartitions).
			Info("Changed number of partitions in topic")
	}

	newConsumers := make([]*partitionConsumer, newNumPartitions)

	// When for some reason (eg: forced deletion of sub partition) causes oldNumPartitions> newNumPartitions,
	// we need to rebuild the cache of new consumers, otherwise the array will be out of bounds.
	if oldConsumers != nil && oldNumPartitions < newNumPartitions {
		// Copy over the existing consumer instances
		for i := 0; i < oldNumPartitions; i++ {
			newConsumers[i] = oldConsumers[i]
		}
	}

	type ConsumerError struct {
		err       error
		partition int
		consumer  *partitionConsumer
	}

	startPartition := oldNumPartitions
	partitionsToAdd := newNumPartitions - oldNumPartitions

	if partitionsToAdd < 0 {
		partitionsToAdd = newNumPartitions
		startPartition = 0
	}

	var wg sync.WaitGroup
	ch := make(chan ConsumerError, partitionsToAdd)
	wg.Add(partitionsToAdd)

	for partitionIdx := startPartition; partitionIdx < newNumPartitions; partitionIdx++ {
		partitionTopic := partitions[partitionIdx]

		go func(partitionIdx int, partitionTopic string) {
			defer wg.Done()
			opts := newPartitionConsumerOpts(partitionTopic, c.consumerName, partitionIdx, c.options)
			cons, err := newPartitionConsumer(c, c.client, opts, c.messageCh, c.dlq, c.metrics, false)
			ch <- ConsumerError{
				err:       err,
				partition: partitionIdx,
				consumer:  cons,
			}
		}(partitionIdx, partitionTopic)
	}

	go func() {
		wg.Wait()
		close(ch)
	}()

	for ce := range ch {
		if ce.err != nil {
			err = ce.err
		} else {
			newConsumers[ce.partition] = ce.consumer
		}
	}

	if err != nil {
		// Since there were some failures,
		// cleanup all the partitions that succeeded in creating the consumer. The entries below
		// startPartition are the already-running consumers copied from oldConsumers, which are
		// still registered in c.consumers and must stay open.
		for _, pc := range newConsumers[startPartition:] {
			if pc != nil {
				pc.Close()
			}
		}
		return err
	}

	c.consumers.Store(append([]*partitionConsumer(nil), newConsumers...))
	for partitionIdx := startPartition; partitionIdx < newNumPartitions; partitionIdx++ {
		if c.paused.Load() {
			newConsumers[partitionIdx].pause()
		}
		newConsumers[partitionIdx].startDispatcher()
	}
	if newNumPartitions < oldNumPartitions {
		c.metrics.ConsumersPartitions.Set(float64(newNumPartitions))
	} else {
		c.metrics.ConsumersPartitions.Add(float64(partitionsToAdd))
	}
	return nil
}

func newPartitionConsumerOpts(topic, consumerName string, idx int, options ConsumerOptions) *partitionConsumerOpts {

	var nackRedeliveryDelay time.Duration
	if options.NackRedeliveryDelay == 0 {
		nackRedeliveryDelay = defaultNackRedeliveryDelay
	} else {
		nackRedeliveryDelay = options.NackRedeliveryDelay
	}
	return &partitionConsumerOpts{
		topic:                       topic,
		consumerName:                consumerName,
		subscription:                options.SubscriptionName,
		subscriptionType:            options.Type,
		subscriptionInitPos:         options.SubscriptionInitialPosition,
		partitionIdx:                idx,
		priorityLevel:               options.PriorityLevel,
		receiverQueueSize:           options.ReceiverQueueSize,
		nackRedeliveryDelay:         nackRedeliveryDelay,
		nackBackoffPolicy:           options.NackBackoffPolicy,
		nackPrecisionBit:            options.NackPrecisionBit,
		metadata:                    options.Properties,
		subProperties:               options.SubscriptionProperties,
		replicateSubscriptionState:  options.ReplicateSubscriptionState,
		startMessageID:              options.startMessageID,
		startMessageIDInclusive:     options.StartMessageIDInclusive,
		subscriptionMode:            options.SubscriptionMode,
		readCompacted:               options.ReadCompacted,
		interceptors:                options.Interceptors,
		maxReconnectToBroker:        options.MaxReconnectToBroker,
		backOffPolicyFunc:           options.BackOffPolicyFunc,
		keySharedPolicy:             options.KeySharedPolicy,
		schema:                      options.Schema,
		decryption:                  options.Decryption,
		ackWithResponse:             options.AckWithResponse,
		maxPendingChunkedMessage:    options.MaxPendingChunkedMessage,
		expireTimeOfIncompleteChunk: options.ExpireTimeOfIncompleteChunk,
		autoAckIncompleteChunk:      options.AutoAckIncompleteChunk,
		consumerEventListener:       options.EventListener,
		enableBatchIndexAck:         options.EnableBatchIndexAcknowledgment,
		ackGroupingOptions:          options.AckGroupingOptions,
		autoReceiverQueueSize:       options.EnableAutoScaledReceiverQueueSize,
		enableZeroQueueConsumer:     options.EnableZeroQueueConsumer,
		// Internal consumers of a multi-topic or regex subscription also share a channel.
		sharedMessageChannel: options.MessageChannel != nil || len(options.Topics) > 1 || options.TopicsPattern != "",
	}
}

func (c *consumer) Subscription() string {
	return c.options.SubscriptionName
}

func (c *consumer) Unsubscribe() error {
	return c.unsubscribe(false)
}

func (c *consumer) UnsubscribeForce() error {
	return c.unsubscribe(true)
}

func (c *consumer) unsubscribe(force bool) error {
	consumers := c.partitionConsumers()
	var errMsg string
	for _, consumer := range consumers {
		if err := consumer.unsubscribe(force); err != nil {
			errMsg += fmt.Sprintf("topic %s, subscription %s: %s", consumer.topic, c.Subscription(), err)
		}
	}
	if errMsg != "" {
		return errors.New(errMsg)
	}
	return nil
}

func (c *consumer) GetLastMessageIDs() ([]TopicMessageID, error) {
	consumers := c.partitionConsumers()
	ids := make([]TopicMessageID, 0)
	for _, pc := range consumers {
		id, err := pc.getLastMessageID()
		tm := &topicMessageID{topic: pc.topic, track: id}
		if err != nil {
			return nil, err
		}
		ids = append(ids, tm)
	}
	return ids, nil
}

func (c *consumer) Receive(ctx context.Context) (message Message, err error) {
	for {
		select {
		case <-c.closeCh:
			return nil, newError(ConsumerClosed, "consumer closed")
		case cm, ok := <-c.messageCh:
			if !ok {
				return nil, newError(ConsumerClosed, "consumer closed")
			}
			return cm.Message, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *consumer) AckWithTxn(msg Message, txn Transaction) error {
	msgID := msg.ID()
	consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID)
	if err != nil {
		return err
	}
	return consumer.AckIDWithTxn(msgID, txn)
}

// Chan return the message chan to users
func (c *consumer) Chan() <-chan ConsumerMessage {
	return c.messageCh
}

// Ack the consumption of a single message
func (c *consumer) Ack(msg Message) error {
	return c.AckID(msg.ID())
}

// AckID the consumption of a single message, identified by its MessageID
func (c *consumer) AckID(msgID MessageID) error {
	consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID)
	if err != nil {
		return err
	}
	if c.options.AckWithResponse {
		return consumer.AckIDWithResponse(msgID)
	}
	return consumer.AckID(msgID)
}

func (c *consumer) AckIDList(msgIDs []MessageID) error {
	return ackIDListFromMultiTopics(c.log, msgIDs, func(msgID MessageID) (acker, error) {
		return findPartitionConsumer(c.partitionConsumers(), msgID)
	})
}

// AckCumulative the reception of all the messages in the stream up to (and including)
// the provided message, identified by its MessageID
func (c *consumer) AckCumulative(msg Message) error {
	return c.AckIDCumulative(msg.ID())
}

// AckIDCumulative the reception of all the messages in the stream up to (and including)
// the provided message, identified by its MessageID
func (c *consumer) AckIDCumulative(msgID MessageID) error {
	consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID)
	if err != nil {
		return err
	}
	if c.options.AckWithResponse {
		return consumer.AckIDWithResponseCumulative(msgID)
	}
	return consumer.AckIDCumulative(msgID)
}

// ReconsumeLater mark a message for redelivery after custom delay
func (c *consumer) ReconsumeLater(msg Message, delay time.Duration) {
	c.ReconsumeLaterWithCustomProperties(msg, map[string]string{}, delay)
}

// ReconsumeLaterWithCustomProperties mark a message for redelivery after custom delay with custom properties
func (c *consumer) ReconsumeLaterWithCustomProperties(msg Message, customProperties map[string]string,
	delay time.Duration) {
	if delay < 0 {
		delay = 0
	}

	if !checkMessageIDType(msg.ID()) {
		c.log.Warnf("invalid message id type %T", msg.ID())
		return
	}

	msgID := c.messageID(msg.ID())
	if msgID == nil {
		return
	}

	props := make(map[string]string)
	for k, v := range msg.Properties() {
		props[k] = v
	}

	for k, v := range customProperties {
		props[k] = v
	}

	reconsumeTimes := 1
	if s, ok := props[SysPropertyReconsumeTimes]; ok {
		reconsumeTimes, _ = strconv.Atoi(s)
		reconsumeTimes++
	} else {
		props[SysPropertyRealTopic] = msg.Topic()
		// the legacy key is still written for older readers; see SysPropertyOriginMessageID
		props[SysPropertyOriginMessageID] = msgID.messageID.String()
		props[PropertyOriginMessageID] = msgID.messageID.String()
	}
	props[SysPropertyReconsumeTimes] = strconv.Itoa(reconsumeTimes)
	props[SysPropertyDelayTime] = fmt.Sprintf("%d", int64(delay)/1e6)

	consumerMsg := ConsumerMessage{
		Consumer: c,
		// Copy msgID so that dlq/rlq router can ack this msg after successfully sent to new topic
		Message: &message{
			payLoad:     msg.Payload(),
			key:         msg.Key(),
			orderingKey: msg.OrderingKey(),
			properties:  props,
			eventTime:   msg.EventTime(),
			msgID:       msgID,
		},
	}
	// The routers stop reading their channels once the consumer is closed, so
	// a send must not outlive the consumer, or the caller blocks forever.
	if uint32(reconsumeTimes) > c.dlq.policy.MaxDeliveries {
		select {
		case c.dlq.Chan() <- consumerMsg:
			c.metrics.DlqCounter.Inc()
		case <-c.closeCh:
			c.log.WithField("msgID", msgID).Warn("Consumer is closed, the message is not sent to the DLQ")
		}
	} else {
		select {
		case c.rlq.Chan() <- RetryMessage{
			consumerMsg: consumerMsg,
			producerMsg: ProducerMessage{
				Payload:      msg.Payload(),
				Key:          msg.Key(),
				OrderingKey:  msg.OrderingKey(),
				Properties:   props,
				DeliverAfter: delay,
				EventTime:    msg.EventTime(),
			},
		}:
		case <-c.closeCh:
			c.log.WithField("msgID", msgID).Warn("Consumer is closed, the message is not sent to the retry letter topic")
		}
	}
}

func (c *consumer) Nack(msg Message) {
	if !checkMessageIDType(msg.ID()) {
		c.log.Warnf("invalid message id type %T", msg.ID())
		return
	}
	if c.options.EnableDefaultNackBackoffPolicy || c.options.NackBackoffPolicy != nil {
		mid := c.messageID(msg.ID())
		if mid == nil {
			return
		}

		if mid.consumer != nil {
			mid.NackByMsg(msg)
			return
		}
		if consumer, err := findPartitionConsumer(c.partitionConsumers(), mid); err == nil {
			consumer.NackMsg(msg)
		}
		return
	}

	c.NackID(msg.ID())
}

func (c *consumer) NackID(msgID MessageID) {
	if consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID); err == nil {
		consumer.NackID(msgID)
	}
}

func (c *consumer) Close() {
	c.closeWithCause(nil)
}

// closeWithCause closes the consumer and notifies any ConsumerCloseInterceptor
// with the supplied cause. The hook fires exactly once per consumer; the cause
// is captured by the goroutine that wins closeOnce so concurrent callers cannot
// race the value.
func (c *consumer) closeWithCause(err error) {
	c.closeOnce.Do(func() {
		c.discoveryMu.Lock()
		c.closing = true
		c.closeCause = err
		stopDiscovery := c.stopDiscovery
		c.discoveryMu.Unlock()
		if stopDiscovery != nil {
			stopDiscovery()
		}

		var wg sync.WaitGroup
		consumers := c.partitionConsumers()
		for i := range consumers {
			wg.Add(1)
			go func(pc *partitionConsumer) {
				defer wg.Done()
				pc.Close()
			}(consumers[i])
		}
		wg.Wait()
		c.closeMu.Lock()
		close(c.closeCh)
		c.closeMu.Unlock()
		c.client.handlers.Del(c)
		// The internal consumers of a multi-topic or regex consumer (created with
		// disableForceTopicCreation) share the routers with their siblings, and the
		// parent consumer closes them. Closing them here would stop retry and DLQ
		// routing for the internal consumers that are still open.
		if !c.disableForceTopicCreation {
			c.dlq.close()
			c.rlq.close()
		}
		c.metrics.ConsumersClosed.Inc()
		c.metrics.ConsumersPartitions.Sub(float64(len(consumers)))
		c.options.Interceptors.OnConsumerClose(c, err)
	})
}

func (c *consumer) Seek(msgID MessageID) error {
	consumers := c.partitionConsumers()

	if len(consumers) > 1 {
		return newError(SeekFailed, "for partition topic, seek command should perform on the individual partitions")
	}

	var consumer *partitionConsumer
	if len(consumers) == 1 && msgID.PartitionIdx() == -1 {
		// EarliestMessageID() and LatestMessageID() use -1 as the partition index.
		// There is only one partition consumer here, so that is the one to seek.
		consumer = consumers[0]
	} else {
		var err error
		if consumer, err = findPartitionConsumer(consumers, msgID); err != nil {
			return err
		}
	}
	// Hold the seek lock until the seek returns: a failed seek resumes the dispatcher, which
	// must not release the pause of another seek of the same partition that is still pending.
	consumer.seekMu.Lock()
	defer consumer.seekMu.Unlock()
	consumer.pauseDispatchMessage()
	drained := c.drainMessagesForSeek()

	err := consumer.Seek(msgID)
	if err != nil {
		// The cursor was not moved, so the queued messages are still valid. They are restored
		// before dispatching resumes, so that the dispatcher cannot fill the channel meanwhile.
		c.restoreMessageCh(drained)
		consumer.resumeDispatchMessage()
	}
	return err
}

func (c *consumer) SeekByTime(time time.Time) error {
	var errs error
	consumers := c.partitionConsumers()

	// The partitions are locked in the same order by every caller, so concurrent seeks cannot deadlock.
	for _, cons := range consumers {
		cons.seekMu.Lock()
	}
	defer func() {
		for _, cons := range consumers {
			cons.seekMu.Unlock()
		}
	}()
	for _, cons := range consumers {
		cons.pauseDispatchMessage()
	}
	drained := c.drainMessagesForSeek()

	// run SeekByTime on every partition of topic
	var failed []*partitionConsumer
	for _, cons := range consumers {
		if err := cons.SeekByTime(time); err != nil {
			failed = append(failed, cons)
			msg := fmt.Sprintf("unable to SeekByTime for topic=%s subscription=%s", c.topic, c.Subscription())
			errs = pkgerrors.Wrap(newError(SeekFailed, err.Error()), msg)
		}
	}

	if len(failed) > 0 {
		// The cursor of a partition whose seek failed was not moved, so its queued messages are still valid.
		// The messages of the partitions that were sought belong to the old position and stay discarded.
		c.restoreMessageCh(queuedMessagesOf(drained, failed, len(consumers)))
		// Resume only after the restore, so that the dispatchers cannot fill the channel meanwhile.
		for _, cons := range failed {
			cons.resumeDispatchMessage()
		}
	}

	return errs
}

// An application can close its channel as soon as Close returns. Hold closeMu
// while putting back the other consumers' messages, never across the seek RPC.
func (c *consumer) drainMessagesForSeek() []ConsumerMessage {
	c.closeMu.RLock()
	defer c.closeMu.RUnlock()
	select {
	case <-c.closeCh:
		return nil
	default:
	}
	return drainMessagesForSeek(c.messageCh, c)
}

// drainMessageCh removes the messages buffered at entry without blocking and returns them, so it cannot
// hang when another goroutine receives from the channel at the same time. The count taken at entry bounds
// the loop, so it also ends on a closed channel, whose receive is always ready.
func drainMessageCh(ch <-chan ConsumerMessage) []ConsumerMessage {
	var drained []ConsumerMessage
	for n := len(ch); n > 0; n-- {
		select {
		case cm := <-ch:
			drained = append(drained, cm)
		default:
			return drained
		}
	}
	return drained
}

// restoreMessageCh puts the messages removed by drainMessageCh back in their original order. The dispatchers
// are paused, so the channel has room for them unless another consumer sharing it filled it in the meantime;
// those messages are negatively acknowledged to get them redelivered instead of losing them. When the consumer
// was closed in the meantime nothing is sent, as the application may already have closed its own channel; the
// unacknowledged messages are redelivered to the next consumer of the subscription.
func (c *consumer) restoreMessageCh(msgs []ConsumerMessage) {
	for _, cm := range msgs {
		sent, closed := c.trySendToMessageCh(cm)
		if closed {
			return
		}
		if !sent && cm.Consumer != nil {
			cm.Consumer.Nack(cm.Message)
		}
	}
}

// trySendToMessageCh sends cm to the application channel without blocking. It reports whether cm was sent and
// whether the consumer is closed: once Close has returned the application may close its own MessageChannel, so
// no send may happen after that. closeMu orders every send before the close of closeCh.
func (c *consumer) trySendToMessageCh(cm ConsumerMessage) (sent, closed bool) {
	c.closeMu.RLock()
	defer c.closeMu.RUnlock()
	select {
	case <-c.closeCh:
		return false, true
	default:
	}
	// A failed seek must not take a slot another consumer is about to restore.
	writers := lockMessageChannel(c.messageCh)
	defer writers.unlock(c.messageCh)
	select {
	case c.messageCh <- cm:
		return true, false
	default:
		return false, false
	}
}

// queuedMessagesOf returns the messages of msgs that were dispatched by one of the given partition consumers.
func queuedMessagesOf(msgs []ConsumerMessage, partitions []*partitionConsumer, total int) []ConsumerMessage {
	if len(partitions) == total {
		return msgs
	}
	var kept []ConsumerMessage
	for _, cm := range msgs {
		for _, pc := range partitions {
			if cm.Message.ID().PartitionIdx() == pc.partitionIdx {
				kept = append(kept, cm)
				break
			}
		}
	}
	return kept
}

func findPartitionConsumer(consumers []*partitionConsumer, msgID MessageID) (*partitionConsumer, error) {
	partition := int(msgID.PartitionIdx())
	if len(consumers) == 1 && consumers[0].isNonPartitionedTopicMessageID(msgID) {
		return consumers[0], nil
	}
	if partition < 0 || partition >= len(consumers) {
		return nil, fmt.Errorf("invalid partition index %d expected a partition between [0-%d]",
			partition, len(consumers)-1)
	}
	return consumers[partition], nil
}

func (c *consumer) partitionConsumers() []*partitionConsumer {
	v := c.consumers.Load()
	if v == nil {
		return nil
	}
	// The slice stored in c.consumers is published via copy-on-write.
	// Callers must treat the returned slice as immutable.
	return v.([]*partitionConsumer)
}

func (c *consumer) hasNext() bool {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // Make sure all paths cancel the context to avoid context leak

	consumers := c.partitionConsumers()

	var wg sync.WaitGroup
	wg.Add(len(consumers))

	hasNext := make(chan bool)
	for _, pc := range consumers {
		go func() {
			defer wg.Done()
			if pc.hasNext() {
				select {
				case hasNext <- true:
				case <-ctx.Done():
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(hasNext) // Close the channel after all goroutines have finished
	}()

	// Wait for either a 'true' result or for all goroutines to finish
	for hn := range hasNext {
		if hn {
			return true
		}
	}

	return false
}

func (c *consumer) setLastDequeuedMsg(msgID MessageID) error {
	consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID)
	if err != nil {
		return err
	}
	consumer.lastDequeuedMsg = toTrackingMessageID(msgID)
	return nil
}

var r = &random{
	R: rand.New(rand.NewSource(time.Now().UnixNano())),
}

type random struct {
	sync.Mutex
	R *rand.Rand
}

func generateRandomName() string {
	r.Lock()
	defer r.Unlock()
	chars := "abcdefghijklmnopqrstuvwxyz"
	bytes := make([]byte, 5)
	for i := range bytes {
		bytes[i] = chars[r.R.Intn(len(chars))]
	}
	return string(bytes)
}

func distinct(fqdnTopics []string) []string {
	set := make(map[string]struct{})
	uniques := make([]string, 0, len(fqdnTopics))
	for _, topic := range fqdnTopics {
		if _, ok := set[topic]; !ok {
			set[topic] = struct{}{}
			uniques = append(uniques, topic)
		}
	}
	return uniques
}

func toProtoSubType(st SubscriptionType) pb.CommandSubscribe_SubType {
	switch st {
	case Exclusive:
		return pb.CommandSubscribe_Exclusive
	case Shared:
		return pb.CommandSubscribe_Shared
	case Failover:
		return pb.CommandSubscribe_Failover
	case KeyShared:
		return pb.CommandSubscribe_Key_Shared
	}

	return pb.CommandSubscribe_Exclusive
}

func toProtoInitialPosition(p SubscriptionInitialPosition) pb.CommandSubscribe_InitialPosition {
	switch p {
	case SubscriptionPositionLatest:
		return pb.CommandSubscribe_Latest
	case SubscriptionPositionEarliest:
		return pb.CommandSubscribe_Earliest
	}

	return pb.CommandSubscribe_Latest
}

func (c *consumer) messageID(msgID MessageID) *trackingMessageID {
	if _, err := findPartitionConsumer(c.partitionConsumers(), msgID); err != nil {
		return nil
	}
	return toTrackingMessageID(msgID)
}

func addMessageCryptoIfMissing(client *client, options *ConsumerOptions, topics interface{}) error {
	// decryption is enabled, use default messagecrypto if not provided
	if options.Decryption != nil && options.Decryption.MessageCrypto == nil {
		messageCrypto, err := crypto.NewDefaultMessageCrypto("decrypt",
			false,
			client.log.SubLogger(log.Fields{"topic": topics}))
		if err != nil {
			return err
		}
		options.Decryption.MessageCrypto = messageCrypto
	}
	return nil
}
