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
	"sync"
	"testing"
	"time"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const txnTimeout = 10 * time.Minute

func TestTxn_TCClient(t *testing.T) {
	//1. Prepare: create PulsarClient and init transaction coordinator client.
	topic := newTopicName()
	sub := "my-sub"
	tc, client := createClientWithTC(t)
	//2. Prepare: create Topic and Subscription.
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
	})
	assert.NoError(t, err)
	//3. Test newTransaction, addSubscriptionToTxn, addPublishPartitionToTxn
	//Create a transaction1 and add subscription and publish topic to the transaction.
	id1, err := tc.newTransaction(3 * time.Minute)
	assert.NoError(t, err)
	err = tc.addSubscriptionToTxn(id1, topic, sub)
	assert.NoError(t, err)
	err = tc.addPublishPartitionToTxn(id1, []string{topic})
	assert.NoError(t, err)
	//4. Verify the transaction1 stats
	stats, err := transactionStats(id1)
	assert.NoError(t, err)
	assert.Equal(t, "OPEN", stats["status"])
	producedPartitions := stats["producedPartitions"].(map[string]any)
	ackedPartitions := stats["ackedPartitions"].(map[string]any)
	_, ok := producedPartitions[topic]
	assert.True(t, ok)
	temp, ok := ackedPartitions[topic]
	assert.True(t, ok)
	subscriptions := temp.(map[string]any)
	_, ok = subscriptions[sub]
	assert.True(t, ok)
	//5. Test End transaction
	//Create transaction2 and Commit the transaction.
	id2, err := tc.newTransaction(3 * time.Minute)
	assert.NoError(t, err)
	//6. Verify the transaction2 stats
	stats2, err := transactionStats(id2)
	assert.NoError(t, err)
	assert.Equal(t, "OPEN", stats2["status"])
	err = tc.endTxn(context.Background(), id2, pb.TxnAction_COMMIT)
	assert.NoError(t, err)
	stats2, err = transactionStats(id2)
	//The transaction will be removed from txnMeta. Therefore, it is expected that stats2 is zero
	if err == nil {
		assert.Equal(t, "COMMITTED", stats2["status"])
	} else {
		assert.Equal(t, err.Error(), "http error status code: 404")
	}
	consumer.Close()
	tc.close()
	client.Close()
}

// Test points:
//	1. Abort and commit txn.
//		1. Do nothing, just open a transaction and then commit it or abort it.
//		The operations of committing/aborting txn should success at the first time and fail at the second time.
//	2. The internal API, registerSendOrAckOp and endSendOrAckOp
//		1. Register 4 operation but only end 3 operations, the transaction can not be committed or aborted.
//		2. Register 3 operation and end 3 operation the transaction can be committed and aborted.
//		3. Register an operation and end the operation with an error,
//		and then the state of the transaction should be replaced to errored.
//	3. The internal API, registerAckTopic and registerProducerTopic
//		1. Register ack topic and send topic, and call http request to get the stats of the transaction
//		to do verification.

// Test abort and commit txn
func TestTxn_ImplCommitOrAbort(t *testing.T) {
	tc, _ := createClientWithTC(t)
	//1. Open a transaction and then commit it.
	//The operations of committing txn1 should success at the first time and fail at the second time.
	txn1 := createTxn(tc, t)
	err := txn1.Commit(context.Background())
	require.Nil(t, err, fmt.Sprintf("Failed to commit the transaction %d:%d\n", txn1.txnID.MostSigBits,
		txn1.txnID.LeastSigBits))
	txn1.state.Store(int32(TxnOpen))
	txn1.opsFlow <- true
	err = txn1.Commit(context.Background())
	assert.Equal(t, err.(*Error).Result(), TransactionNoFoundError)
	assert.Equal(t, txn1.GetState(), TxnError)
	//2. Open a transaction and then abort it.
	//The operations of aborting txn2 should success at the first time and fail at the second time.
	id2, err := tc.newTransaction(txnTimeout)
	require.Nil(t, err, "Failed to create a transaction")
	txn2 := newTransaction(*id2, tc, txnTimeout)
	err = txn2.Abort(context.Background())
	require.Nil(t, err, fmt.Sprintf("Failed to abort the transaction %d:%d\n",
		id2.MostSigBits, id2.LeastSigBits))
	txn2.state.Store(int32(TxnOpen))
	txn2.opsFlow <- true
	err = txn2.Abort(context.Background())
	assert.Equal(t, err.(*Error).Result(), TransactionNoFoundError)
	assert.Equal(t, txn1.GetState(), TxnError)
	err = txn2.registerSendOrAckOp()
	assert.Equal(t, err.(*Error).Result(), InvalidStatus)
	err = txn1.registerSendOrAckOp()
	assert.Equal(t, err.(*Error).Result(), InvalidStatus)
}

// Test the internal API including the registerSendOrAckOp and endSendOrAckOp.
func TestTxn_RegisterOpAndEndOp(t *testing.T) {
	tc, _ := createClientWithTC(t)
	//1. Register 4 operation but only end 3 operations, the transaction can not be committed or aborted.
	res := registerOpAndEndOp(t, tc, 4, 3, nil, true)
	assert.Equal(t, res.(*Error).Result(), TimeoutError)
	res = registerOpAndEndOp(t, tc, 4, 3, nil, false)
	assert.Equal(t, res.(*Error).Result(), TimeoutError)

	//2. Register 3 operation and end 3 operation the transaction can be committed and aborted.
	res = registerOpAndEndOp(t, tc, 3, 3, nil, true)
	assert.Nil(t, res)
	res = registerOpAndEndOp(t, tc, 3, 3, nil, false)
	assert.Nil(t, res)
	//3. Register an operation and end the operation with an error,
	// and then the state of the transaction should be replaced to errored:
	// the transaction cannot be committed, but can be aborted.
	res = registerOpAndEndOp(t, tc, 4, 4, errors.New(""), true)
	assert.Equal(t, res.(*Error).Result(), InvalidStatus)
	res = registerOpAndEndOp(t, tc, 4, 4, errors.New(""), false)
	assert.Nil(t, res)
}

// Test the internal API, registerAckTopic and registerProducerTopic
func TestTxn_RegisterTopic(t *testing.T) {
	//1. Prepare: create PulsarClient and init transaction coordinator client.
	topic := newTopicName()
	sub := "my-sub"
	tc, client := createClientWithTC(t)
	//2. Prepare: create Topic and Subscription.
	_, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
	})
	assert.NoError(t, err)
	txn := createTxn(tc, t)
	//3. Create a topic and register topic and subscription.
	err = txn.registerAckTopic(topic, sub)
	require.Nil(t, err, "Failed to register ack topic.")
	err = txn.registerProducerTopic(topic)
	require.Nil(t, err, "Failed to register ack topic.")
	//4. Call http request to get the stats of the transaction to do verification.
	stats2, err := transactionStats(&txn.txnID)
	assert.NoError(t, err)
	topics := stats2["producedPartitions"].(map[string]any)
	subTopics := stats2["ackedPartitions"].(map[string]any)
	assert.NotNil(t, topics[topic])
	assert.NotNil(t, subTopics[topic])
	subs := subTopics[topic].(map[string]any)
	assert.NotNil(t, subs[sub])
}

func registerOpAndEndOp(t *testing.T, tc *transactionCoordinatorClient, rp int, ep int, err error, commit bool) error {
	txn := createTxn(tc, t)
	for i := 0; i < rp; i++ {
		err := txn.registerSendOrAckOp()
		assert.Nil(t, err)
	}
	for i := 0; i < ep; i++ {
		txn.endSendOrAckOp(err)
	}
	if commit {
		err = txn.Commit(context.Background())
	} else {
		err = txn.Abort(context.Background())
	}
	return err
}

func createTxn(tc *transactionCoordinatorClient, t *testing.T) *transaction {
	id, err := tc.newTransaction(txnTimeout)
	require.Nil(t, err, "Failed to create a new transaction.")
	return newTransaction(*id, tc, txnTimeout)
}

func TestTxn_NoTransactionCoordinator(t *testing.T) {
	clientWithNoTC, err := NewClient(ClientOptions{
		URL:                   webServiceURLTLS,
		TLSTrustCertsFilePath: caCertsPath,
		Authentication:        NewAuthenticationTLS(tlsClientCertPath, tlsClientKeyPath),
		EnableTransaction:     false,
	})
	require.Nil(t, err, "Failed to create client.")

	tx, err := clientWithNoTC.NewTransaction(txnTimeout)
	require.Nil(t, tx, "Did not fail creating a new transaction, transaction should be nil")
	require.ErrorIs(t, err, ErrClientTransactionsNotEnabled)
}

// createClientWithTC creates a new client with a transaction coordinator client to send request
func createClientWithTC(t *testing.T) (*transactionCoordinatorClient, *client) {
	c, err := NewClient(ClientOptions{
		URL:                   webServiceURLTLS,
		TLSTrustCertsFilePath: caCertsPath,
		Authentication:        NewAuthenticationTLS(tlsClientCertPath, tlsClientKeyPath),
		EnableTransaction:     true,
	})
	require.Nil(t, err, "Failed to create client.")

	return c.(*client).tcClient, c.(*client)
}

// Validate the behavior of producing and consuming
// messages with and without transactions. It consists of the following steps:
//
// 1. Prepare: Create a PulsarClient and initialize the transaction coordinator client.
// 2. Prepare: Create a topic and a subscription.
// 3. Produce 10 messages with a transaction and 10 messages without a transaction.
// - Expectation: The consumer should be able to receive the 10 messages sent without a transaction,
// but not the 10 messages sent with the transaction.
// 4. Commit the transaction and receive the remaining 10 messages.
// - Expectation: The consumer should be able to receive the 10 messages sent with the transaction.
// 5. Clean up: Close the consumer and producer instances.
//
// The test ensures that the consumer can only receive messages sent with a transaction after it is committed,
// and that it can always receive messages sent without a transaction.
func TestTxn_ConsumeAndProduce(t *testing.T) {
	// Step 1: Prepare - Create PulsarClient and initialize the transaction coordinator client.
	topic := newTopicName()
	sub := "my-sub"
	_, client := createClientWithTC(t)
	// Step 2: Prepare - Create Topic and Subscription.
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
	})
	assert.NoError(t, err)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:       topic,
		SendTimeout: 0,
	})
	assert.NoError(t, err)
	// Step 3: Open a transaction, send 10 messages with the transaction and 10 messages without the transaction.
	// Expectation: We can receive the 10 messages sent without a transaction and
	// cannot receive the 10 messages sent with the transaction.
	txn, err := client.NewTransaction(txnTimeout)
	require.Nil(t, err)
	for i := 0; i < 10; i++ {
		_, err = producer.Send(context.Background(), &ProducerMessage{
			Payload: make([]byte, 1024),
		})
		require.Nil(t, err)
	}
	for i := 0; i < 10; i++ {
		_, err := producer.Send(context.Background(), &ProducerMessage{
			Transaction: txn,
			Payload:     make([]byte, 1024),
		})
		require.Nil(t, err)
	}
	// Attempt to receive and acknowledge the 10 messages sent without a transaction.
	for i := 0; i < 10; i++ {
		msg, _ := consumer.Receive(context.Background())
		assert.NotNil(t, msg)
		err = consumer.Ack(msg)
		assert.Nil(t, err)
	}
	// Create a goroutine to attempt receiving a message and send it to the 'done1' channel.
	done1 := make(chan Message)
	go func() {
		msg, _ := consumer.Receive(context.Background())
		err := consumer.AckID(msg.ID())
		require.Nil(t, err)
		close(done1)
	}()
	// Expectation: The consumer should not receive uncommitted messages.
	select {
	case <-done1:
		require.Fail(t, "The consumer should not receive uncommitted message")
	case <-time.After(time.Second):
	}
	// Step 4: After committing the transaction, we should be able to receive the remaining 10 messages.
	// Acknowledge the rest of the 10 messages with the transaction.
	// Expectation: After committing the transaction, all messages of the subscription will be acknowledged.
	_ = txn.Commit(context.Background())
	txn, err = client.NewTransaction(txnTimeout)
	require.Nil(t, err)
	for i := 0; i < 9; i++ {
		msg, _ := consumer.Receive(context.Background())
		require.NotNil(t, msg)
		err = consumer.AckWithTxn(msg, txn)
		require.Nil(t, err)
	}
	_ = txn.Commit(context.Background())
	<-done1
	consumer.Close()
	consumer, _ = client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
	})
	// Create a goroutine to attempt receiving a message and send it to the 'done1' channel.
	done2 := make(chan Message)
	go func() {
		_, _ = consumer.Receive(context.Background())
		close(done2)
	}()

	// Expectation: The consumer should not receive uncommitted messages.
	select {
	case <-done2:
		require.Fail(t, "The consumer should not receive messages")
	case <-time.After(time.Second):
	}

	// Step 5: Clean up - Close the consumer and producer instances.
	consumer.Close()
	producer.Close()
}

func TestTxn_AckAndSend(t *testing.T) {
	// Prepare: Create PulsarClient and initialize the transaction coordinator client.
	sourceTopic := newTopicName()
	sinkTopic := newTopicName()
	sub := "my-sub"
	_, client := createClientWithTC(t)

	// Prepare: Create source and sink topics and subscriptions.
	sourceConsumer, _ := client.Subscribe(ConsumerOptions{
		Topic:            sourceTopic,
		SubscriptionName: sub,
	})
	sourceProducer, _ := client.CreateProducer(ProducerOptions{
		Topic:       sourceTopic,
		SendTimeout: 0,
	})
	sinkConsumer, _ := client.Subscribe(ConsumerOptions{
		Topic:            sinkTopic,
		SubscriptionName: sub,
	})
	sinkProducer, _ := client.CreateProducer(ProducerOptions{
		Topic:       sinkTopic,
		SendTimeout: 0,
	})

	// Produce 10 messages to the source topic.
	for i := 0; i < 10; i++ {
		_, err := sourceProducer.Send(context.Background(), &ProducerMessage{
			Payload: make([]byte, 1024),
		})
		require.Nil(t, err)
	}

	// Open a transaction and consume messages from the source topic while sending messages to the sink topic.
	txn, err := client.NewTransaction(txnTimeout)
	require.Nil(t, err)

	for i := 0; i < 10; i++ {
		msg, _ := sourceConsumer.Receive(context.Background())
		require.NotNil(t, msg)

		payload := msg.Payload()
		_, err := sinkProducer.Send(context.Background(), &ProducerMessage{
			Transaction: txn,
			Payload:     payload,
		})
		require.Nil(t, err)

		err = sourceConsumer.AckWithTxn(msg, txn)
		require.Nil(t, err)
	}

	// Commit the transaction.
	_ = txn.Commit(context.Background())

	// Verify that the messages are available in the sink topic.
	for i := 0; i < 10; i++ {
		msg, _ := sinkConsumer.Receive(context.Background())
		require.NotNil(t, msg)
		err = sinkConsumer.Ack(msg)
		require.Nil(t, err)
	}

	// Clean up: Close consumers and producers.
	sourceConsumer.Close()
	sourceProducer.Close()
	sinkConsumer.Close()
	sinkProducer.Close()
}

func TestTxn_TransactionAbort(t *testing.T) {
	// Prepare: Create PulsarClient and initialize the transaction coordinator client.
	topic := newTopicName()
	sub := "my-sub"
	_, client := createClientWithTC(t)

	// Prepare: Create Topic and Subscription.
	consumer, _ := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
	})
	producer, _ := client.CreateProducer(ProducerOptions{
		Topic:       topic,
		SendTimeout: 0,
	})

	// Open a transaction and send 10 messages with the transaction.
	txn, err := client.NewTransaction(txnTimeout)
	require.Nil(t, err)

	for i := 0; i < 10; i++ {
		_, err = producer.Send(context.Background(), &ProducerMessage{
			Transaction: txn,
			Payload:     make([]byte, 1024),
		})
		require.Nil(t, err)
	}

	// Abort the transaction.
	require.NoError(t, txn.Abort(context.Background()))

	consumerShouldNotReceiveMessage(t, consumer)

	// Clean up: Close the consumer and producer instances.
	consumer.Close()
	producer.Close()
}

// consumerShouldNotReceiveMessage requires that Receive finds no message within a second: it must
// fail with the deadline error. A message, or any other error, fails the test.
func consumerShouldNotReceiveMessage(t *testing.T, consumer Consumer) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	msg, err := consumer.Receive(ctx)
	require.Nil(t, msg, "The consumer should not receive any messages")
	require.Error(t, err)
	require.True(t, errors.Is(err, context.DeadlineExceeded), "unexpected error: %v", err)
}

func TestTxn_AckChunkMessage(t *testing.T) {
	topic := newTopicName()
	sub := "my-sub"

	// Prepare: Create PulsarClient and initialize the transaction coordinator client.
	_, client := createClientWithTC(t)

	// Create transaction and register the send operation.
	txn, err := client.NewTransaction(txnTimeout)
	require.Nil(t, err)

	// Create a producer with chunking enabled to send a large message that will be split into chunks.
	producer, err := client.CreateProducer(ProducerOptions{
		Name:            "test",
		Topic:           topic,
		EnableChunking:  true,
		DisableBatching: true,
	})
	require.NoError(t, err)
	require.NotNil(t, producer)
	defer producer.Close()

	// Subscribe to the consumer.
	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:            topic,
		Type:             Exclusive,
		SubscriptionName: sub,
	})
	require.NoError(t, err)
	defer consumer.Close()

	// Send a large message that will be split into chunks.
	msgID, err := producer.Send(context.Background(), &ProducerMessage{
		Transaction: txn,
		Payload:     createTestMessagePayload(_brokerMaxMessageSize),
	})
	require.NoError(t, err)
	_, ok := msgID.(*chunkMessageID)
	require.True(t, ok, fmt.Sprintf("Expected message ID of type *chunkMessageID, got type %T", msgID))

	err = txn.Commit(context.Background())
	require.Nil(t, err)

	// Receive the message using a new transaction and ack it.
	txn2, err := client.NewTransaction(txnTimeout)
	require.Nil(t, err)
	message, err := consumer.Receive(context.Background())
	require.Nil(t, err)

	err = consumer.AckWithTxn(message, txn2)
	require.Nil(t, err)

	_ = txn2.Abort(context.Background())

	// Close the consumer to simulate reconnection and receive the same message again.
	consumer.Close()

	// Subscribe to the consumer again.
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topic,
		Type:             Exclusive,
		SubscriptionName: sub,
	})
	require.Nil(t, err)
	message, err = consumer.Receive(context.Background())
	require.Nil(t, err)
	require.NotNil(t, message)

	// Create a new transaction and ack the message again.
	txn3, err := client.NewTransaction(txnTimeout)
	require.Nil(t, err)

	err = consumer.AckWithTxn(message, txn3)
	require.Nil(t, err)

	// Commit the third transaction.
	err = txn3.Commit(context.Background())
	require.Nil(t, err)

	// Close the consumer again.
	consumer.Close()

	// Subscribe to the consumer again and verify that no message is received.
	consumer, err = client.Subscribe(ConsumerOptions{
		Topic:            topic,
		Type:             Exclusive,
		SubscriptionName: sub,
	})
	require.Nil(t, err)
	consumerShouldNotReceiveMessage(t, consumer)
}

func TestTxn_ConnReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	topic := newTopicName()
	_, cli := createClientWithTC(t)

	txn, err := cli.NewTransaction(5 * time.Minute)
	assert.NoError(t, err)

	connections := cli.cnxPool.GetConnections()
	for _, conn := range connections {
		conn.Close()
	}

	err = txn.Commit(ctx)
	assert.NoError(t, err)

	txn, err = cli.NewTransaction(5 * time.Minute)
	assert.NoError(t, err) // Assert that the transaction can be opened after the connections are reconnected

	// Start a goroutine to periodically close connections
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(1 * time.Second):
				connections := cli.cnxPool.GetConnections()
				for _, conn := range connections {
					conn.Close()
				}
			}
		}
	}()

	producer, err := cli.CreateProducer(ProducerOptions{
		Topic:       topic,
		SendTimeout: 0,
	})
	assert.NoError(t, err)
	for i := 0; i < 10; i++ {
		_, err := producer.Send(context.Background(), &ProducerMessage{
			Transaction: txn,
			Payload:     make([]byte, 1024),
		})
		require.Nil(t, err)
		time.Sleep(500 * time.Millisecond)
	}
	err = txn.Commit(context.Background())
	assert.NoError(t, err)
}

func TestTxn_txnStateErrorMessage(t *testing.T) {
	expected := "Expected transaction state: TxnOpen, actual: TxnTimeout"
	assert.Equal(t, expected, txnStateErrorMessage(TxnOpen, TxnTimeout))
}

// warmUpTransactionBuffer commits one transactional message on the topic and receives it. On the first
// transaction of a topic, brokers without apache/pulsar#27082 (marked for 5.0.2) hold back the
// transactional send while the transaction buffer takes its first snapshot. The send receipts then
// arrive out of order, the client reconnects, and both batches are written twice. Warming the topic up
// keeps the batched tests below on the path they test.
func warmUpTransactionBuffer(t *testing.T, client *client, producer Producer, consumer Consumer) {
	txn, err := client.NewTransaction(txnTimeout)
	require.NoError(t, err)
	_, err = producer.Send(context.Background(), &ProducerMessage{Transaction: txn, Payload: []byte("warm-up")})
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	msg, err := consumer.Receive(context.Background())
	require.NoError(t, err)
	require.Equal(t, "warm-up", string(msg.Payload()))
	require.NoError(t, consumer.Ack(msg))
}

// newBatchedTxnTestClients creates a warmed-up batching producer and a consumer on a new topic.
func newBatchedTxnTestClients(t *testing.T, client *client) (Producer, Consumer) {
	topic := newTopicName()
	consumer, err := client.Subscribe(ConsumerOptions{Topic: topic, SubscriptionName: "my-sub"})
	require.NoError(t, err)
	t.Cleanup(consumer.Close)
	producer, err := client.CreateProducer(ProducerOptions{
		Topic:                   topic,
		DisableBatching:         false,
		BatchingMaxPublishDelay: 10 * time.Second,
		BatchingMaxMessages:     1000,
	})
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	warmUpTransactionBuffer(t, client, producer, consumer)
	return producer, consumer
}

// sendAsyncResults collects the results of SendAsync calls.
type sendAsyncResults struct {
	wg   sync.WaitGroup
	mu   sync.Mutex
	errs []error
}

func (r *sendAsyncResults) send(producer Producer, msg *ProducerMessage) {
	r.wg.Add(1)
	producer.SendAsync(context.Background(), msg, func(_ MessageID, _ *ProducerMessage, err error) {
		r.mu.Lock()
		r.errs = append(r.errs, err)
		r.mu.Unlock()
		r.wg.Done()
	})
}

func (r *sendAsyncResults) requireAllSucceeded(t *testing.T) {
	r.wg.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, err := range r.errs {
		require.NoError(t, err)
	}
}

// Messages of a transaction and plain messages buffered together must not share a batch: the plain
// ones stay visible when the transaction aborts.
func TestTxn_BatchedAbortKeepsPlainMessages(t *testing.T) {
	// The client is not closed, like the other tests here: closing it races with the creation of the next
	// client on http.DefaultTransport, which getDefaultTransport modifies.
	_, client := createClientWithTC(t)
	for _, tc := range []struct {
		name     string
		txnFirst bool
	}{
		{"txn first", true},
		{"plain first", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer, consumer := newBatchedTxnTestClients(t, client)

			txn, err := client.NewTransaction(txnTimeout)
			require.NoError(t, err)

			results := &sendAsyncResults{}
			sendTxn := func() {
				for i := 0; i < 5; i++ {
					results.send(producer, &ProducerMessage{Transaction: txn, Payload: []byte(fmt.Sprintf("txn-%d", i))})
				}
			}
			sendPlain := func(prefix string) {
				for i := 0; i < 5; i++ {
					results.send(producer, &ProducerMessage{Payload: []byte(fmt.Sprintf("%s-%d", prefix, i))})
				}
			}
			if tc.txnFirst {
				sendTxn()
				sendPlain("plain")
			} else {
				sendPlain("plain")
				sendTxn()
			}
			require.NoError(t, producer.Flush())
			results.requireAllSucceeded(t)

			require.NoError(t, txn.Abort(context.Background()))
			for i := 0; i < 5; i++ {
				_, err := producer.Send(context.Background(),
					&ProducerMessage{Payload: []byte(fmt.Sprintf("after-%d", i))})
				require.NoError(t, err)
			}

			expected := map[string]bool{}
			for i := 0; i < 5; i++ {
				expected[fmt.Sprintf("plain-%d", i)] = true
				expected[fmt.Sprintf("after-%d", i)] = true
			}
			for i := 0; i < 10; i++ {
				msg, err := consumer.Receive(context.Background())
				require.NoError(t, err)
				require.True(t, expected[string(msg.Payload())], "unexpected message %q", msg.Payload())
				delete(expected, string(msg.Payload()))
				require.NoError(t, consumer.Ack(msg))
			}
			require.Empty(t, expected)
			consumerShouldNotReceiveMessage(t, consumer)
		})
	}
}

// A plain batch sent after a commit is not in the committed transaction, so it must be visible.
func TestTxn_BatchedCommitKeepsLaterBatchVisible(t *testing.T) {
	// The client is not closed, like the other tests here: closing it races with the creation of the next
	// client on http.DefaultTransport, which getDefaultTransport modifies.
	_, client := createClientWithTC(t)
	producer, consumer := newBatchedTxnTestClients(t, client)

	txn, err := client.NewTransaction(txnTimeout)
	require.NoError(t, err)
	results := &sendAsyncResults{}
	for i := 0; i < 5; i++ {
		results.send(producer, &ProducerMessage{Transaction: txn, Payload: []byte(fmt.Sprintf("txn-%d", i))})
	}
	require.NoError(t, producer.Flush())
	results.requireAllSucceeded(t)
	require.NoError(t, txn.Commit(context.Background()))

	for i := 0; i < 5; i++ {
		results.send(producer, &ProducerMessage{Payload: []byte(fmt.Sprintf("plain-%d", i))})
	}
	require.NoError(t, producer.Flush())
	results.requireAllSucceeded(t)

	expected := map[string]bool{}
	for i := 0; i < 5; i++ {
		expected[fmt.Sprintf("txn-%d", i)] = true
		expected[fmt.Sprintf("plain-%d", i)] = true
	}
	for i := 0; i < 10; i++ {
		msg, err := consumer.Receive(context.Background())
		require.NoError(t, err)
		require.True(t, expected[string(msg.Payload())], "unexpected or duplicate message %q", msg.Payload())
		delete(expected, string(msg.Payload()))
		require.NoError(t, consumer.Ack(msg))
	}
	require.Empty(t, expected)
	consumerShouldNotReceiveMessage(t, consumer)
}
