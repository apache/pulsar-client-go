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

// Package pulsarv5 is the Apache Pulsar V5 client API, for scalable topics.
//
// A scalable topic, named topic://<tenant>/<namespace>/<name>, is made of segments that the broker
// splits and merges as its load changes. The client follows these changes, so an application sees
// a single topic, and the messages of a key stay in order across them. A regular persistent://
// topic can be used too, through the migration bridge.
//
// The package lives in the directory pulsar/v5 and is named pulsarv5.
//
// # Client
//
// NewClient creates a Client from ClientOptions. It connects to the brokers when it needs to, and
// one Client serves all the producers and consumers of an application. Client.Close closes them
// all. Each blocking call takes a context, whose deadline and cancellation bound the call.
//
// # Producer
//
// NewProducer creates a Producer[T], which encodes the values of type T with a Schema[T], such as
// StringSchema or one that JSONSchema returns. Send publishes a message and waits until the broker
// has it; SendAsync returns at once and passes the outcome to a callback; Flush waits for the
// pending sends. The key of a message routes it to a segment, and the messages of a key are
// published in the order they were sent, also across splits and merges.
//
//	p, err := pulsarv5.NewProducer(ctx, client, pulsarv5.StringSchema(),
//		pulsarv5.ProducerOptions{Topic: "topic://public/default/orders"})
//	if err != nil {
//		return err
//	}
//	defer p.Close()
//	id, err := p.Send(ctx, &pulsarv5.ProducerMessage[string]{Key: "order-42", Value: "paid"})
//
// # Queue consumer
//
// SubscribeQueue creates a QueueConsumer[T], which shares the messages of a subscription with the
// other consumers of that subscription, with no ordering guarantee. Receive returns the next
// message; Ack acknowledges it, and Nack has it redelivered later. A DeadLetterPolicy forwards the
// messages that keep failing to a dead-letter topic.
//
//	q, err := pulsarv5.SubscribeQueue(ctx, client, pulsarv5.StringSchema(),
//		pulsarv5.QueueConsumerOptions{Topic: "topic://public/default/orders", Subscription: "billing"})
//	if err != nil {
//		return err
//	}
//	defer q.Close()
//	m, err := q.Receive(ctx)
//	if err != nil {
//		return err
//	}
//	// Process m.Value(), then:
//	err = q.Ack(ctx, m.ID())
//
// # Stream consumer
//
// SubscribeStream creates a StreamConsumer[T], which receives the messages of each key in the
// order they were published, also across splits and merges. The topic's controller divides the
// segments of the topic among the consumers of the subscription, so the messages of a key go to
// one consumer at a time: a consumer reads a segment that it owns alone in full, and from a
// segment that it shares with other consumers it receives the messages of the keys assigned to it.
// Receive returns the next message, ReceiveBatch the messages that have arrived, and Messages
// iterates over them.
//
// AckCumulative acknowledges the message with the given id and every message that the consumer
// received before it, on every segment (see StreamConsumer.AckCumulative for the details).
// Acknowledgments are explicit: the consumer never acknowledges anything on the application's
// behalf, Close included, and the messages that it received but that were not acknowledged are
// redelivered.
//
// When the controller moves a segment to other consumers, as when a consumer joins or leaves the
// subscription, or changes whether the consumer shares it, the consumer stops taking messages from
// the segment at once. It releases the segment only once the application has acknowledged every
// message that the segment had already put into the consumer's queue, including the ones that the
// application has not received yet, which keeps each key in order across the move. A consumer that
// stops acknowledging therefore holds up the rebalance of its segments: it logs a warning about
// every 10 seconds while it waits, and applies no newer assignment until the move completes. A
// consumer that joins while another one still holds a segment assigned to it waits for the
// segment, and SubscribeStream fails with ErrConsumerBusy if the wait outlasts the client's
// operation timeout.
//
//	s, err := pulsarv5.SubscribeStream(ctx, client, pulsarv5.StringSchema(),
//		pulsarv5.StreamConsumerOptions{Topic: "topic://public/default/orders", Subscription: "shipping"})
//	if err != nil {
//		return err
//	}
//	defer s.Close()
//	ms, err := s.ReceiveBatch(ctx, 100)
//	if err != nil {
//		return err
//	}
//	// Process the values of ms in order, then acknowledge them all:
//	err = s.AckCumulative(ctx, ms[len(ms)-1].ID())
//
// # Namespace subscription
//
// A queue or a stream consumer can subscribe to a namespace instead of a topic (PIP-468): set the
// Namespace option of QueueConsumerOptions or StreamConsumerOptions to a NamespaceSelector, instead
// of Topic. The consumer then receives the messages of every scalable topic of the namespace whose
// properties hold every pair of the selector's PropertyFilters, or of every scalable topic of the
// namespace when there are no filters.
//
// The set of topics is live: the consumer watches the namespace, subscribes to each topic that is
// created in it or starts matching the filters, and detaches from each topic that is deleted or
// stops matching. It runs a consumer of each topic, which never creates the topic, and they all put
// their messages into the one queue of the consumer. A topic whose subscribe fails is retried in
// the background until it is attached or leaves the set. Nothing is acknowledged on the
// application's behalf: a topic that leaves the set is detached without acknowledging anything,
// though the messages that it has already put into the queue are still received, and Close does
// not acknowledge anything either.
//
// Message.Topic returns the topic of each message, such as topic://public/default/orders, and the
// consumer's Topic returns "namespace://" followed by the name of the namespace. The
// acknowledgments follow the topics. AckCumulative of a stream consumer is cross-topic: it
// acknowledges the message with the given id and every message that the consumer received before
// it, on every topic, and skips the topics without a consumer, such as those that have left the
// set. Ack, AckWithTxn and Nack of a queue consumer are per topic: they go to the consumer of the
// topic of the message, which its id names, also once restored by ParseMessageID. An id that does
// not come from a namespace consumer, such as one of a consumer of a single topic, fails
// AckCumulative, Ack and AckWithTxn with ErrInvalidConfiguration, and Nack ignores it.
//
// A namespace subscription needs a pulsar:// or pulsar+ssl:// service URL: with an http:// or
// https:// one, the subscribe fails with ErrInvalidServiceURL. A queue consumer of a namespace has
// no dead-letter topics: a DeadLetterPolicy fails SubscribeQueue with ErrInvalidConfiguration, since
// the dead-letter topic of each topic would be created in the namespace and received in turn.
//
// The subscription starts at InitialPosition on each topic where it is new, including the topics
// created after the consumer subscribed. With the default, SubscriptionPositionLatest, the messages
// published to such a topic before the consumer has attached to it are skipped; use
// SubscriptionPositionEarliest to read each new topic from its start. A namespace that does not
// exist is not an error: the broker does not check it, and the consumer subscribes with no topics.
//
//	q, err := pulsarv5.SubscribeQueue(ctx, client, pulsarv5.StringSchema(),
//		pulsarv5.QueueConsumerOptions{
//			Namespace: &pulsarv5.NamespaceSelector{
//				Name:            "public/default",
//				PropertyFilters: map[string]string{"team": "billing"},
//			},
//			Subscription:    "audit",
//			InitialPosition: pulsarv5.SubscriptionPositionEarliest,
//		})
//	if err != nil {
//		return err
//	}
//	defer q.Close()
//	m, err := q.Receive(ctx)
//	if err != nil {
//		return err
//	}
//	// m.Topic() is the topic of the message; process m.Value(), then:
//	err = q.Ack(ctx, m.ID())
//
// # Checkpoint consumer
//
// NewCheckpointConsumer creates a CheckpointConsumer[T], which reads a topic without a subscription:
// it keeps no cursor on the broker and acknowledges nothing, so it can read only the messages that
// the topic's retention still keeps. Receive, ReceiveBatch and Messages return the messages as the
// stream consumer does, but there is no Ack. Instead, Checkpoint returns the position of the
// messages that the application has received so far, one position for each segment, as an atomic
// snapshot. A message that the consumer has buffered but Receive has not returned yet is not in the
// checkpoint.
//
// Without CheckpointConsumerOptions.ConsumerGroup, the consumer reads every segment of the topic
// itself. It reads a segment that a split or a merge creates only once each of its parents has been
// read to its end, so the messages of a key stay in order across them. With a ConsumerGroup, the
// consumers that share the group, in any process, divide the segments among them through the topic's
// controller. A member reads each segment that it is given on its own, from the start position, so
// the messages of a key are not kept in order across a split or a merge, and no position of the
// group is stored anywhere.
//
// The checkpoint is a value that the application stores itself: Bytes serializes it, in the layout
// of Java V5's CheckpointV5, and ParseCheckpoint reads it back. Passing it as
// CheckpointConsumerOptions.StartPosition resumes after the messages that it covers. A segment that
// the checkpoint holds no position for is read from its first message. EarliestCheckpoint starts
// every segment at its first message. The zero Checkpoint is LatestCheckpoint, which covers the
// segments that exist when the consumer is created: each of them starts after its last message when
// the consumer attaches it, and a segment that a split or a merge creates afterwards is read from
// its first message, with or without a ConsumerGroup. A member of a consumer group attaches a
// segment once the controller assigns it to the member. A segment that existed when the member was
// created and that a rebalance moves to it later starts after its last message at that moment,
// which skips the messages written to it before: a stored checkpoint is the way to resume without a
// gap. A segment created afterwards is read from its first message even when a rebalance moves it,
// so its messages can be delivered again. Checkpoint still answers after Close, so an application
// can close the consumer and then store the final checkpoint.
//
// A message that was published in chunks is delivered once its last chunk arrives, which can be after
// other messages. While it is incomplete, the checkpoint stays before its first chunk, so that it is
// not lost: a consumer that resumes from such a checkpoint receives the messages received since that
// chunk again, and possibly those of the entry right before it. If the last chunk never arrives, the
// consumer discards the incomplete message after up to a minute, and the checkpoint moves on with the
// next message.
//
// In the example, process, store and load stand for the application's own functions:
//
//	c, err := pulsarv5.NewCheckpointConsumer(ctx, client, pulsarv5.StringSchema(),
//		pulsarv5.CheckpointConsumerOptions{
//			Topic:         "topic://public/default/orders",
//			StartPosition: pulsarv5.EarliestCheckpoint(),
//		})
//	if err != nil {
//		return err
//	}
//	defer c.Close()
//	for m, err := range c.Messages(ctx) {
//		if err != nil {
//			return err
//		}
//		v, err := m.Value()
//		if err != nil {
//			return err
//		}
//		process(v)
//		// Store the position, here after every message, to resume after it later:
//		cp := c.Checkpoint()
//		if err := store(cp.Bytes()); err != nil {
//			return err
//		}
//	}
//
// To resume, parse the stored bytes and pass them as the start position:
//
//	saved, err := load()
//	if err != nil {
//		return err
//	}
//	cp, err := pulsarv5.ParseCheckpoint(saved)
//	if err != nil {
//		return err
//	}
//	c, err = pulsarv5.NewCheckpointConsumer(ctx, client, pulsarv5.StringSchema(),
//		pulsarv5.CheckpointConsumerOptions{Topic: "topic://public/default/orders", StartPosition: cp})
//
// # Schemas
//
// A Schema[T] encodes and decodes the values of a topic, and its constructors cover the primitive
// types and structured formats: BytesSchema, StringSchema, BoolSchema, Int8Schema, Int16Schema,
// Int32Schema, Int64Schema, Float32Schema, Float64Schema, JSONSchema, AvroSchema, ProtobufSchema
// and ProtoNativeSchema.
//
// AutoConsumeSchema is for consumers only: it decodes each message into a *GenericRecord with the
// schema the message was written with, which its consumer fetches from the broker the first time
// it sees a schema version of a topic, and keeps for as long as the consumer lives. Value can block
// on that first message, and fails with ErrNotSupported for a writer schema that has no generic
// form, and for KEY_VALUE and Java's date and time writer types when the service URL is http:// or
// https://. NewProducer refuses it with ErrInvalidConfiguration.
//
//	s, err := pulsarv5.SubscribeStream(ctx, client, pulsarv5.AutoConsumeSchema(),
//		pulsarv5.StreamConsumerOptions{Topic: "topic://public/default/orders", Subscription: "audit"})
//	if err != nil {
//		return err
//	}
//	defer s.Close()
//	m, err := s.Receive(ctx)
//	if err != nil {
//		return err
//	}
//	rec, err := m.Value()
//	if err != nil {
//		return err
//	}
//	if rec.SchemaType() == pulsarv5.SchemaTypeAvro {
//		for _, f := range rec.Fields() {
//			v, _ := rec.Field(f.Name)
//			fmt.Println(f.Name, v)
//		}
//	}
//
// # Transactions
//
// A Transaction groups sends and acknowledgments that take effect together when it commits, and
// not at all when it aborts. Client.NewTransaction begins one with a timeout: the broker aborts a
// transaction that is still open when its timeout passes, and the transaction can no longer be
// used. The client looks for the transaction coordinators on the first NewTransaction, which waits
// for one until ctx ends. Transactions need a pulsar:// or pulsar+ssl:// service URL (with an
// http:// or https:// one, NewTransaction fails with ErrInvalidConfiguration), and brokers that
// enable them and run the scalable-topics transaction coordinator (PIP-473). Against a broker that
// does not support that coordinator, NewTransaction fails with ErrNotSupported: the coordinator of
// regular topics cannot commit the segments of a scalable topic, so there is no fallback to it. A
// broker that supports it but has transactions disabled has no coordinator to offer, and
// NewTransaction waits until ctx ends. On brokers before 5.1.0, a producer that mixes plain and
// transactional sends on a segment can keep reconnecting without completing its sends
// (apache/pulsar#27082).
//
// A message whose ProducerMessage.Transaction is set is part of the transaction: consumers receive
// it once the transaction commits, and never if it aborts. A transaction can span the segments of
// several topics, and the segments that a split or a merge creates join it when a send of the
// transaction reaches them. QueueConsumer.AckWithTxn and StreamConsumer.AckCumulativeWithTxn
// acknowledge messages in a transaction, and the acknowledgments take effect when it commits.
// Unlike Ack and AckCumulative, they are not grouped: they wait for the broker to record the
// acknowledgments, and fail with its error, or when they cannot record the acknowledgment of a
// message that can be redelivered, as when the consumer of its segment is lost.
//
// Commit a transaction only once all its sends and acknowledgments have succeeded; otherwise abort
// it, and retry the work in a new transaction. A send has completed once Send has returned or its
// SendAsync callback has run, both of which Flush waits for. Commit cannot check this for the
// application: it does not wait for a send that the producer still holds, as while it creates the
// producer of a segment, and it fails on its own, with ErrTransactionConflict and the transaction in
// TransactionStateError, only for a send or an acknowledgment that failed after the transaction
// recorded it, also while Commit waits for it, as does a send in flight on a segment that a split or
// a merge seals. One that failed before, as when adding its segment to the transaction failed,
// leaves the transaction open.
//
// Abort ends a transaction in TransactionStateError on the coordinator at once, rather than when it
// times out. Commit and Abort fail with ErrTransactionConflict for a transaction that has ended, or
// that the coordinator refused to commit or abort. They wait for the sends and acknowledgments in
// flight for up to the client's operation timeout: if those outlast it, they fail with ErrTimeout,
// and an open transaction can then no longer be used (TransactionStateTimedOut). A Commit or an
// Abort whose ctx ends while it waits for the coordinator leaves the outcome unknown: the
// transaction stays committing or aborting, a later Commit or Abort fails with
// ErrTransactionConflict, and the broker aborts the transaction when its timeout passes, unless the
// commit or the abort took effect.
//
// When a transaction aborts, the broker redelivers the messages that were acknowledged in it one
// by one: those of a queue consumer, and those of the segments that a stream consumer shares with
// other consumers. The messages that a stream consumer acknowledged cumulatively in the
// transaction, on a segment that it owns alone, are not redelivered until the consumer of the
// segment reconnects, and neither are those whose work was in the transaction but whose
// acknowledgment was not, since a stream consumer redelivers nothing on its own. A later cumulative
// acknowledgment would cover them, without their work ever being committed. So once a transaction
// that holds the work of messages that a StreamConsumer delivered ends without committing, as when
// it aborts or times out, close the StreamConsumer and subscribe again before acknowledging
// anything else.
//
// In the example, q is a QueueConsumer[string] of the input topic, p a Producer[string] of the
// output topic, and transform stands for the application's own function:
//
//	m, err := q.Receive(ctx)
//	if err != nil {
//		return err
//	}
//	v, err := m.Value()
//	if err != nil {
//		return err
//	}
//	txn, err := client.NewTransaction(ctx, time.Minute)
//	if err != nil {
//		q.Nack(m.ID()) // process m again later
//		return err
//	}
//	_, err = p.Send(ctx, &pulsarv5.ProducerMessage[string]{Key: m.Key(), Value: transform(v), Transaction: txn})
//	if err == nil {
//		err = q.AckWithTxn(ctx, m.ID(), txn)
//	}
//	if err == nil {
//		err = txn.Commit(ctx)
//	}
//	if err != nil {
//		// Abort, so that none of the work takes effect, and process m again later. The abort
//		// redelivers m only if AckWithTxn recorded it, so nack m as well.
//		_ = txn.Abort(ctx)
//		q.Nack(m.ID())
//		return err
//	}
//
// # Errors
//
// The errors of the package have a category, which errors.Is matches against the Err* sentinels,
// such as ErrNotFound or ErrTimeout; errors.As finds the *Error that carries the category, a
// message and the cause. The exceptions are the context errors that a call returns when its ctx
// ends.
//
//	if errors.Is(err, pulsarv5.ErrNotFound) {
//		// The topic does not exist and cannot be created.
//	}
//
// The client retries transient failures itself, such as a lost connection or a segment that is
// sealed under a send, and reports them only once its retries are exhausted.
package pulsarv5
