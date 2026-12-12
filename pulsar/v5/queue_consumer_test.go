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
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

const (
	queueTestTopic = "topic://public/default/queue"
	queueTestWait  = 5 * time.Second
)

func TestSubscribeQueueValidatesOptions(t *testing.T) {
	// Nothing listens on this address, so a check made after network I/O fails differently.
	c, err := NewClient(ClientOptions{URL: "pulsar://127.0.0.1:1", Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	valid := QueueConsumerOptions{Topic: queueTestTopic, Subscription: "sub"}
	negativeNackDelay := valid
	negativeNackDelay.NackRedeliveryDelay = -time.Second
	tests := []struct {
		name   string
		client *Client
		schema *Schema[string]
		opts   QueueConsumerOptions
	}{
		{name: "nil client", schema: StringSchema(), opts: valid},
		{name: "empty topic", client: c, schema: StringSchema(), opts: QueueConsumerOptions{Subscription: "sub"}},
		{name: "empty subscription", client: c, schema: StringSchema(), opts: QueueConsumerOptions{Topic: queueTestTopic}},
		{name: "nil schema", client: c, opts: valid},
		{name: "negative nack delay", client: c, schema: StringSchema(), opts: negativeNackDelay},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q, err := SubscribeQueue(ctx, tt.client, tt.schema, tt.opts)
			assert.Nil(t, q)
			assert.ErrorIs(t, err, ErrInvalidConfiguration)
		})
	}
}

func TestQueueAckRoutesBySegment(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1, 2}, nil))
	ctx := context.Background()
	onSeg1 := pulsar.NewMessageID(11, 1, -1, 0)
	onSeg2 := pulsar.NewMessageID(22, 2, -1, 0)

	require.NoError(t, q.Ack(ctx, newMessageID(2, onSeg2)))
	q.Nack(newMessageID(1, onSeg1))
	assert.Equal(t, []pulsar.MessageID{onSeg2}, fr.receiver(2).acked())
	assert.Equal(t, []pulsar.MessageID{onSeg1}, fr.receiver(1).nacked())

	// The id of a segment that is not attached, and the zero id, are dropped.
	assert.NoError(t, q.Ack(ctx, newMessageID(9, onSeg1)))
	q.Nack(newMessageID(9, onSeg1))
	assert.NoError(t, q.Ack(ctx, MessageID{}))
	q.Nack(MessageID{})
	assert.NoError(t, q.Ack(ctx, EarliestMessageID()))

	assert.Empty(t, fr.receiver(1).acked())
	assert.Equal(t, []pulsar.MessageID{onSeg2}, fr.receiver(2).acked())
	assert.Equal(t, []pulsar.MessageID{onSeg1}, fr.receiver(1).nacked())
	assert.Empty(t, fr.receiver(2).nacked())

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, q.Ack(cancelled, newMessageID(2, onSeg2)), context.Canceled)
	assert.Len(t, fr.receiver(2).acked(), 1, "an Ack whose ctx has ended is not sent")
}

func TestQueueAckWithTxnRoutesToSegment(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1, 2}, nil))
	ctx := context.Background()
	v4txn := &fakeV4Transaction{}
	txn := &Transaction{v4: v4txn}
	// A Java-style id, with partition index -1, is acknowledged as Ack does, with index 0.
	onSeg2 := pulsar.NewMessageID(22, 2, -1, 0)

	require.NoError(t, q.AckWithTxn(ctx, newMessageID(2, onSeg2), txn))
	got := fr.receiver(2).txnAcked()
	require.Len(t, got, 1)
	assert.Equal(t, batchIndexAckID(segmentAckID(onSeg2)), got[0].id)
	assert.Same(t, v4txn, got[0].txn)
	assert.Empty(t, fr.receiver(2).acked(), "the plain ack is not used")
	assert.Empty(t, fr.receiver(1).txnAcked())

	// The id of a segment that is not in the layout is dropped, as Ack does, and so is a sentinel.
	assert.NoError(t, q.AckWithTxn(ctx, newMessageID(9, onSeg2), txn))
	assert.NoError(t, q.AckWithTxn(ctx, EarliestMessageID(), txn))
	assert.Len(t, fr.receiver(2).txnAcked(), 1)
}

// TestQueueAckWithTxnChecks covers the checks that AckWithTxn makes before it sends anything, in
// their order: the transaction, the id, ctx, the state of the transaction, then the consumer.
func TestQueueAckWithTxnChecks(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
	ctx := testContext(t)
	id := newMessageID(1, pulsar.NewMessageID(11, 1, -1, 0))
	open := &Transaction{v4: &fakeV4Transaction{}}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	assert.ErrorIs(t, q.AckWithTxn(ctx, id, nil), ErrInvalidConfiguration)
	assert.ErrorIs(t, q.AckWithTxn(ctx, id, &Transaction{}), ErrInvalidConfiguration,
		"a Transaction that NewTransaction did not make")
	assert.ErrorIs(t, q.AckWithTxn(ctx, MessageID{}, open), ErrInvalidConfiguration, "the zero id")
	assert.ErrorIs(t, q.AckWithTxn(cancelled, MessageID{}, open), ErrInvalidConfiguration,
		"the arguments are checked before ctx")
	assert.ErrorIs(t, q.AckWithTxn(cancelled, id, open), context.Canceled)
	for _, state := range []pulsar.TxnState{pulsar.TxnCommitting, pulsar.TxnAborting, pulsar.TxnCommitted,
		pulsar.TxnAborted, pulsar.TxnError, pulsar.TxnTimeout} {
		v4txn := &fakeV4Transaction{}
		v4txn.setState(state)
		ended := &Transaction{v4: v4txn}
		assert.ErrorIs(t, q.AckWithTxn(ctx, id, ended), ErrTransactionConflict, "a transaction that is %s", state)
		assert.ErrorIs(t, q.AckWithTxn(cancelled, id, ended), context.Canceled, "ctx is checked before the state")
	}
	assert.Empty(t, fr.receiver(1).txnAcked(), "nothing was sent")

	require.NoError(t, q.Close())
	assert.ErrorIs(t, q.AckWithTxn(ctx, id, open), ErrAlreadyClosed)
	committed := &fakeV4Transaction{}
	committed.setState(pulsar.TxnCommitted)
	assert.ErrorIs(t, q.AckWithTxn(ctx, id, &Transaction{v4: committed}), ErrTransactionConflict,
		"the state of the transaction is checked before the consumer")
}

// TestQueueAckWithTxnSegmentWithoutConsumer acknowledges in a transaction a message of a segment
// whose consumer was lost: the message will be redelivered, so the acknowledgment fails with
// ErrNotConnected, while the segment waits to be subscribed again and while it is, instead of being
// dropped as Ack drops it. It fails the same way for a segment that the newest layout has added and
// that the consumer has not subscribed yet.
func TestQueueAckWithTxnSegmentWithoutConsumer(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
	ctx := testContext(t)
	txn := &Transaction{v4: &fakeV4Transaction{}}
	id := newMessageID(1, pulsar.NewMessageID(11, 1, -1, 0))
	lost := fr.receiver(1)
	waiting, release := fr.hold(1)
	defer release()

	lost.Close() // v4 gave up reconnecting
	require.Eventually(t, func() bool { return !segmentWorks(q, 1) }, queueTestWait, time.Millisecond)
	assert.ErrorIs(t, q.AckWithTxn(ctx, id, txn), ErrNotConnected, "the consumer of the segment is lost")
	<-waiting
	assert.ErrorIs(t, q.AckWithTxn(ctx, id, txn), ErrNotConnected, "the segment is being subscribed again")
	assert.NoError(t, q.Ack(ctx, id), "Ack still drops the id")
	assert.Empty(t, lost.txnAcked())

	release()
	require.Eventually(t, func() bool { return fr.receiver(1) != lost && segmentWorks(q, 1) }, queueTestWait,
		time.Millisecond)
	require.NoError(t, q.AckWithTxn(ctx, id, txn))
	assert.Len(t, fr.receiver(1).txnAcked(), 1, "the new consumer acknowledges the message")

	// The newest layout adds segment 2, which no reconcile has subscribed yet.
	q.offerLayout(queueLayout(2, []int64{1, 2}, nil))
	assert.ErrorIs(t, q.AckWithTxn(ctx, newMessageID(2, pulsar.NewMessageID(22, 1, -1, 0)), txn),
		ErrNotConnected)
}

// TestQueueAckWithTxnConsumerLostDuringAck fails a transactional acknowledgment while the consumer
// of its segment is lost: the failure is returned, as ErrNotConnected, also once the segment has a
// new consumer, since the message will be redelivered.
func TestQueueAckWithTxnConsumerLostDuringAck(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("replaced=%v", replaced), func(t *testing.T) {
			fr := newFakeReceivers()
			q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
			ctx := testContext(t)
			txn := &Transaction{v4: &fakeV4Transaction{}}
			id := newMessageID(1, pulsar.NewMessageID(11, 1, -1, 0))
			lost := fr.receiver(1)
			if !replaced {
				_, release := fr.hold(1)
				defer release()
			}
			v4err := errors.New("consumer state is closed")
			lost.setAckHook(func() error {
				lost.Close()
				require.Eventually(t, func() bool {
					if replaced {
						return fr.receiver(1) != lost && segmentWorks(q, 1)
					}
					return !segmentWorks(q, 1)
				}, queueTestWait, time.Millisecond)
				return v4err
			})

			err := q.AckWithTxn(ctx, id, txn)
			assert.ErrorIs(t, err, ErrNotConnected)
			assert.ErrorIs(t, err, v4err)
		})
	}
	t.Run("consumer closed", func(t *testing.T) {
		fr := newFakeReceivers()
		q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
		r := fr.receiver(1)
		r.setAckHook(func() error {
			require.NoError(t, q.Close())
			return errors.New("consumer state is closed")
		})
		err := q.AckWithTxn(testContext(t), newMessageID(1, pulsar.NewMessageID(11, 1, -1, 0)),
			&Transaction{v4: &fakeV4Transaction{}})
		assert.ErrorIs(t, err, ErrAlreadyClosed)
	})
}

// TestQueueAckWithTxnSegmentLeftLayout drops without an error the transactional acknowledgment of
// a message whose segment left the layout, before or during the acknowledgment: the controller
// prunes a sealed segment only once every subscription has acknowledged all of its messages, and
// deletes its topic, so the message cannot be redelivered.
func TestQueueAckWithTxnSegmentLeftLayout(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{2, 3}, []int64{1}))
	ctx := testContext(t)
	txn := &Transaction{v4: &fakeV4Transaction{}}
	r1, r3 := fr.receiver(1), fr.receiver(3)

	q.onLayout(queueLayout(2, []int64{2, 3}, nil))
	require.Eventually(t, r1.isClosed, queueTestWait, time.Millisecond)
	assert.NoError(t, q.AckWithTxn(ctx, newMessageID(1, pulsar.NewMessageID(11, 1, -1, 0)), txn))
	assert.Empty(t, r1.txnAcked())

	r3.setAckHook(func() error {
		q.onLayout(queueLayout(3, []int64{2}, nil))
		require.Eventually(t, r3.isClosed, queueTestWait, time.Millisecond)
		return errors.New("consumer state is closed")
	})
	assert.NoError(t, q.AckWithTxn(ctx, newMessageID(3, pulsar.NewMessageID(33, 1, -1, 0)), txn),
		"the segment left the layout during the acknowledgment")
}

// segmentWorks reports whether segment id of q has a working consumer.
func segmentWorks[T any](q *QueueConsumer[T], id int64) bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	sc := q.segs[id]
	return sc != nil && sc.recv != nil && !sc.failed
}

func TestSegmentConsumerOptions(t *testing.T) {
	schema := StringSchema().v4Schema()
	policy := constantNackBackoff(3 * time.Second)
	dec := &MessageDecryptionInfo{ConsumerCryptoFailureAction: 1}
	props := map[string]string{"app": "x"}
	o := QueueConsumerOptions{
		Topic:                  queueTestTopic,
		Subscription:           "sub",
		Name:                   "c",
		InitialPosition:        SubscriptionPositionEarliest,
		SubscriptionProperties: props,
		ReceiverQueueSize:      7,
		AckGroupTime:           3 * time.Millisecond,
		MaxAckGroupSize:        5,
		NackRedeliveryDelay:    9 * time.Second,
		NackBackoffPolicy:      policy,
		PriorityLevel:          2,
		Decryption:             dec,
	}
	regular := segment{id: 3, attachTopic: "segment://public/default/queue/0000-7fff-3"}
	legacy := segment{id: 0, attachTopic: "persistent://public/default/queue-partition-0", legacy: true}

	v := segmentConsumerOptions(o, schema, regular)
	assert.Equal(t, regular.attachTopic, v.Topic)
	assert.Equal(t, "sub", v.SubscriptionName)
	assert.Equal(t, pulsar.Shared, v.Type)
	assert.Equal(t, "c-seg-3", v.Name)
	assert.Equal(t, pulsar.SubscriptionPositionEarliest, v.SubscriptionInitialPosition)
	assert.Equal(t, props, v.SubscriptionProperties)
	assert.Nil(t, v.Properties, "only legacy segments are marked as V5-managed")
	assert.Equal(t, 7, v.ReceiverQueueSize)
	assert.True(t, v.EnableBatchIndexAcknowledgment, "Ack acknowledges one message of a batch")
	assert.True(t, v.EnableAutoScaledReceiverQueueSize,
		"the segment consumer charges its prefetched messages to the client's memory limit")
	assert.Equal(t, &pulsar.AckGroupingOptions{MaxTime: 3 * time.Millisecond, MaxSize: 5}, v.AckGroupingOptions)
	assert.Equal(t, 9*time.Second, v.NackRedeliveryDelay)
	require.NotNil(t, v.NackBackoffPolicy)
	assert.Equal(t, 3*time.Second, v.NackBackoffPolicy.Next(1), "the policy gives the delays")
	assert.Equal(t, 2, v.PriorityLevel)
	assert.Same(t, schema, v.Schema)
	assert.Nil(t, v.DLQ, "the V5 consumer handles dead letters itself")
	assert.False(t, v.RetryEnable)
	// v4 writes the MessageCrypto it creates through the options, so each segment needs its own
	// copy of the decryption settings.
	require.NotNil(t, v.Decryption)
	assert.NotSame(t, dec, v.Decryption)
	assert.Equal(t, *dec, *v.Decryption)
	v.SubscriptionProperties["app"] = "changed"
	assert.Equal(t, "x", props["app"], "each segment gets its own copy of the subscription properties")

	l := segmentConsumerOptions(o, schema, legacy)
	assert.Equal(t, map[string]string{"__pulsar.v5.managed": "true"}, l.Properties)
	assert.Equal(t, "c-seg-0", l.Name)
	assert.NotSame(t, v.Decryption, l.Decryption)

	o.Name, o.InitialPosition, o.Decryption = "", SubscriptionPositionLatest, nil
	v = segmentConsumerOptions(o, schema, regular)
	assert.Empty(t, v.Name, "no name is generated when the user sets none")
	assert.Equal(t, pulsar.SubscriptionPositionLatest, v.SubscriptionInitialPosition)
	assert.Nil(t, v.Decryption)
}

// TestSegmentConsumerOptionsPassNackBackoff covers the NackBackoffPolicy reaching the segment
// consumer unchanged: v4 bounds the tick of its nack tracker itself, also for a policy that gives 0.
func TestSegmentConsumerOptionsPassNackBackoff(t *testing.T) {
	o := QueueConsumerOptions{Topic: queueTestTopic, Subscription: "sub"}
	for _, policy := range []constantNackBackoff{0, constantNackBackoff(time.Minute)} {
		o.NackBackoffPolicy = policy
		assert.Equal(t, NackBackoffPolicy(policy), segmentConsumerOptions(o, nil, queueSegment(1)).NackBackoffPolicy)
	}
	o.NackBackoffPolicy = nil
	assert.Nil(t, segmentConsumerOptions(o, nil, queueSegment(1)).NackBackoffPolicy)
}

// TestQueueConsumerAcksJavaMessageIDs acks and nacks ids that Java V5 encoded. A Java consumer sets
// partition -1 in the id of a message of a segment topic, which is not partitioned, and the index of
// the partition for a legacy segment, while the consumer of a segment routes an id by its partition
// index to its only partition consumer, at index 0.
func TestQueueConsumerAcksJavaMessageIDs(t *testing.T) {
	vectors := loadMessageIDVectors(t)
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{2, 3}, nil))
	ctx := context.Background()

	for _, name := range []string{"segment", "batched segment", "legacy segment"} {
		id := vectors.javaEncodedID(t, name)
		require.NotZero(t, id.v4ID().PartitionIdx(), "%s: the id has a partition index other than 0", name)
		require.NoError(t, q.Ack(ctx, id), name)
		q.Nack(id)
	}
	assertRouted := func(got []pulsar.MessageID, want ...MessageID) {
		t.Helper()
		require.Len(t, got, len(want))
		for i, w := range want {
			assert.Equal(t, int32(0), got[i].PartitionIdx())
			assert.Equal(t, w.v4ID().LedgerID(), got[i].LedgerID())
			assert.Equal(t, w.v4ID().EntryID(), got[i].EntryID())
			assert.Equal(t, w.v4ID().BatchIdx(), got[i].BatchIdx())
			assert.Equal(t, w.v4ID().BatchSize(), got[i].BatchSize())
		}
	}
	onSeg3 := []MessageID{vectors.javaEncodedID(t, "segment"), vectors.javaEncodedID(t, "batched segment")}
	assertRouted(fr.receiver(3).acked(), onSeg3...)
	assertRouted(fr.receiver(3).nacked(), onSeg3...)
	assertRouted(fr.receiver(2).acked(), vectors.javaEncodedID(t, "legacy segment"))
	assertRouted(fr.receiver(2).nacked(), vectors.javaEncodedID(t, "legacy segment"))
}

// batchV4ID returns the v4 id of message idx of a batch of size messages, as DeserializeMessageID
// restores it: without a batch tracker.
func batchV4ID(t *testing.T, ledger, entry uint64, idx, size int32) pulsar.MessageID {
	t.Helper()
	b, err := proto.Marshal(&pb.MessageIdData{LedgerId: proto.Uint64(ledger), EntryId: proto.Uint64(entry),
		BatchIndex: proto.Int32(idx), Partition: proto.Int32(0), BatchSize: proto.Int32(size)})
	require.NoError(t, err)
	id, err := pulsar.DeserializeMessageID(b)
	require.NoError(t, err)
	return id
}

// TestQueueAckTracksRestoredBatchIndex covers the ack of an id restored with ParseMessageID that
// names one message of a batch: the consumer of the segment gets an id that tracks the batch, so
// that it acknowledges only that message, not the whole batch. Other ids reach it unchanged.
func TestQueueAckTracksRestoredBatchIndex(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
	ctx := context.Background()

	restored, err := ParseMessageID(newMessageID(1, batchV4ID(t, 11, 7, 1, 3)).Bytes())
	require.NoError(t, err)
	require.NoError(t, q.Ack(ctx, restored))
	notBatched, err := ParseMessageID(newMessageID(1, pulsar.NewMessageID(11, 8, -1, 0)).Bytes())
	require.NoError(t, err)
	require.NoError(t, q.Ack(ctx, notBatched))

	acked := fr.receiver(1).acked()
	require.Len(t, acked, 2)
	assert.Equal(t, "*pulsar.trackingMessageID", fmt.Sprintf("%T", acked[0]),
		"the restored id of a message of a batch is acknowledged with a batch tracker")
	assert.Equal(t, int64(11), acked[0].LedgerID())
	assert.Equal(t, int64(7), acked[0].EntryID())
	assert.Equal(t, int32(1), acked[0].BatchIdx())
	assert.Equal(t, int32(3), acked[0].BatchSize())
	assert.Equal(t, int32(0), acked[0].PartitionIdx())
	assert.Same(t, notBatched.v4ID(), acked[1], "an id that names no message of a batch is unchanged")
}

func TestQueueConsumerOptionDefaults(t *testing.T) {
	o := withQueueDefaults(QueueConsumerOptions{})
	assert.Equal(t, 1000, o.ReceiverQueueSize)
	assert.Equal(t, 100*time.Millisecond, o.AckGroupTime)
	assert.Equal(t, uint32(1000), o.MaxAckGroupSize)

	set := QueueConsumerOptions{ReceiverQueueSize: 5, AckGroupTime: time.Second, MaxAckGroupSize: 1}
	assert.Equal(t, set, withQueueDefaults(set), "values that are set are kept")
}

func TestQueueConsumerReconcilesLayouts(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
	assert.Equal(t, []int64{1}, attachedSegments(q))
	assert.Equal(t, queueTestTopic, q.Topic())
	assert.Equal(t, "sub", q.Subscription())

	// A split seals 1 and creates 2 and 3, which are attached; the sealed segment stays attached.
	q.onLayout(queueLayout(2, []int64{2, 3}, []int64{1}))
	require.Eventually(t, func() bool { return slices.Equal([]int64{1, 2, 3}, attachedSegments(q)) },
		queueTestWait, time.Millisecond)
	assert.False(t, fr.receiver(1).isClosed())

	// A stale layout is ignored.
	q.onLayout(queueLayout(1, []int64{1}, nil))
	assert.Equal(t, uint64(2), q.latest.Load().epoch)

	// A segment that leaves the layout is detached and its consumer closed.
	q.onLayout(queueLayout(3, []int64{2, 3}, nil))
	require.Eventually(t, func() bool { return fr.receiver(1).isClosed() }, queueTestWait, time.Millisecond)
	assert.Equal(t, []int64{2, 3}, attachedSegments(q))
	assert.Equal(t, 1, fr.attempts(2), "an attached segment is not subscribed again")

	// The messages of every segment are received, with the segment and the topic.
	ctx := testContext(t)
	fr.receiver(3).deliver(pulsar.NewMessageID(30, 1, -1, 0), "from 3")
	m, err := q.Receive(ctx)
	require.NoError(t, err)
	v, err := m.Value()
	require.NoError(t, err)
	assert.Equal(t, "from 3", v)
	assert.Equal(t, int64(3), m.ID().segment())
	assert.Equal(t, pulsar.NewMessageID(30, 1, -1, 0), m.ID().v4ID())
	assert.Equal(t, queueTestTopic, m.Topic())
}

// TestQueueConsumerClosesLateSubscribes covers a subscribe that is in flight when its segment stops
// being wanted: the consumer it returns once it completes is closed, so that no segment consumer
// stays attached to the segment topic.
func TestQueueConsumerClosesLateSubscribes(t *testing.T) {
	for name, unwant := range map[string]func(q *QueueConsumer[string]){
		"the consumer closes": func(q *QueueConsumer[string]) { require.NoError(t, q.Close()) },
		"a layout detaches the segment": func(q *QueueConsumer[string]) {
			q.onLayout(queueLayout(3, []int64{1}, nil))
			require.Eventually(t, func() bool {
				q.mu.RLock()
				defer q.mu.RUnlock()
				return q.segs[2] == nil
			}, queueTestWait, time.Millisecond)
		},
	} {
		t.Run(name, func(t *testing.T) {
			fr := newFakeReceivers()
			q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
			waiting, release := fr.hold(2)
			defer release()

			// A split adds segment 2, whose subscribe is in flight when the segment stops being
			// wanted.
			q.onLayout(queueLayout(2, []int64{1, 2}, nil))
			select {
			case <-waiting:
			case <-time.After(queueTestWait):
				require.FailNow(t, "segment 2 was not subscribed")
			}
			unwant(q)

			release()
			require.Eventually(t, func() bool { return fr.receiver(2) != nil }, queueTestWait, time.Millisecond)
			assert.Eventually(t, func() bool { return fr.receiver(2).isClosed() }, queueTestWait, time.Millisecond,
				"the consumer of the late subscribe is closed")
			assert.NotContains(t, attachedSegments(q), int64(2))
		})
	}
}

func TestQueueConsumerRetriesFailedSubscribes(t *testing.T) {
	fr := newFakeReceivers()
	down := newError(CategoryNotConnected, "broker down", nil)
	fr.fail(1, down, down)
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1, 2}, nil))

	require.Eventually(t, func() bool { return slices.Equal([]int64{1, 2}, attachedSegments(q)) },
		queueTestWait, time.Millisecond, "the failed subscribe is retried")
	assert.Equal(t, 3, fr.attempts(1))
	assert.Equal(t, 1, fr.attempts(2))
}

func TestQueueConsumerInitialFatalFailure(t *testing.T) {
	for _, sentinel := range []*Error{ErrNotFound, ErrAuthentication, ErrAuthorization, ErrIncompatibleSchema,
		ErrInvalidConfiguration} {
		t.Run(sentinel.Error(), func(t *testing.T) {
			fr := newFakeReceivers()
			fr.fail(2, newError(sentinel.Category, "rejected", nil))
			c := newFakeQueueClient()
			q, err := startQueueConsumer(t, c, fr, QueueConsumerOptions{}, queueLayout(1, []int64{1, 2}, nil))
			assert.Nil(t, q)
			assert.ErrorIs(t, err, sentinel)
			require.NotNil(t, fr.receiver(1), "segment 1 was subscribed")
			assert.True(t, fr.receiver(1).isClosed(), "the segments already attached are closed")
			c.mu.Lock()
			children := len(c.children)
			c.mu.Unlock()
			assert.Zero(t, children, "the consumer left the client")
		})
	}
}

// TestQueueConsumerChargesBufferedMessages covers the memory of the messages that the consumer
// buffers ahead of the application: they count against the client's memory limit, by payload
// size, from when they enter the receive queue until Receive, ReceiveBatch or Messages returns
// them, and Close releases the memory of those it drops.
func TestQueueConsumerChargesBufferedMessages(t *testing.T) {
	fr := newFakeReceivers()
	c := newFakeQueueClient()
	lim := internal.NewMemoryLimitController(1<<20, 0.95)
	c.internals.MemLimit = lim
	q, err := startQueueConsumer(t, c, fr, QueueConsumerOptions{}, queueLayout(1, []int64{1}, nil))
	require.NoError(t, err)

	for i, payload := range []string{"a", "bb", "ccc", "dddd", "eeeee"} {
		fr.receiver(1).deliver(pulsar.NewMessageID(1, int64(i), -1, 0), payload)
	}
	require.Eventually(t, func() bool { return lim.CurrentUsage() == 15 }, queueTestWait, time.Millisecond,
		"the buffered messages are charged")

	ctx := testContext(t)
	_, err = q.Receive(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 14, lim.CurrentUsage(), "Receive released the memory of its message")
	b, err := q.ReceiveBatch(ctx, 2)
	require.NoError(t, err)
	require.Len(t, b, 2)
	assert.EqualValues(t, 9, lim.CurrentUsage(), "ReceiveBatch released the memory of its messages")
	for _, err := range q.Messages(ctx) {
		require.NoError(t, err)
		break
	}
	assert.EqualValues(t, 5, lim.CurrentUsage(), "Messages released the memory of its message")

	require.NoError(t, q.Close())
	assert.Zero(t, lim.CurrentUsage(), "Close released the memory of the message it dropped")
}

func TestQueueConsumerCloseReleasesLoops(t *testing.T) {
	fr := newFakeReceivers()
	c := newFakeQueueClient()
	q, err := startQueueConsumer(t, c, fr, QueueConsumerOptions{ReceiverQueueSize: 1},
		queueLayout(1, []int64{1, 2}, nil))
	require.NoError(t, err)
	assert.True(t, isChild(c, q), "the client owns the consumer")

	// The queue holds one message, so the loop of segment 1 blocks in push with the second one,
	// while the loop of segment 2 blocks in Receive.
	fr.receiver(1).deliver(pulsar.NewMessageID(1, 1, -1, 0), "a")
	fr.receiver(1).deliver(pulsar.NewMessageID(1, 2, -1, 0), "b")
	require.Eventually(t, func() bool { return fr.receiver(1).undelivered() == 0 }, queueTestWait, time.Millisecond)

	closed := make(chan error, 1)
	go func() { closed <- q.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(queueTestWait):
		require.FailNow(t, "Close did not return")
	}
	assert.True(t, fr.receiver(1).isClosed())
	assert.True(t, fr.receiver(2).isClosed())
	assert.False(t, isChild(c, q), "a closed consumer leaves the client")
	assert.NoError(t, q.Close(), "Close is idempotent")

	ctx := testContext(t)
	_, err = q.Receive(ctx)
	assert.ErrorIs(t, err, ErrAlreadyClosed)
	_, err = q.ReceiveBatch(ctx, 10)
	assert.ErrorIs(t, err, ErrAlreadyClosed)
	assert.ErrorIs(t, q.Ack(ctx, newMessageID(1, pulsar.NewMessageID(1, 1, -1, 0))), ErrAlreadyClosed)
	q.Nack(newMessageID(1, pulsar.NewMessageID(1, 1, -1, 0)))
	assert.Empty(t, fr.receiver(1).acked())
	assert.Empty(t, fr.receiver(1).nacked())
}

// TestQueueChildSharesQueueAndStamps covers a queue consumer that runs as the child of a namespace
// consumer: it puts its messages, stamped, into the namespace consumer's queue, which its Close
// leaves open, is not registered with the client, has no dead-letter forwarder, and its DAG watch
// does not create the topic.
func TestQueueChildSharesQueueAndStamps(t *testing.T) {
	const parentTopic = "topic://t/ns/a"
	fr := newFakeReceivers()
	c := newFakeQueueClient()
	shared := newReceiveQueue[string](10, nil)
	// The fake messages were redelivered 3 times: a dead-letter forwarder would take them.
	q := newQueueConsumer(c, StringSchema(), QueueConsumerOptions{
		Topic: queueTestTopic, Subscription: "sub", DeadLetter: &DeadLetterPolicy{MaxRedeliveries: 1},
	}, fr.subscribe)
	q.asChild(&nsChildSpec[string]{queue: shared, stamp: func(m *Message[string]) *Message[string] {
		topic := parentTopic
		m.id.parentTopic = &topic
		return m
	}})
	assert.False(t, q.watch.createIfMissing, "the child's lookups do not create the topic")
	require.NoError(t, q.start(testContext(t), queueLayout(1, []int64{1, 2}, nil)))
	t.Cleanup(func() { _ = q.Close() })
	assert.Zero(t, childCount(c), "a child is not registered with the client")
	assert.Nil(t, q.dlq, "a child has no dead-letter forwarder")

	fr.receiver(1).deliver(pulsar.NewMessageID(1, 1, -1, 0), "a")
	fr.receiver(2).deliver(pulsar.NewMessageID(2, 1, -1, 0), "b")
	ctx := testContext(t)
	got := make([]string, 0, 2)
	for range 2 {
		m, err := shared.pop(ctx)
		require.NoError(t, err)
		v, _ := m.Value()
		got = append(got, v)
		require.NotNil(t, m.ID().parentTopic, "message %q is stamped", v)
		assert.Equal(t, parentTopic, *m.ID().parentTopic)
		assert.Equal(t, queueTestTopic, m.Topic(), "the message keeps its own topic")
	}
	assert.ElementsMatch(t, []string{"a", "b"}, got)

	require.NoError(t, q.Close())
	for _, r := range fr.all() {
		assert.Equal(t, 1, r.closeCount())
	}
	require.NoError(t, shared.push(ctx, &Message[string]{}), "the child's Close leaves the shared queue open")
	assert.Zero(t, childCount(c))
}

// childCount returns the number of children registered with c.
func childCount(c *Client) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.children)
}

func TestQueueConsumerResubscribesLostSegment(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
	lost := fr.receiver(1)

	// v4 closes a consumer on its own when it gives up reconnecting it.
	lost.Close()
	require.Eventually(t, func() bool {
		return fr.attempts(1) == 2 && slices.Equal([]int64{1}, attachedSegments(q))
	}, queueTestWait, time.Millisecond, "the segment is subscribed again")

	id := pulsar.NewMessageID(5, 5, -1, 0)
	require.NoError(t, q.Ack(context.Background(), newMessageID(1, id)))
	assert.Equal(t, []pulsar.MessageID{id}, fr.receiver(1).acked(), "acks go to the new consumer")
	assert.Empty(t, lost.acked())
}

func TestQueueConsumerMessagesIterator(t *testing.T) {
	fr := newFakeReceivers()
	q := startFakeQueueConsumer(t, fr, queueLayout(1, []int64{1}, nil))
	for i := range 3 {
		fr.receiver(1).deliver(pulsar.NewMessageID(1, int64(i), -1, 0), fmt.Sprintf("m%d", i))
	}

	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	var got []string
	var errs []error
	for m, err := range q.Messages(ctx) {
		if err != nil {
			errs = append(errs, err)
			if len(errs) > 1 {
				break
			}
			continue // the iterator stops by itself after the first error
		}
		v, verr := m.Value()
		require.NoError(t, verr)
		got = append(got, v)
		if len(got) == 3 {
			cancel()
		}
	}
	assert.Equal(t, []string{"m0", "m1", "m2"}, got)
	require.Len(t, errs, 1, "the iterator stops after the first error")
	assert.ErrorIs(t, errs[0], context.Canceled)

	batchCtx := testContext(t)
	fr.receiver(1).deliver(pulsar.NewMessageID(1, 10, -1, 0), "b0")
	fr.receiver(1).deliver(pulsar.NewMessageID(1, 11, -1, 0), "b1")
	require.Eventually(t, func() bool { return fr.receiver(1).undelivered() == 0 }, queueTestWait, time.Millisecond)
	var batch []string
	for len(batch) < 2 {
		ms, err := q.ReceiveBatch(batchCtx, 10)
		require.NoError(t, err)
		for _, m := range ms {
			v, _ := m.Value()
			batch = append(batch, v)
		}
	}
	assert.Equal(t, []string{"b0", "b1"}, batch)
}

// constantNackBackoff is a NackBackoffPolicy that always returns the same delay.
type constantNackBackoff time.Duration

func (c constantNackBackoff) Next(uint32) time.Duration { return time.Duration(c) }

// queueSegment returns segment id of the queue test topic. The hash range does not matter to a
// queue consumer.
func queueSegment(id int64) segment {
	return segment{id: id, hashStart: 0, hashEnd: 0xffff,
		attachTopic: fmt.Sprintf("segment://public/default/queue/0000-ffff-%d", id)}
}

// queueLayout returns a layout of the queue test topic with the given epoch, active and sealed
// segments.
func queueLayout(epoch uint64, active, sealed []int64) *segmentLayout {
	l := &segmentLayout{epoch: epoch, topic: queueTestTopic}
	for _, id := range active {
		l.active = append(l.active, queueSegment(id))
	}
	for _, id := range sealed {
		l.sealed = append(l.sealed, queueSegment(id))
	}
	return l
}

// newFakeQueueClient returns a client that is never connected, for consumers whose segment
// consumers are fakes.
func newFakeQueueClient() *Client {
	return &Client{
		internals: &v5bridge.ClientInternals{Logger: log.DefaultNopLogger(), OperationTimeout: time.Second},
		children:  make(map[child]struct{}),
	}
}

// startQueueConsumer starts a queue consumer of string values on c and the layout l, whose segment
// consumers come from fr. Its DAG watch is never connected. A consumer that starts is closed when
// the test ends.
func startQueueConsumer(t *testing.T, c *Client, fr *fakeReceivers, o QueueConsumerOptions,
	l *segmentLayout) (*QueueConsumer[string], error) {
	t.Helper()
	if o.Topic == "" {
		o.Topic = queueTestTopic
	}
	if o.Subscription == "" {
		o.Subscription = "sub"
	}
	q := newQueueConsumer(c, StringSchema(), o, fr.subscribe)
	if err := q.start(testContext(t), l); err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = q.Close() })
	return q, nil
}

// startFakeQueueConsumer is startQueueConsumer with the default options on a new fake client, and
// fails the test if the consumer does not start.
func startFakeQueueConsumer(t *testing.T, fr *fakeReceivers, l *segmentLayout) *QueueConsumer[string] {
	t.Helper()
	q, err := startQueueConsumer(t, newFakeQueueClient(), fr, QueueConsumerOptions{}, l)
	require.NoError(t, err)
	return q
}

// attachedSegments returns the ids of the segments with a working consumer, sorted.
func attachedSegments[T any](q *QueueConsumer[T]) []int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	ids := make([]int64, 0, len(q.segs))
	for id, sc := range q.segs {
		if sc.recv != nil && !sc.failed {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// fakeReceivers creates fakeReceivers as the consumers of segments.
type fakeReceivers struct {
	mu         sync.Mutex
	bySeg      map[int64][]*fakeReceiver // the receivers created for each segment, in order
	tries      map[int64]int             // the subscribes of each segment
	failNext   map[int64][]error         // the outcomes of the next subscribes of a segment
	held       map[int64]chan struct{}   // the segments whose subscribes wait until released
	waiting    map[int64]chan struct{}   // closed once a subscribe of a held segment waits
	streamSegs map[int64]assignedSegment // the segment of the last stream subscribe of each id
}

func newFakeReceivers() *fakeReceivers {
	return &fakeReceivers{
		bySeg:      make(map[int64][]*fakeReceiver),
		tries:      make(map[int64]int),
		failNext:   make(map[int64][]error),
		held:       make(map[int64]chan struct{}),
		waiting:    make(map[int64]chan struct{}),
		streamSegs: make(map[int64]assignedSegment),
	}
}

// hold makes the subscribes of segment id wait, as a subscribe in flight, until release is called.
// waiting is closed once a subscribe of the segment waits.
func (fr *fakeReceivers) hold(id int64) (waiting <-chan struct{}, release func()) {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	held, w := make(chan struct{}), make(chan struct{})
	fr.held[id], fr.waiting[id] = held, w
	var once sync.Once
	return w, func() { once.Do(func() { close(held) }) }
}

// fail makes the next subscribes of segment id fail with errs, in order.
func (fr *fakeReceivers) fail(id int64, errs ...error) {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	fr.failNext[id] = append(fr.failNext[id], errs...)
}

func (fr *fakeReceivers) subscribe(seg segment) (segmentReceiver, error) {
	r, err := fr.newReceiver(seg.id)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// subscribeStream subscribes a stream consumer to seg, as subscribe does, and records seg.
func (fr *fakeReceivers) subscribeStream(seg assignedSegment) (streamReceiver, error) {
	fr.mu.Lock()
	fr.streamSegs[seg.id] = seg
	fr.mu.Unlock()
	r, err := fr.newReceiver(seg.id)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// newReceiver is a subscribe of segment id: it waits while the segment is held, then fails with
// the next error queued by fail, if any, or creates a receiver.
func (fr *fakeReceivers) newReceiver(id int64) (*fakeReceiver, error) {
	fr.mu.Lock()
	if held, ok := fr.held[id]; ok {
		w := fr.waiting[id]
		delete(fr.held, id)
		delete(fr.waiting, id)
		fr.mu.Unlock()
		close(w)
		<-held
		fr.mu.Lock()
	}
	defer fr.mu.Unlock()
	fr.tries[id]++
	if errs := fr.failNext[id]; len(errs) > 0 {
		fr.failNext[id] = errs[1:]
		return nil, errs[0]
	}
	r := &fakeReceiver{msgs: make(chan pulsar.Message, 16), closed: make(chan struct{})}
	fr.bySeg[id] = append(fr.bySeg[id], r)
	return r, nil
}

// streamSegment returns the segment of the last stream subscribe of segment id.
func (fr *fakeReceivers) streamSegment(id int64) assignedSegment {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	return fr.streamSegs[id]
}

// all returns every receiver created so far.
func (fr *fakeReceivers) all() []*fakeReceiver {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	var out []*fakeReceiver
	for _, rs := range fr.bySeg {
		out = append(out, rs...)
	}
	return out
}

// open returns the number of receivers that are not closed.
func (fr *fakeReceivers) open() int {
	n := 0
	for _, r := range fr.all() {
		if !r.isClosed() {
			n++
		}
	}
	return n
}

// receiver returns the last receiver created for segment id, or nil.
func (fr *fakeReceivers) receiver(id int64) *fakeReceiver {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	if rs := fr.bySeg[id]; len(rs) > 0 {
		return rs[len(rs)-1]
	}
	return nil
}

func (fr *fakeReceivers) attempts(id int64) int {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	return fr.tries[id]
}

// fakeReceiver is a segmentReceiver and a streamReceiver that delivers the messages passed to
// deliver and records the acks, cumulative acks, nacks and closes.
type fakeReceiver struct {
	msgs chan pulsar.Message

	mu                sync.Mutex
	acks              []pulsar.MessageID
	cumulative        []pulsar.MessageID
	txnAcks           []txnAck
	cumulativeTxnAcks []txnAck
	nacks             []pulsar.MessageID
	ackHook           func() error // see setAckHook
	closes            int
	closeOnce         sync.Once
	closed            chan struct{}
}

var (
	_ segmentReceiver = (*fakeReceiver)(nil)
	_ streamReceiver  = (*fakeReceiver)(nil)
)

// deliver makes Receive return a message with the given id and payload.
func (f *fakeReceiver) deliver(id pulsar.MessageID, payload string) {
	f.msgs <- receivedMessage{fakeV4Message: &fakeV4Message{payload: []byte(payload)}, id: id}
}

// undelivered returns the number of messages that Receive has not returned yet.
func (f *fakeReceiver) undelivered() int { return len(f.msgs) }

// Receive returns the next message, or fails once the receiver is closed, as v4 does.
func (f *fakeReceiver) Receive(ctx context.Context) (pulsar.Message, error) {
	select {
	case <-f.closed:
		return nil, errors.New("consumer closed")
	default:
	}
	select {
	case m := <-f.msgs:
		return m, nil
	case <-f.closed:
		return nil, errors.New("consumer closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// AckID records the ack of id. Like the v4 consumer of a segment, whose only partition consumer has
// index 0, it fails for an id with another partition index.
func (f *fakeReceiver) AckID(id pulsar.MessageID) error {
	if p := id.PartitionIdx(); p != 0 {
		return fmt.Errorf("invalid partition index %d expected a partition between [0-0]", p)
	}
	if err := f.runAckHook(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acks = append(f.acks, id)
	return nil
}

// txnAck is an acknowledgment in a transaction that a fakeReceiver recorded.
type txnAck struct {
	id  pulsar.MessageID
	txn pulsar.Transaction
}

// AckIDWithTxn records the ack of id in txn. It fails for an id whose partition index is not 0, as
// AckID does.
func (f *fakeReceiver) AckIDWithTxn(id pulsar.MessageID, txn pulsar.Transaction) error {
	if p := id.PartitionIdx(); p != 0 {
		return fmt.Errorf("invalid partition index %d expected a partition between [0-0]", p)
	}
	if err := f.runAckHook(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.txnAcks = append(f.txnAcks, txnAck{id: id, txn: txn})
	return nil
}

func (f *fakeReceiver) txnAcked() []txnAck {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.txnAcks)
}

// AckIDCumulativeWithTxn records the cumulative ack of id in txn. It fails for an id whose
// partition index is not 0, as AckID does.
func (f *fakeReceiver) AckIDCumulativeWithTxn(id pulsar.MessageID, txn pulsar.Transaction) error {
	if p := id.PartitionIdx(); p != 0 {
		return fmt.Errorf("invalid partition index %d expected a partition between [0-0]", p)
	}
	if err := f.runAckHook(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cumulativeTxnAcks = append(f.cumulativeTxnAcks, txnAck{id: id, txn: txn})
	return nil
}

func (f *fakeReceiver) cumulativeTxnAcked() []txnAck {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.cumulativeTxnAcks)
}

// AckIDCumulative records the cumulative ack of id. It fails for an id whose partition index is
// not 0, as AckID does.
func (f *fakeReceiver) AckIDCumulative(id pulsar.MessageID) error {
	if p := id.PartitionIdx(); p != 0 {
		return fmt.Errorf("invalid partition index %d expected a partition between [0-0]", p)
	}
	if err := f.runAckHook(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cumulative = append(f.cumulative, id)
	return nil
}

// setAckHook makes every later ack call, transactional or not, call hook first, outside the
// receiver's lock, and fail with the error hook returns, if any, without recording the ack.
func (f *fakeReceiver) setAckHook(hook func() error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ackHook = hook
}

func (f *fakeReceiver) runAckHook() error {
	f.mu.Lock()
	hook := f.ackHook
	f.mu.Unlock()
	if hook == nil {
		return nil
	}
	return hook()
}

// NackID records the nack of id. Like the v4 consumer of a segment, it drops an id whose partition
// index is not 0.
func (f *fakeReceiver) NackID(id pulsar.MessageID) {
	if id.PartitionIdx() != 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nacks = append(f.nacks, id)
}

func (f *fakeReceiver) Close() {
	f.mu.Lock()
	f.closes++
	f.mu.Unlock()
	f.closeOnce.Do(func() { close(f.closed) })
}

// closeCount returns the number of Close calls.
func (f *fakeReceiver) closeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closes
}

func (f *fakeReceiver) isClosed() bool {
	select {
	case <-f.closed:
		return true
	default:
		return false
	}
}

func (f *fakeReceiver) acked() []pulsar.MessageID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.acks)
}

func (f *fakeReceiver) cumulativeAcked() []pulsar.MessageID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.cumulative)
}

func (f *fakeReceiver) nacked() []pulsar.MessageID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.nacks)
}

// receivedMessage is a v4 message with an id, as a segment consumer returns it.
type receivedMessage struct {
	*fakeV4Message
	id pulsar.MessageID
}

func (m receivedMessage) ID() pulsar.MessageID { return m.id }
