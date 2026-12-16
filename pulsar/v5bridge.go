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
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// bridgeTxnCoordinator adapts a v5bridge.TxnCoordinator to a txnCoordinator. A transaction ends in
// TxnError on TransactionNotFound and InvalidTxnStatus, which it recognizes as *Error results.
type bridgeTxnCoordinator struct {
	v5bridge.TxnCoordinator
}

func (b bridgeTxnCoordinator) addPublishPartitionToTxn(id *TxnID, partitions []string) error {
	return b.AddPublishPartitionToTxn(id.MostSigBits, id.LeastSigBits, partitions)
}

func (b bridgeTxnCoordinator) addSubscriptionToTxn(id *TxnID, topic string, subscription string) error {
	return b.AddSubscriptionToTxn(id.MostSigBits, id.LeastSigBits, topic, subscription)
}

func (b bridgeTxnCoordinator) endTxn(ctx context.Context, id *TxnID, action pb.TxnAction) error {
	err := b.EndTxn(ctx, id.MostSigBits, id.LeastSigBits, action)
	var se *v5bridge.TxnServerError
	if errors.As(err, &se) &&
		(se.Code == pb.ServerError_TransactionNotFound || se.Code == pb.ServerError_InvalidTxnStatus) {
		code := se.Code
		return getErrorFromServerError(&code)
	}
	return err
}

func init() {
	v5bridge.ClientInternalsOf = func(c any) (*v5bridge.ClientInternals, bool) {
		cl, ok := c.(*client)
		if !ok || cl == nil {
			return nil, false
		}
		return &v5bridge.ClientInternals{
			CnxPool:          cl.cnxPool,
			RPCClient:        cl.rpcClient,
			LookupService:    cl.lookupService,
			MemLimit:         cl.memLimit,
			Logger:           cl.log,
			OperationTimeout: cl.operationTimeout,
			TLSEnabled:       cl.tlsEnabled,
		}, true
	}
	v5bridge.CreateSegmentProducer = func(c any, options any, seg v5bridge.SegmentProducerOptions) (any, error) {
		cl, ok := c.(*client)
		if !ok || cl == nil {
			return nil, newError(InvalidConfiguration, "not a v4 client")
		}
		o, ok := options.(ProducerOptions)
		if !ok {
			return nil, newError(InvalidConfiguration, "options must be pulsar.ProducerOptions")
		}
		o.segment = &seg
		p, err := newProducer(cl, &o)
		if err != nil {
			return nil, err
		}
		cl.handlers.Add(p)
		return p, nil
	}
	v5bridge.SubscribeSegment = func(c any, options any, seg v5bridge.SegmentConsumerOptions) (any, error) {
		cl, ok := c.(*client)
		if !ok || cl == nil {
			return nil, newError(InvalidConfiguration, "not a v4 client")
		}
		o, ok := options.(ConsumerOptions)
		if !ok {
			return nil, newError(InvalidConfiguration, "options must be pulsar.ConsumerOptions")
		}
		o.segment = &seg
		consumer, err := newConsumer(cl, o)
		if err != nil {
			return nil, err
		}
		cl.handlers.Add(consumer)
		return consumer, nil
	}
	v5bridge.CreateSegmentReader = func(c any, options any, seg v5bridge.SegmentConsumerOptions) (any, error) {
		cl, ok := c.(*client)
		if !ok || cl == nil {
			return nil, newError(InvalidConfiguration, "not a v4 client")
		}
		o, ok := options.(ReaderOptions)
		if !ok {
			return nil, newError(InvalidConfiguration, "options must be pulsar.ReaderOptions")
		}
		o.segment = &seg
		r, err := newReader(cl, o)
		if err != nil {
			return nil, err
		}
		cl.handlers.Add(r)
		return r, nil
	}
	v5bridge.CheckpointMessageID = func(id *pb.MessageIdData) any {
		last := messageIDFromData(id)
		if first := id.GetFirstChunkMessageId(); first != nil {
			return &chunkMessageID{messageID: last, firstChunkID: messageIDFromData(first)}
		}
		return last
	}
	v5bridge.ReachedEndOfTopic = func(rd any) bool {
		r, ok := rd.(*reader)
		if !ok || r == nil || r.c == nil {
			return false
		}
		pcs := r.c.partitionConsumers()
		return len(pcs) == 1 && pcs[0].reachedEndOfTopic.Load()
	}
	v5bridge.HasNextOrErr = func(rd any) (bool, error) {
		r, ok := rd.(*reader)
		if !ok || r == nil || r.c == nil {
			return false, fmt.Errorf("HasNextOrErr needs a reader made by CreateSegmentReader, not a %T", rd)
		}
		pcs := r.c.partitionConsumers()
		if len(pcs) != 1 {
			return false, errors.New("HasNextOrErr needs a reader of a single partition")
		}
		hasNext, err := pcs[0].hasNextOrErr()
		if err != nil {
			if state := pcs[0].getConsumerState(); state == consumerClosing || state == consumerClosed {
				return false, fmt.Errorf("%w: %w", v5bridge.ErrReaderClosed, err)
			}
			return false, err
		}
		return hasNext, nil
	}
	v5bridge.MessageSequenceID = func(msg any) (int64, bool) {
		m, ok := msg.(*message)
		if !ok || m == nil {
			return 0, false
		}
		return m.sequenceID, true
	}
	v5bridge.KeyBase64Encoded = func(msg any) bool {
		m, ok := msg.(*message)
		return ok && m != nil && m.keyB64Encoded
	}
	v5bridge.SetKeyBase64Encoded = func(msg any) {
		if m, ok := msg.(*ProducerMessage); ok && m != nil {
			m.keyBase64Encoded = true
		}
	}
	v5bridge.MessageKeyBytes = func(msg any) ([]byte, bool) {
		m, ok := msg.(*message)
		if !ok || m == nil {
			return nil, false
		}
		// The flag comes first: a Java SEPARATED producer flags every key it sends, so a flagged empty
		// key is an empty key, which decodes to an empty, non-nil slice, and not a missing one.
		if m.keyB64Encoded {
			if decoded, err := base64.StdEncoding.DecodeString(m.key); err == nil {
				return decoded, true
			}
		}
		if m.key == "" {
			return nil, true
		}
		return []byte(m.key), true
	}
	v5bridge.BatchIndexAckID = func(id any) (any, bool) {
		mid, ok := id.(MessageID)
		if !ok {
			return nil, false
		}
		switch t := mid.(type) {
		case *trackingMessageID:
			if t.tracker != nil {
				return nil, false
			}
		case *chunkMessageID:
			return nil, false
		}
		idx, size := mid.BatchIdx(), mid.BatchSize()
		if idx < 0 || size <= 1 || idx >= size {
			return nil, false
		}
		// Every index is outstanding: acknowledging the id clears only its own, and the ack set
		// that v4 sends keeps the others.
		return &trackingMessageID{messageID: fromMessageID(mid), tracker: newAckTracker(uint(size), nil)}, true
	}
	v5bridge.NewTransaction = func(c any, coordinator v5bridge.TxnCoordinator, mostSigBits, leastSigBits uint64,
		timeout time.Duration) (any, error) {
		cl, ok := c.(*client)
		if !ok || cl == nil {
			return nil, newError(InvalidConfiguration, "not a v4 client")
		}
		id := TxnID{MostSigBits: mostSigBits, LeastSigBits: leastSigBits}
		return newTransactionWith(id, bridgeTxnCoordinator{coordinator}, cl.operationTimeout, cl.log, timeout), nil
	}
	v5bridge.AckIDWithTxn = func(c any, id any, txn any, cumulative bool) error {
		cons, ok := c.(*consumer)
		if !ok || cons == nil {
			return fmt.Errorf("AckIDWithTxn needs a consumer made by SubscribeSegment, not a %T", c)
		}
		tx, ok := txn.(*transaction)
		if !ok || tx == nil {
			return fmt.Errorf("AckIDWithTxn needs a transaction made by NewTransaction, not a %T", txn)
		}
		mid, ok := id.(MessageID)
		if !ok || !checkMessageIDType(mid) {
			return fmt.Errorf("invalid message id type %T", id)
		}
		pcs := cons.partitionConsumers()
		if len(pcs) != 1 {
			return errors.New("AckIDWithTxn needs a consumer of a single partition")
		}
		return pcs[0].ackIDWithTxnExact(mid, tx, cumulative)
	}
}
