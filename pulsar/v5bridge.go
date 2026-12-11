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
	"errors"
	"fmt"

	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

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
}
