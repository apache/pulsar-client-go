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
	"testing"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type recordingProducer struct {
	sendErrors []*pb.CommandSendError
	closed     bool
}

func (r *recordingProducer) ReceivedSendReceipt(*pb.CommandSendReceipt) {}

func (r *recordingProducer) ReceivedSendError(sendError *pb.CommandSendError) {
	r.sendErrors = append(r.sendErrors, sendError)
}

func (r *recordingProducer) ConnectionClosed(Connection, *pb.CommandCloseProducer) { r.closed = true }

func (r *recordingProducer) SetRedirectedClusterURI(string) {}

// A NotAllowedError refuses one message. The producer has to receive the error
// through its listener and stay registered on the connection so later receipts
// still reach it and it reconnects when the connection closes.
func TestHandleSendErrorNotAllowedKeepsProducerRegistered(t *testing.T) {
	c := newTestConnection()
	const producerID = 10
	producer := &recordingProducer{}
	require.NoError(t, c.RegisterListener(producerID, producer))

	sendError := &pb.CommandSendError{
		ProducerId: proto.Uint64(producerID),
		SequenceId: proto.Uint64(3),
		Error:      pb.ServerError_NotAllowedError.Enum(),
		Message:    proto.String("delay is larger than the allowed maximum"),
	}
	c.handleSendError(sendError)

	require.Len(t, producer.sendErrors, 1)
	assert.Equal(t, sendError, producer.sendErrors[0])
	assert.False(t, producer.closed)

	c.mu.RLock()
	registered, ok := c.listeners[producerID]
	c.mu.RUnlock()
	assert.True(t, ok, "producer must stay registered for later receipts and reconnect")
	assert.Same(t, producer, registered)
	assert.False(t, c.closed())
}
