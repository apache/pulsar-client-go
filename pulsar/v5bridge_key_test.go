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
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// buildB64KeyFrame builds the wire frame of one entry (a message or a batch) as a broker
// delivers it: [magic][checksum][metadata size][metadata][payload]. The checksum covers
// everything after the magic number and the checksum field itself.
func buildB64KeyFrame(t *testing.T, meta *pb.MessageMetadata, payload []byte) []byte {
	t.Helper()
	metaBytes, err := proto.Marshal(meta)
	require.NoError(t, err)

	frame := make([]byte, 6+4+len(metaBytes)+len(payload))
	// magicCrc32c, the magic number internal.MessageReader expects.
	binary.BigEndian.PutUint16(frame[0:2], 0x0e01)
	body := frame[6:]
	binary.BigEndian.PutUint32(body[0:4], uint32(len(metaBytes)))
	copy(body[4:], metaBytes)
	copy(body[4+len(metaBytes):], payload)
	binary.BigEndian.PutUint32(frame[2:6], internal.Crc32cCheckSum(body))
	return frame
}

// receiveB64KeyFrame passes a wire frame to a partition consumer and returns the decoded
// messages, through the same decode path a v5 segment consumer's messages go through.
func receiveB64KeyFrame(t *testing.T, frame []byte) []*message {
	t.Helper()
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            crypto.NewNoopDecryptor(),
		log:                  log.DefaultNopLogger(),
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	require.NoError(t, pc.MessageReceived(nil, internal.NewBufferWrapper(frame)))
	return <-pc.queueCh
}

// forwardLikeV5 does what the v5 dead-letter forwarder does with a received message: it copies
// the key and, through the bridge, the binary-key flag into the message it publishes. The v5
// producer then converts it to a v4 ProducerMessage and marks it through the bridge.
func forwardLikeV5(received Message) *ProducerMessage {
	forwarded := &ProducerMessage{Payload: received.Payload(), Key: received.Key()}
	if v5bridge.KeyBase64Encoded(received) {
		v5bridge.SetKeyBase64Encoded(forwarded)
	}
	return forwarded
}

// metadataOf encodes m with the metadata builders of the batched and the non-batched send path.
func metadataOf(m *ProducerMessage) (*pb.SingleMessageMetadata, *pb.MessageMetadata) {
	seqID := uint64(0)
	producer := &partitionProducer{sequenceIDGenerator: &seqID}
	return producer.genSingleMessageMetadataInBatch(m, len(m.Payload)),
		producer.genMetadata(m, len(m.Payload), time.Time{})
}

// TestV5BridgeKeepsBase64EncodedKeyFlag verifies that a message received with a binary key
// (partition_key_b64_encoded = true, partition_key carrying the base64 text of the key) keeps
// that flag when the v5 dead-letter forwarder republishes it: the consumer keeps the flag, the
// bridge hands it to the forwarder, and the metadata encoded for the forwarded message carries
// it, so a Java consumer of the dead-letter topic reads the key back as the original binary
// key. This is the regression test for https://github.com/apache/pulsar-client-go/issues/1703.
func TestV5BridgeKeepsBase64EncodedKeyFlag(t *testing.T) {
	// A Java producer sent the message with keyBytes({1, 2, 3}): on the wire the key is the
	// base64 text "AQID" and partition_key_b64_encoded is true.
	payload := []byte("hello")
	meta := &pb.MessageMetadata{
		ProducerName:           proto.String("test-producer"),
		SequenceId:             proto.Uint64(1),
		PublishTime:            proto.Uint64(uint64(time.Now().UnixMilli())),
		PartitionKey:           proto.String("AQID"),
		PartitionKeyB64Encoded: proto.Bool(true),
	}
	received := receiveB64KeyFrame(t, buildB64KeyFrame(t, meta, payload))
	require.Len(t, received, 1)
	require.Equal(t, "AQID", received[0].Key())
	require.True(t, v5bridge.KeyBase64Encoded(received[0]), "the consumer keeps the flag of the key")

	forwarded := forwardLikeV5(received[0])
	require.Equal(t, "AQID", forwarded.Key)
	smm, mm := metadataOf(forwarded)
	assert.True(t, smm.GetPartitionKeyB64Encoded(),
		"the forwarded message must keep partition_key_b64_encoded in the batched send path")
	assert.Equal(t, "AQID", smm.GetPartitionKey())
	assert.True(t, mm.GetPartitionKeyB64Encoded(),
		"the forwarded message must keep partition_key_b64_encoded in the non-batched send path")
	assert.Equal(t, "AQID", mm.GetPartitionKey())
}

// TestV5BridgeKeepsBase64EncodedKeyFlagOfBatchedMessage covers a binary key that is in the single
// message metadata of a message of a batch, and shows that a plain key stays plain.
func TestV5BridgeKeepsBase64EncodedKeyFlagOfBatchedMessage(t *testing.T) {
	for _, binaryKey := range []bool{true, false} {
		smm := &pb.SingleMessageMetadata{
			PayloadSize:  proto.Int32(int32(len("hello"))),
			PartitionKey: proto.String("AQID"),
		}
		if binaryKey {
			smm.PartitionKeyB64Encoded = proto.Bool(true)
		}
		smmBytes, err := proto.Marshal(smm)
		require.NoError(t, err)
		entry := binary.BigEndian.AppendUint32(nil, uint32(len(smmBytes)))
		entry = append(entry, smmBytes...)
		entry = append(entry, "hello"...)

		meta := &pb.MessageMetadata{
			ProducerName:       proto.String("test-producer"),
			SequenceId:         proto.Uint64(1),
			PublishTime:        proto.Uint64(uint64(time.Now().UnixMilli())),
			NumMessagesInBatch: proto.Int32(1),
		}
		received := receiveB64KeyFrame(t, buildB64KeyFrame(t, meta, entry))
		require.Len(t, received, 1)
		require.Equal(t, "AQID", received[0].Key())
		assert.Equal(t, binaryKey, v5bridge.KeyBase64Encoded(received[0]))

		smmOut, mmOut := metadataOf(forwardLikeV5(received[0]))
		assert.Equal(t, binaryKey, smmOut.GetPartitionKeyB64Encoded())
		assert.Equal(t, binaryKey, mmOut.GetPartitionKeyB64Encoded())
	}
}

func TestV5BridgeKeyBase64EncodedIgnoresOtherTypes(t *testing.T) {
	assert.False(t, v5bridge.KeyBase64Encoded(nil))
	assert.False(t, v5bridge.KeyBase64Encoded((*message)(nil)))
	assert.False(t, v5bridge.KeyBase64Encoded(&message{key: "k"}))
	assert.True(t, v5bridge.KeyBase64Encoded(&message{key: "k", keyBase64Encoded: true}))

	assert.NotPanics(t, func() {
		v5bridge.SetKeyBase64Encoded(nil)
		v5bridge.SetKeyBase64Encoded((*ProducerMessage)(nil))
		v5bridge.SetKeyBase64Encoded("not a producer message")
	})
}
