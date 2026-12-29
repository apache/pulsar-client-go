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
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	internalcrypto "github.com/apache/pulsar-client-go/pulsar/internal/crypto"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// TestEncryptedBatchMessageWithoutUncompressedSize verifies that an
// encrypted, uncompressed batch message is consumed correctly when the
// producer left UncompressedSize unset in the message metadata.
//
// The C++ client (and the Python client built on it) only sets
// uncompressed_size when compression is enabled, so an encrypted batch
// produced with CompressionNone arrives without the field. The consumer
// then skipped both the decompression and the reader reset, leaving the
// reader positioned over the ciphertext of the wire payload instead of
// the decrypted batch payload.
// See https://github.com/apache/pulsar-client-go/issues/1527
func TestEncryptedBatchMessageWithoutUncompressedSize(t *testing.T) {
	keyReader := crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
		"crypto/testdata/pri_key_rsa.pem")

	producerMessageCrypto, err := crypto.NewDefaultMessageCrypto("encrypt", true, log.DefaultNopLogger())
	assert.Nil(t, err)
	encryptor := internalcrypto.NewProducerEncryptor(
		[]string{"client-rsa.pem"},
		keyReader,
		producerMessageCrypto,
		crypto.ProducerCryptoFailureActionFail,
		log.DefaultNopLogger())

	// Build the uncompressed batch payload: [smm size][smm][payload] per
	// message, the format shared by all clients.
	batch := internal.NewBuffer(512)
	values := []string{"msg-0", "msg-1"}
	for _, value := range values {
		smmBytes, err := proto.Marshal(&pb.SingleMessageMetadata{
			PayloadSize: proto.Int32(int32(len(value))),
		})
		assert.Nil(t, err)
		batch.WriteUint32(uint32(len(smmBytes)))
		batch.Write(smmBytes)
		batch.Write([]byte(value))
	}

	// Mirror the C++ producer with CompressionNone: the metadata carries
	// the encryption fields the encryptor sets, but no UncompressedSize.
	msgMeta := &pb.MessageMetadata{
		ProducerName:       proto.String("test-producer"),
		PublishTime:        proto.Uint64(1),
		SequenceId:         proto.Uint64(0),
		NumMessagesInBatch: proto.Int32(int32(len(values))),
	}
	encryptedPayload, err := encryptor.Encrypt(batch.ReadableSlice(), msgMeta)
	assert.Nil(t, err)

	metaBytes, err := proto.Marshal(msgMeta)
	assert.Nil(t, err)

	// Wire format: [MAGIC_NUMBER][CHECKSUM][METADATA_SIZE][METADATA][PAYLOAD]
	wire := internal.NewBuffer(1024)
	wire.WriteUint16(0x0e01) // magicCrc32c
	wire.WriteUint32(0)      // checksum placeholder
	metaStart := wire.WriterIndex()
	wire.WriteUint32(uint32(len(metaBytes)))
	wire.Write(metaBytes)
	wire.Write(encryptedPayload)
	checksum := internal.Crc32cCheckSum(wire.Get(metaStart, wire.WriterIndex()-metaStart))
	wire.PutUint32(checksum, 2)

	consumerMessageCrypto, err := crypto.NewDefaultMessageCrypto("decrypt", false, log.DefaultNopLogger())
	assert.Nil(t, err)
	pc := partitionConsumer{
		queueCh:              make(chan []*message, 1),
		eventsCh:             make(chan interface{}, 1),
		compressionProviders: sync.Map{},
		options:              &partitionConsumerOpts{},
		metrics:              newTestMetrics(),
		decryptor:            internalcrypto.NewConsumerDecryptor(keyReader, consumerMessageCrypto, log.DefaultNopLogger()),
		log:                  log.DefaultNopLogger(),
		client:               &client{rpcClient: &discardRPCClientStub{}},
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: &pc}
	pc.ackGroupingTracker = newAckGroupingTracker(&AckGroupingOptions{MaxSize: 0},
		func(id MessageID) { pc.sendIndividualAck(id) }, nil, nil)

	err = pc.MessageReceived(nil, internal.NewBufferWrapper(wire.Get(0, wire.WriterIndex())))
	assert.Nil(t, err)

	var messages []*message
	select {
	case messages = <-pc.queueCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for messages on queueCh")
	}
	assert.Len(t, messages, len(values))
	for i, msg := range messages {
		assert.Equal(t, []byte(values[i]), msg.Payload())
	}
}

// discardRPCClientStub satisfies internal.RPCClient for
// MessageReceived's corrupted-message path: only the no-wait ACK used to
// discard a message is ever sent, so the embedded interface is left nil
// and any other call would fail the test loudly.
type discardRPCClientStub struct {
	internal.RPCClient
}

func (s *discardRPCClientStub) NewRequestID() uint64 { return 1 }

func (s *discardRPCClientStub) RequestOnCnxNoWait(_ context.Context, _ internal.Connection,
	_ pb.BaseCommand_Type, _ proto.Message) error {
	return nil
}

// buildEncryptedWireMessage encrypts payload with the test RSA key pair and
// wraps it in the Pulsar single-message wire frame, returning both the full
// frame and the encrypted payload bytes.
func buildEncryptedWireMessage(t *testing.T, payload []byte, seqID uint64) ([]byte, []byte) {
	t.Helper()

	keyReader := crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
		"crypto/testdata/pri_key_rsa.pem")
	producerMessageCrypto, err := crypto.NewDefaultMessageCrypto("encrypt", true, log.DefaultNopLogger())
	require.NoError(t, err)

	encryptor := internalcrypto.NewProducerEncryptor(
		[]string{"client-rsa.pem"},
		keyReader,
		producerMessageCrypto,
		crypto.ProducerCryptoFailureActionFail,
		log.DefaultNopLogger(),
	)

	msgMeta := &pb.MessageMetadata{
		ProducerName: proto.String("test-producer"),
		PublishTime:  proto.Uint64(1),
		SequenceId:   proto.Uint64(seqID),
	}
	encryptedPayload, err := encryptor.Encrypt(payload, msgMeta)
	require.NoError(t, err)

	metaBytes, err := proto.Marshal(msgMeta)
	require.NoError(t, err)

	// Wire format: [MAGIC_NUMBER][CHECKSUM][METADATA_SIZE][METADATA][PAYLOAD]
	wire := internal.NewBuffer(10 + len(metaBytes) + len(encryptedPayload))
	wire.WriteUint16(0x0e01) // magicCrc32c
	wire.WriteUint32(0)      // checksum placeholder
	metaStart := wire.WriterIndex()
	wire.WriteUint32(uint32(len(metaBytes)))
	wire.Write(metaBytes)
	wire.Write(encryptedPayload)
	checksum := internal.Crc32cCheckSum(wire.Get(metaStart, wire.WriterIndex()-metaStart))
	wire.PutUint32(checksum, 2)

	frame := append([]byte(nil), wire.Get(0, wire.WriterIndex())...)
	cipher := append([]byte(nil), encryptedPayload...)
	return frame, cipher
}

func newUndecryptableConsumePartitionConsumer(
	t *testing.T,
	memLimit internal.MemoryLimitController,
	autoScale bool,
	queueCap int,
) *partitionConsumer {
	t.Helper()

	failingKeyReader := crypto.NewFileKeyReader("crypto/testdata/pub_key_rsa.pem",
		"crypto/testdata/wrong_encoded_pri_key_rsa.pem")
	consumerMessageCrypto, err := crypto.NewDefaultMessageCrypto("decrypt", false, log.DefaultNopLogger())
	require.NoError(t, err)

	pc := &partitionConsumer{
		client: &client{
			memLimit:  memLimit,
			rpcClient: &discardRPCClientStub{},
		},
		maxQueueSize:         1000,
		queueCh:              make(chan []*message, queueCap),
		messageCh:            make(chan ConsumerMessage),
		closeCh:              make(chan struct{}),
		eventsCh:             make(chan interface{}, 1),
		dlq:                  &dlqRouter{},
		compressionProviders: sync.Map{},
		options: &partitionConsumerOpts{
			autoReceiverQueueSize: autoScale,
			receiverQueueSize:     1000,
			decryption: &MessageDecryptionInfo{
				KeyReader:                   failingKeyReader,
				MessageCrypto:               consumerMessageCrypto,
				ConsumerCryptoFailureAction: crypto.ConsumerCryptoFailureActionConsume,
			},
		},
		metrics:   newTestMetrics(),
		decryptor: internalcrypto.NewConsumerDecryptor(failingKeyReader, consumerMessageCrypto, log.DefaultNopLogger()),
		log:       log.DefaultNopLogger(),
	}
	if autoScale {
		pc.currentQueueSize.Store(initialReceiverQueueSize)
	} else {
		pc.currentQueueSize.Store(int32(pc.options.receiverQueueSize))
	}
	pc._setConn(dummyConnection{})
	pc.availablePermits = &availablePermits{pc: pc}
	return pc
}

// TestUndecryptedMessageReservesAndReleasesMemory verifies that when decryption
// fails under ConsumerCryptoFailureActionConsume with EnableAutoScaledReceiverQueueSize,
// MessageReceived charges each queued message to the client memory limit so
// dispatcher releasing it leaves CurrentUsage balanced at zero instead of
// drifting negative.
// Regression test for https://github.com/apache/pulsar-client-go/issues/1632.
func TestUndecryptedMessageReservesAndReleasesMemory(t *testing.T) {
	payloads := [][]byte{
		[]byte("short"),
		[]byte("medium-encrypted-payload"),
		[]byte("a-longer-encrypted-message-payload-for-accounting"),
	}

	t.Run("autoReceiverQueueSize enabled", func(t *testing.T) {
		memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
		pc := newUndecryptableConsumePartitionConsumer(t, memLimit, true, len(payloads))

		expectedCiphers := make([][]byte, len(payloads))
		var expectedUsage int64
		for i, p := range payloads {
			frame, cipher := buildEncryptedWireMessage(t, p, uint64(i))
			expectedCiphers[i] = cipher

			cmd := &pb.CommandMessage{
				MessageId: &pb.MessageIdData{
					LedgerId: proto.Uint64(1),
					EntryId:  proto.Uint64(uint64(i)),
				},
			}
			require.NoError(t, pc.MessageReceived(cmd, internal.NewBufferWrapper(frame)))

			expectedUsage += int64(len(cipher))
			assert.Equal(t, expectedUsage, memLimit.CurrentUsage())
			assert.Equal(t, int32(i+1), pc.incomingMessages.Load())
		}

		dispatcherDone := make(chan struct{})
		var stopOnce sync.Once
		stopDispatcher := func() {
			stopOnce.Do(func() {
				close(pc.closeCh)
				select {
				case <-dispatcherDone:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for dispatcher to exit")
				}
			})
		}
		go func() {
			defer close(dispatcherDone)
			pc.dispatcher()
		}()
		t.Cleanup(stopDispatcher)

		for i, expectedCipher := range expectedCiphers {
			select {
			case cm := <-pc.messageCh:
				assert.Equal(t, expectedCipher, cm.Payload())
				assert.NotNil(t, cm.GetEncryptionContext())
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for undecrypted message %d from dispatcher", i)
			}
		}

		stopDispatcher()

		assert.Zero(t, memLimit.CurrentUsage())
		assert.Zero(t, pc.incomingMessages.Load())
	})

	t.Run("autoReceiverQueueSize disabled", func(t *testing.T) {
		memLimit := internal.NewMemoryLimitController(defaultMemoryLimitBytes, defaultMemoryLimitTriggerThreshold)
		pc := newUndecryptableConsumePartitionConsumer(t, memLimit, false, 1)

		frame, cipher := buildEncryptedWireMessage(t, payloads[0], 0)
		cmd := &pb.CommandMessage{
			MessageId: &pb.MessageIdData{
				LedgerId: proto.Uint64(1),
				EntryId:  proto.Uint64(0),
			},
		}
		require.NoError(t, pc.MessageReceived(cmd, internal.NewBufferWrapper(frame)))
		assert.Zero(t, memLimit.CurrentUsage())

		dispatcherDone := make(chan struct{})
		var stopOnce sync.Once
		stopDispatcher := func() {
			stopOnce.Do(func() {
				close(pc.closeCh)
				select {
				case <-dispatcherDone:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for dispatcher to exit")
				}
			})
		}
		go func() {
			defer close(dispatcherDone)
			pc.dispatcher()
		}()
		t.Cleanup(stopDispatcher)

		select {
		case cm := <-pc.messageCh:
			assert.Equal(t, cipher, cm.Payload())
			assert.NotNil(t, cm.GetEncryptionContext())
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for undecrypted message from dispatcher")
		}

		stopDispatcher()

		assert.Zero(t, memLimit.CurrentUsage())
	})
}

// TestUndecryptedMessageTriggersReceiverQueueShrink verifies that charging an
// undecrypted message queued under ConsumerCryptoFailureActionConsume triggers
// the registered receiver queue shrink callback once client memory usage crosses
// the memory limit threshold, and keeps charging past the limit via ForceReserveMemory.
// Regression test for https://github.com/apache/pulsar-client-go/issues/1632.
func TestUndecryptedMessageTriggersReceiverQueueShrink(t *testing.T) {
	frame1, cipher1 := buildEncryptedWireMessage(t, make([]byte, 1024), 0)
	frame2, cipher2 := buildEncryptedWireMessage(t, make([]byte, 1024), 1)
	require.Equal(t, len(cipher1), len(cipher2))
	encryptedSize := int64(len(cipher1))

	// Set the memory limit just below one encrypted payload so the first buffered
	// message crosses the 95% shrink threshold (defaultMemoryLimitTriggerThreshold)
	// and puts CurrentUsage strictly above the limit. The second message then
	// confirms ForceReserveMemory is used rather than TryReserveMemory, which
	// rejects reservations once CurrentUsage > limit.
	memLimit := internal.NewMemoryLimitController(encryptedSize-1, defaultMemoryLimitTriggerThreshold)
	pc := newUndecryptableConsumePartitionConsumer(t, memLimit, true, 2)
	pc.currentQueueSize.Store(16)
	memLimit.RegisterTrigger(pc.shrinkReceiverQueueSize)

	cmd1 := &pb.CommandMessage{
		MessageId: &pb.MessageIdData{
			LedgerId: proto.Uint64(1),
			EntryId:  proto.Uint64(0),
		},
	}
	require.NoError(t, pc.MessageReceived(cmd1, internal.NewBufferWrapper(frame1)))
	assert.Equal(t, encryptedSize, memLimit.CurrentUsage())

	// shrinkReceiverQueueSize halves currentQueueSize from 16 to 8
	// (clamped by minSize = initialReceiverQueueSize = 1) and adjusts
	// availablePermits by newSize - oldSize = -8.
	assert.Eventually(t, func() bool {
		return pc.currentQueueSize.Load() == 8 && pc.availablePermits.get() == -8
	}, 5*time.Second, 10*time.Millisecond)

	cmd2 := &pb.CommandMessage{
		MessageId: &pb.MessageIdData{
			LedgerId: proto.Uint64(1),
			EntryId:  proto.Uint64(1),
		},
	}
	require.NoError(t, pc.MessageReceived(cmd2, internal.NewBufferWrapper(frame2)))
	assert.Equal(t, 2*encryptedSize, memLimit.CurrentUsage())
}
