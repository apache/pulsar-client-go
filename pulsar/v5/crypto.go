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

import "github.com/apache/pulsar-client-go/pulsar/crypto"

// CryptoKeyReader reads the keys of end-to-end encryption by name: a producer encrypts the data
// key of its messages with the public keys of ProducerEncryptionInfo.Keys, and a consumer decrypts
// it with the matching private key.
type CryptoKeyReader = crypto.KeyReader

// EncryptionKeyInfo is a key that a CryptoKeyReader returns.
type EncryptionKeyInfo = crypto.EncryptionKeyInfo

// NewFileKeyReader returns a CryptoKeyReader that reads the public and the private key from the
// given PEM files, whatever the key name.
func NewFileKeyReader(publicKeyPath, privateKeyPath string) CryptoKeyReader {
	return crypto.NewFileKeyReader(publicKeyPath, privateKeyPath)
}

// NewEncryptionKeyInfo returns a key with the given name, value and metadata, for a
// CryptoKeyReader to return.
func NewEncryptionKeyInfo(name string, key []byte, metadata map[string]string) *EncryptionKeyInfo {
	return crypto.NewEncryptionKeyInfo(name, key, metadata)
}

// The actions of a producer that fails to encrypt a message, for
// ProducerEncryptionInfo.ProducerCryptoFailureAction.
const (
	// ProducerCryptoFailureActionFail fails the send. It is the default.
	ProducerCryptoFailureActionFail = crypto.ProducerCryptoFailureActionFail
	// ProducerCryptoFailureActionSend sends the message unencrypted.
	ProducerCryptoFailureActionSend = crypto.ProducerCryptoFailureActionSend
)

// The actions of a consumer that fails to decrypt a message, for
// MessageDecryptionInfo.ConsumerCryptoFailureAction.
const (
	// ConsumerCryptoFailureActionFail withholds the message and has it redelivered later. It is the
	// default.
	ConsumerCryptoFailureActionFail = crypto.ConsumerCryptoFailureActionFail
	// ConsumerCryptoFailureActionDiscard acknowledges the message without delivering it.
	ConsumerCryptoFailureActionDiscard = crypto.ConsumerCryptoFailureActionDiscard
	// ConsumerCryptoFailureActionConsume delivers the message with its payload still encrypted,
	// which its Value then fails to decode.
	ConsumerCryptoFailureActionConsume = crypto.ConsumerCryptoFailureActionConsume
)
