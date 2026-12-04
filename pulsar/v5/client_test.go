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
	"crypto/tls"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/crypto"
)

func TestToV4ClientOptions(t *testing.T) {
	auth := NewAuthenticationToken("tok")
	reg := prometheus.NewRegistry()
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	o := ClientOptions{
		URL:                        "pulsar://h:6650",
		ListenerName:               "ln",
		ConnectionTimeout:          time.Second,
		OperationTimeout:           2 * time.Second,
		KeepAliveInterval:          3 * time.Second,
		ConnectionMaxIdleTime:      4 * time.Second,
		MaxConnectionsPerBroker:    5,
		Authentication:             auth,
		TLSTrustCertsFilePath:      "trust",
		TLSCertificateFile:         "cert",
		TLSKeyFilePath:             "key",
		TLSAllowInsecureConnection: true,
		TLSValidateHostname:        true,
		TLSConfig:                  cfg,
		MemoryLimitBytes:           1 << 20,
		Logger:                     slog.Default(),
		MetricsRegisterer:          reg,
		MetricsCardinality:         MetricsCardinality(2),
	}
	v := toV4ClientOptions(o)
	assert.Equal(t, o.URL, v.URL)
	assert.Equal(t, o.ListenerName, v.ListenerName)
	assert.Equal(t, o.ConnectionTimeout, v.ConnectionTimeout)
	assert.Equal(t, o.OperationTimeout, v.OperationTimeout)
	assert.Equal(t, o.KeepAliveInterval, v.KeepAliveInterval)
	assert.Equal(t, o.ConnectionMaxIdleTime, v.ConnectionMaxIdleTime)
	assert.Equal(t, 5, v.MaxConnectionsPerBroker)
	assert.Equal(t, auth, v.Authentication)
	assert.Equal(t, "trust", v.TLSTrustCertsFilePath)
	assert.Equal(t, "cert", v.TLSCertificateFile)
	assert.Equal(t, "key", v.TLSKeyFilePath)
	assert.True(t, v.TLSAllowInsecureConnection)
	assert.True(t, v.TLSValidateHostname)
	assert.Same(t, cfg, v.TLSConfig)
	assert.Equal(t, int64(1<<20), v.MemoryLimitBytes)
	assert.NotNil(t, v.Logger)
	assert.Equal(t, reg, v.MetricsRegisterer)
	assert.Equal(t, o.MetricsCardinality, v.MetricsCardinality)

	assert.Nil(t, toV4ClientOptions(ClientOptions{}).Logger)
}

// TestOptionsNeedOnlyThisPackage configures metrics and encryption with the identifiers of this
// package alone.
func TestOptionsNeedOnlyThisPackage(t *testing.T) {
	assert.Equal(t, pulsar.MetricsCardinalityNone, MetricsCardinalityNone)
	assert.Equal(t, pulsar.MetricsCardinalityTenant, MetricsCardinalityTenant)
	assert.Equal(t, pulsar.MetricsCardinalityNamespace, MetricsCardinalityNamespace)
	assert.Equal(t, pulsar.MetricsCardinalityTopic, MetricsCardinalityTopic)

	keys := NewFileKeyReader("../crypto/testdata/pub_key_rsa.pem", "../crypto/testdata/pri_key_rsa.pem")
	enc := ProducerEncryptionInfo{KeyReader: keys, Keys: []string{"app"},
		ProducerCryptoFailureAction: ProducerCryptoFailureActionSend}
	dec := MessageDecryptionInfo{KeyReader: keys, ConsumerCryptoFailureAction: ConsumerCryptoFailureActionConsume}
	assert.Equal(t, crypto.ProducerCryptoFailureActionSend, enc.ProducerCryptoFailureAction)
	assert.Equal(t, crypto.ConsumerCryptoFailureActionConsume, dec.ConsumerCryptoFailureAction)
	assert.Equal(t, crypto.ProducerCryptoFailureActionFail, ProducerCryptoFailureActionFail)
	assert.Equal(t, crypto.ConsumerCryptoFailureActionFail, ConsumerCryptoFailureActionFail)
	assert.Equal(t, crypto.ConsumerCryptoFailureActionDiscard, ConsumerCryptoFailureActionDiscard)

	pub, err := enc.KeyReader.PublicKey("app", nil)
	require.NoError(t, err)
	assert.Equal(t, "app", pub.Name())
	assert.NotEmpty(t, pub.Key())
	priv, err := dec.KeyReader.PrivateKey("app", nil)
	require.NoError(t, err)
	assert.NotEmpty(t, priv.Key())

	var custom EncryptionKeyInfo = *NewEncryptionKeyInfo("k", []byte{1}, map[string]string{"v": "1"})
	assert.Equal(t, "k", custom.Name())
}

func TestNewClientRejectsBadURL(t *testing.T) {
	for _, u := range []string{"", "://bad", "localhost:6650", "ftp://x"} {
		_, err := NewClient(ClientOptions{URL: u})
		assert.True(t, errors.Is(err, ErrInvalidServiceURL), u)
	}
}

type fakeChild struct{ closed int }

func (f *fakeChild) closeByClient() { f.closed++ }

// barrierChild finishes closing only once every child of the barrier has started closing, which
// only a Client that closes its children concurrently allows.
type barrierChild struct {
	started *sync.WaitGroup
	closed  atomic.Int32
}

func (b *barrierChild) closeByClient() {
	b.started.Done()
	b.started.Wait()
	b.closed.Add(1)
}

func TestClientClosesChildrenConcurrently(t *testing.T) {
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650", Logger: quietLogger()})
	require.NoError(t, err)
	const n = 3
	var started sync.WaitGroup
	started.Add(n)
	children := make([]*barrierChild, n)
	for i := range children {
		children[i] = &barrierChild{started: &started}
		require.NoError(t, c.addChild(children[i]))
	}

	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Close did not close the children concurrently")
	}
	for i, ch := range children {
		assert.Equal(t, int32(1), ch.closed.Load(), "child %d is closed once", i)
	}
	require.NoError(t, c.Close(), "Close is idempotent")
	assert.ErrorIs(t, c.addChild(&fakeChild{}), ErrAlreadyClosed)
}

func TestClientCloseIdempotent(t *testing.T) {
	c, err := NewClient(ClientOptions{URL: "pulsar://localhost:6650"})
	require.NoError(t, err)
	require.NotNil(t, c.internals)
	ch := &fakeChild{}
	require.NoError(t, c.addChild(ch))
	gone := &fakeChild{}
	require.NoError(t, c.addChild(gone))
	c.removeChild(gone)

	require.NoError(t, c.Close())
	require.NoError(t, c.Close())
	assert.Equal(t, 1, ch.closed)
	assert.Equal(t, 0, gone.closed)
	assert.True(t, errors.Is(c.addChild(&fakeChild{}), ErrAlreadyClosed))
}
