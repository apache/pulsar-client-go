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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/auth"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/require"
)

// handshakeResult is what the test TLS server observed for one connection.
type handshakeResult struct {
	curve tls.CurveID
	err   error
}

// startTLSServer starts a TLS 1.3 server that completes one handshake per accepted
// connection and reports the key-exchange group that was negotiated. It does not speak
// the Pulsar protocol: the tests only care about the TLS handshake, which finishes
// before the client sends its CONNECT command.
func startTLSServer(t *testing.T, curves []tls.CurveID) (addr string, results <-chan handshakeResult) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates:     []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: curves,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	ch := make(chan handshakeResult, 8)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				tlsConn := conn.(*tls.Conn)
				_ = tlsConn.SetDeadline(time.Now().Add(10 * time.Second))
				if err := tlsConn.Handshake(); err != nil {
					ch <- handshakeResult{err: err}
					return
				}
				ch <- handshakeResult{curve: tlsConn.ConnectionState().CurveID}
			}()
		}
	}()
	return ln.Addr().String(), ch
}

// connectTo makes a client connection use the connection code path (getTLSConfig and
// tls.DialWithDialer) against addr, and returns whether the TLS connection was established.
func connectTo(addr string, tlsOptions *TLSOptions) bool {
	c := newConnection(connectionOptions{
		logicalAddr:       &url.URL{Host: addr},
		physicalAddr:      &url.URL{Host: addr},
		tls:               tlsOptions,
		auth:              auth.NewAuthDisabled(),
		connectionTimeout: 5 * time.Second,
		keepAliveInterval: 30 * time.Second,
		logger:            log.DefaultNopLogger(),
		metrics:           newMockMetrics(),
	})
	defer c.Close()
	return c.connect()
}

func awaitHandshake(t *testing.T, results <-chan handshakeResult) handshakeResult {
	t.Helper()
	select {
	case r := <-results:
		return r
	case <-time.After(15 * time.Second):
		require.Fail(t, "timed out waiting for the server to finish the TLS handshake")
		return handshakeResult{}
	}
}

// With the default TLS options the client does not restrict the key-exchange groups, so it
// follows the Go standard library default. Since Go 1.24 that default offers the hybrid
// post-quantum group X25519MLKEM768 first. A server that accepts only that group must
// therefore be reachable without any client-side configuration.
func TestTLSConnectionNegotiatesPostQuantumHybridByDefault(t *testing.T) {
	addr, results := startTLSServer(t, []tls.CurveID{tls.X25519MLKEM768})

	require.True(t, connectTo(addr, &TLSOptions{AllowInsecureConnection: true}))

	r := awaitHandshake(t, results)
	require.NoError(t, r.err)
	require.Equal(t, tls.X25519MLKEM768, r.curve)
}

// A server without the hybrid group must still be reachable: the client falls back to a
// classical group.
func TestTLSConnectionFallsBackToClassicalKeyExchange(t *testing.T) {
	addr, results := startTLSServer(t, []tls.CurveID{tls.X25519})

	require.True(t, connectTo(addr, &TLSOptions{AllowInsecureConnection: true}))

	r := awaitHandshake(t, results)
	require.NoError(t, r.err)
	require.Equal(t, tls.X25519, r.curve)
}

// TLSConfig is how applications control key exchange. Pinning the curve preferences to the
// hybrid group makes the connection fail against a classical-only server instead of
// silently downgrading, and succeeds against a hybrid server.
func TestTLSConnectionWithCustomCurvePreferences(t *testing.T) {
	hybridOnly := &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec // self-signed test certificate
		CurvePreferences:   []tls.CurveID{tls.X25519MLKEM768},
	}

	t.Run("hybrid server", func(t *testing.T) {
		addr, results := startTLSServer(t, []tls.CurveID{tls.X25519MLKEM768, tls.X25519})

		require.True(t, connectTo(addr, &TLSOptions{TLSConfig: hybridOnly}))

		r := awaitHandshake(t, results)
		require.NoError(t, r.err)
		require.Equal(t, tls.X25519MLKEM768, r.curve)
	})

	t.Run("classical-only server is refused", func(t *testing.T) {
		addr, results := startTLSServer(t, []tls.CurveID{tls.X25519})

		require.False(t, connectTo(addr, &TLSOptions{TLSConfig: hybridOnly}))

		r := awaitHandshake(t, results)
		require.Error(t, r.err)
	})
}
