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
	"encoding/binary"
	"io"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/auth"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type handshakeServer struct {
	ln         net.Listener
	accepted   atomic.Int64
	acceptDone chan struct{}

	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func newHandshakeServer(t *testing.T) *handshakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &handshakeServer{
		ln:         ln,
		acceptDone: make(chan struct{}),
		conns:      make(map[net.Conn]struct{}),
	}
	go s.acceptLoop()
	return s
}

func (s *handshakeServer) addrURL() *url.URL {
	return &url.URL{Scheme: "pulsar", Host: s.ln.Addr().String()}
}

func (s *handshakeServer) acceptLoop() {
	defer close(s.acceptDone)
	for {
		cnx, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.accepted.Add(1)
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = cnx.Close()
			return
		}
		s.conns[cnx] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serveConn(cnx)
	}
}

func (s *handshakeServer) serveConn(cnx net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, cnx)
		s.mu.Unlock()
		_ = cnx.Close()
	}()
	for {
		cmd, err := readPoolTestFrame(cnx)
		if err != nil {
			return
		}
		var resp *pb.BaseCommand
		switch cmd.GetType() {
		case pb.BaseCommand_CONNECT:
			t := pb.BaseCommand_CONNECTED
			resp = &pb.BaseCommand{
				Type:      &t,
				Connected: &pb.CommandConnected{ServerVersion: proto.String("test-broker")},
			}
		case pb.BaseCommand_PING:
			t := pb.BaseCommand_PONG
			resp = &pb.BaseCommand{
				Type: &t,
				Pong: &pb.CommandPong{},
			}
		}
		if resp != nil {
			if err := writePoolTestFrame(cnx, resp); err != nil {
				return
			}
		}
	}
}

func (s *handshakeServer) activeConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func (s *handshakeServer) drainAccepted(t *testing.T) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", s.ln.Addr().String(), 2*time.Second)
	require.NoError(t, err)
	defer conn.Close()

	require.NoError(t, conn.SetDeadline(time.Now().Add(2*time.Second)))
	pingType := pb.BaseCommand_PING
	require.NoError(t, writePoolTestFrame(conn, &pb.BaseCommand{
		Type: &pingType,
		Ping: &pb.CommandPing{},
	}))
	resp, err := readPoolTestFrame(conn)
	require.NoError(t, err)
	require.Equal(t, pb.BaseCommand_PONG, resp.GetType())
}

func (s *handshakeServer) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	_ = s.ln.Close()
	for cnx := range s.conns {
		_ = cnx.Close()
	}
	s.mu.Unlock()
	<-s.acceptDone
	s.wg.Wait()
}

func readPoolTestFrame(r io.Reader) (*pb.BaseCommand, error) {
	var sizeBuf [4]byte
	if _, err := io.ReadFull(r, sizeBuf[:]); err != nil {
		return nil, err
	}
	frameSize := binary.BigEndian.Uint32(sizeBuf[:])
	frame := make([]byte, frameSize)
	if _, err := io.ReadFull(r, frame); err != nil {
		return nil, err
	}
	cmdSize := binary.BigEndian.Uint32(frame[:4])
	var cmd pb.BaseCommand
	if err := proto.Unmarshal(frame[4:4+cmdSize], &cmd); err != nil {
		return nil, err
	}
	return &cmd, nil
}

func writePoolTestFrame(w io.Writer, cmd *pb.BaseCommand) error {
	cmdBytes, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	cmdSize := uint32(len(cmdBytes))
	frameSize := 4 + cmdSize
	buf := make([]byte, 8+len(cmdBytes))
	binary.BigEndian.PutUint32(buf[0:4], frameSize)
	binary.BigEndian.PutUint32(buf[4:8], cmdSize)
	copy(buf[8:], cmdBytes)
	_, err = w.Write(buf)
	return err
}

func newTestConnectionPool() ConnectionPool {
	return NewConnectionPool(
		nil,
		auth.NewAuthDisabled(),
		2*time.Second,
		30*time.Second,
		4,
		log.DefaultNopLogger(),
		NewMetricsProvider(1, map[string]string{}, prometheus.NewRegistry()),
		"",
		time.Minute,
	)
}

func TestConnectionPoolRejectsGetConnectionAfterClose(t *testing.T) {
	t.Run("after active connection", func(t *testing.T) {
		srv := newHandshakeServer(t)
		defer srv.close()

		pool := newTestConnectionPool()
		addr := srv.addrURL()

		cnx, err := pool.GetConnection(addr, addr, 0)
		require.NoError(t, err)
		require.NotNil(t, cnx)
		require.Equal(t, int64(1), srv.accepted.Load())
		require.Len(t, pool.GetConnections(), 1)

		pool.Close()
		pool.Close()

		select {
		case <-cnx.WaitForClose():
		case <-time.After(5 * time.Second):
			t.Fatal("existing connection was not closed when pool closed")
		}
		assert.Empty(t, pool.GetConnections())

		for _, keySuffix := range []int32{0, 1} {
			got, err := pool.GetConnection(addr, addr, keySuffix)
			assert.Nil(t, got)
			assert.ErrorIs(t, err, ErrConnectionPoolClosed)
		}
		assert.Empty(t, pool.GetConnections())
		assert.Equal(t, int64(1), srv.accepted.Load())
	})

	t.Run("before any connection", func(t *testing.T) {
		srv := newHandshakeServer(t)
		defer srv.close()

		pool := newTestConnectionPool()
		addr := srv.addrURL()

		pool.Close()

		got, err := pool.GetConnection(addr, addr, 0)
		assert.Nil(t, got)
		assert.ErrorIs(t, err, ErrConnectionPoolClosed)
		assert.Empty(t, pool.GetConnections())
		assert.Equal(t, int64(0), srv.accepted.Load())
	})
}

func TestConnectionPoolConcurrentCloseAndGetConnection(t *testing.T) {
	srv := newHandshakeServer(t)
	defer srv.close()

	pool := newTestConnectionPool()
	addr := srv.addrURL()

	const workers = 8
	startCh := make(chan struct{})
	stopCh := make(chan struct{})
	var stopOnce sync.Once
	stopWorkers := func() {
		stopOnce.Do(func() { close(stopCh) })
	}
	var keySuffix atomic.Int32

	var wg sync.WaitGroup
	defer func() {
		pool.Close()
		stopWorkers()
		wg.Wait()
	}()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				_, err := pool.GetConnection(addr, addr, keySuffix.Add(1))
				if err != nil {
					select {
					case <-stopCh:
						return
					case <-time.After(time.Millisecond):
					}
				}
			}
		}()
	}

	close(startCh)
	require.Eventually(t, func() bool {
		return srv.accepted.Load() > 0
	}, 5*time.Second, time.Millisecond)

	var closeWG sync.WaitGroup
	for i := 0; i < 2; i++ {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			pool.Close()
		}()
	}
	closeWG.Wait()
	// Flush pre-Close connections still queued in the listener backlog.
	srv.drainAccepted(t)
	acceptedAfterClose := srv.accepted.Load()

	time.Sleep(150 * time.Millisecond)
	stopWorkers()
	wg.Wait()

	assert.Equal(t, acceptedAfterClose, srv.accepted.Load(),
		"server must not accept new connections after pool.Close returns")
	assert.Empty(t, pool.GetConnections())
	assert.Eventually(t, func() bool {
		return srv.activeConns() == 0
	}, 5*time.Second, 10*time.Millisecond,
		"server must have no remaining open connections after pool.Close")

	got, err := pool.GetConnection(addr, addr, 0)
	assert.Nil(t, got)
	assert.ErrorIs(t, err, ErrConnectionPoolClosed)
}
