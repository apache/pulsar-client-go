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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar/internal"
)

func TestAdmitSendAccounting(t *testing.T) {
	lim := internal.NewMemoryLimitController(2048, 0)
	m, err := admitSend(context.Background(), lim, 500, false)
	require.NoError(t, err)
	assert.EqualValues(t, 1524, lim.CurrentUsage(), "the payload and the overhead")
	m.release()
	assert.Zero(t, lim.CurrentUsage())
	m.release() // only the first call releases the memory
	assert.Zero(t, lim.CurrentUsage())
}

func TestSendMemoryReleasesOnceUnderConcurrency(t *testing.T) {
	lim := internal.NewMemoryLimitController(1<<20, 0)
	m, err := admitSend(context.Background(), lim, 500, false)
	require.NoError(t, err)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.release()
		}()
	}
	wg.Wait()
	assert.Zero(t, lim.CurrentUsage())
}

// The limiter lets one request go over the limit, so a send fails or waits only once usage exceeds it.
func TestAdmitSendNonBlockingFull(t *testing.T) {
	lim := internal.NewMemoryLimitController(2048, 0)
	_, err := admitSend(context.Background(), lim, 1500, false)
	require.NoError(t, err)
	_, err = admitSend(context.Background(), lim, 1000, false)
	assert.ErrorIs(t, err, ErrMemoryBufferFull)
	assert.EqualValues(t, 2524, lim.CurrentUsage())
}

func TestAdmitSendBlocksUntilReleased(t *testing.T) {
	lim := internal.NewMemoryLimitController(2048, 0)
	first, err := admitSend(context.Background(), lim, 1500, false)
	require.NoError(t, err)
	got := make(chan error, 1)
	go func() {
		_, err := admitSend(context.Background(), lim, 1000, true)
		got <- err
	}()
	select {
	case <-got:
		t.Fatal("admit returned before memory was released")
	case <-time.After(100 * time.Millisecond):
	}
	first.release()
	select {
	case err := <-got:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("admit did not return after release")
	}
}

func TestAdmitSendContextCanceled(t *testing.T) {
	lim := internal.NewMemoryLimitController(2048, 0)
	_, err := admitSend(context.Background(), lim, 1500, false)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	_, err = admitSend(ctx, lim, 1000, true)
	assert.ErrorIs(t, err, context.Canceled)
	assert.EqualValues(t, 2524, lim.CurrentUsage())
}
