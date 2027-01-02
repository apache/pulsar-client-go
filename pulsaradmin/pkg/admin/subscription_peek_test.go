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

package admin

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/golang/protobuf/proto" //nolint:staticcheck
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/rest"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/utils"
)

// peekReply is what the fake broker answers for one position of the backlog.
type peekReply func(t *testing.T, w http.ResponseWriter)

func peekError(status int, reason string) peekReply {
	return func(t *testing.T, w http.ResponseWriter) {
		w.WriteHeader(status)
		_, err := fmt.Fprintf(w, `{"reason":%q}`, reason)
		assert.NoError(t, err)
	}
}

func peekSingle(payload string) peekReply {
	return func(t *testing.T, w http.ResponseWriter) {
		w.Header().Set("X-Pulsar-Message-ID", "1:1")
		_, err := io.WriteString(w, payload)
		assert.NoError(t, err)
	}
}

func peekBatch(payloads ...string) peekReply {
	return func(t *testing.T, w http.ResponseWriter) {
		var data []byte
		for _, payload := range payloads {
			meta, err := proto.Marshal(&utils.SingleMessageMetadata{PayloadSize: proto.Int32(int32(len(payload)))})
			assert.NoError(t, err)
			data = binary.BigEndian.AppendUint32(data, uint32(len(meta)))
			data = append(data, meta...)
			data = append(data, payload...)
		}
		w.Header().Set("X-Pulsar-Message-ID", "1:1")
		w.Header().Set(BatchHeader, strconv.Itoa(len(payloads)))
		_, err := w.Write(data)
		assert.NoError(t, err)
	}
}

// newPeekTestClient returns a client for a fake broker that has the given replies at positions 1, 2, ...
// and no message after them. The returned counter is the number of requests so far.
func newPeekTestClient(t *testing.T, replies ...peekReply) (Client, *int) {
	t.Helper()

	requests := 0
	client, _ := newTopicPolicyTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		requests++
		const prefix = "/admin/v2/persistent/public/default/peek/subscription/sub/position/"
		position, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, prefix))
		if !assert.NoError(t, err) || !assert.Equal(t, requests, position) || position > len(replies) {
			peekError(http.StatusNotFound, "Message not found")(t, w)
			return
		}
		replies[position-1](t, w)
	})
	return client, &requests
}

func TestPeekMessagesCount(t *testing.T) {
	a, b, batch := peekSingle("a"), peekSingle("b"), peekBatch("1", "2", "3", "4", "5")

	for _, test := range []struct {
		name     string
		backlog  []peekReply
		n        int
		want     []string
		requests int
	}{
		{"backlog shorter than n", []peekReply{a, b}, 10, []string{"a", "b"}, 3},
		{"backlog as long as n", []peekReply{a, b}, 2, []string{"a", "b"}, 2},
		{"backlog longer than n", []peekReply{a, b}, 1, []string{"a"}, 1},
		{"empty backlog", nil, 10, []string{}, 1},
		{"batch bigger than n", []peekReply{batch}, 2, []string{"1", "2"}, 1},
		{"batch as big as n", []peekReply{batch, a}, 5, []string{"1", "2", "3", "4", "5"}, 1},
		{"batch in the middle", []peekReply{a, batch, b}, 7, []string{"a", "1", "2", "3", "4", "5", "b"}, 3},
		{"batch in the middle is cut", []peekReply{a, batch, b}, 3, []string{"a", "1", "2"}, 2},
		{"backlog with a batch shorter than n", []peekReply{batch, a}, 10, []string{"1", "2", "3", "4", "5", "a"}, 3},
		{"topic is gone after the first message", []peekReply{a, peekError(http.StatusNotFound, "Topic not found")},
			10, []string{"a"}, 2},
		{"zero", []peekReply{a}, 0, []string{}, 0},
		{"negative", []peekReply{a}, -1, []string{}, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, requests := newPeekTestClient(t, test.backlog...)
			msgs, err := client.Subscriptions().PeekMessages(*mustTopicName(t, "public/default/peek"), "sub", test.n)
			require.NoError(t, err)

			got := make([]string, 0, len(msgs))
			for _, msg := range msgs {
				got = append(got, string(msg.Payload))
			}
			assert.Equal(t, test.want, got)
			assert.Equal(t, test.requests, *requests)
		})
	}
}

func TestPeekMessagesErrors(t *testing.T) {
	a := peekSingle("a")

	for _, test := range []struct {
		name    string
		backlog []peekReply
		want    rest.Error
	}{
		{"missing topic", []peekReply{peekError(http.StatusNotFound, "Topic not found")},
			rest.Error{Code: http.StatusNotFound, Reason: "Topic not found"}},
		{"missing subscription", []peekReply{peekError(http.StatusNotFound, "Subscription not found")},
			rest.Error{Code: http.StatusNotFound, Reason: "Subscription not found"}},
		{"server error halfway", []peekReply{a, peekError(http.StatusInternalServerError, "boom")},
			rest.Error{Code: http.StatusInternalServerError, Reason: "boom"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newPeekTestClient(t, test.backlog...)
			msgs, err := client.Subscriptions().PeekMessages(*mustTopicName(t, "public/default/peek"), "sub", 10)
			assert.Equal(t, test.want, err)
			assert.Nil(t, msgs)
		})
	}

	t.Run("response without messages", func(t *testing.T) {
		client, requests := newPeekTestClient(t, a, peekBatch(), a)
		msgs, err := client.Subscriptions().PeekMessages(*mustTopicName(t, "public/default/peek"), "sub", 10)
		require.EqualError(t, err, "no messages in the response for position 2")
		assert.Nil(t, msgs)
		assert.Equal(t, 2, *requests)
	})

	t.Run("canceled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client, requests := newPeekTestClient(t, a, func(t *testing.T, w http.ResponseWriter) {
			cancel()
			a(t, w)
		}, a)
		msgs, err := client.Subscriptions().PeekMessagesWithContext(
			ctx, *mustTopicName(t, "public/default/peek"), "sub", 10)
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, msgs)
		assert.Equal(t, 2, *requests)
	})
}
