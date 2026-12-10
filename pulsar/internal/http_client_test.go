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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar/auth"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// newRecordingHTTPLookupService returns an HTTP lookup service of a test server that answers
// every lookup and partitioned metadata request, and a function that returns the request targets
// the server received, as sent on the wire, since the last call.
func newRecordingHTTPLookupService(t *testing.T) (LookupService, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var targets []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		targets = append(targets, r.RequestURI)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/partitions") {
			_, _ = w.Write([]byte(`{"partitions": 0}`))
			return
		}
		_, _ = w.Write([]byte(`{"brokerUrl": "pulsar://broker-1:6650", "httpUrl": "http://broker-1:8080"}`))
	}))
	t.Cleanup(srv.Close)

	resolver, err := NewPulsarServiceNameResolver(srv.URL)
	require.NoError(t, err)
	metrics := NewMetricsProvider(4, map[string]string{}, prometheus.DefaultRegisterer)
	hc, err := NewHTTPClient(resolver, nil, 10*time.Second, log.DefaultNopLogger(), metrics, auth.NewAuthDisabled())
	require.NoError(t, err)
	t.Cleanup(hc.Close)
	ls := NewHTTPLookupService(hc, resolver, false, log.DefaultNopLogger(), metrics)
	return ls, func() []string {
		mu.Lock()
		defer mu.Unlock()
		got := targets
		targets = nil
		return got
	}
}

// TestHTTPLookupRequestTargetsOfV4Topics pins the request targets that the HTTP lookups of v4
// topics send, byte for byte, including topic names with characters that get escaped and a legacy
// name with a slash in its local name. They are the targets that the client sent before the HTTP
// lookups of segments kept their escaped slashes.
func TestHTTPLookupRequestTargetsOfV4Topics(t *testing.T) {
	ls, received := newRecordingHTTPLookupService(t)
	for _, tc := range []struct {
		topic      string
		lookup     string // the request target of the lookup
		partitions string // the request target of the partitioned metadata request
	}{
		{
			topic:      "my-topic",
			lookup:     "/lookup/v2/topic/persistent/public/default/my-topic",
			partitions: "/admin/v2/persistent/public/default/my-topic/partitions?checkAllowAutoCreation=true",
		},
		{
			topic:      "persistent://my-tenant/my-ns/my-topic-partition-3",
			lookup:     "/lookup/v2/topic/persistent/my-tenant/my-ns/my-topic-partition-3",
			partitions: "/admin/v2/persistent/my-tenant/my-ns/my-topic-partition-3/partitions?checkAllowAutoCreation=true",
		},
		{
			topic:      "non-persistent://public/default/my.topic_1~x",
			lookup:     "/lookup/v2/topic/non-persistent/public/default/my.topic_1~x",
			partitions: "/admin/v2/non-persistent/public/default/my.topic_1~x/partitions?checkAllowAutoCreation=true",
		},
		{
			topic:      "persistent://public/default/a:b=c@d",
			lookup:     "/lookup/v2/topic/persistent/public/default/a:b=c@d",
			partitions: "/admin/v2/persistent/public/default/a:b=c@d/partitions?checkAllowAutoCreation=true",
		},
		{
			topic:      "persistent://public/default/a,b;c$d&e+f",
			lookup:     "/lookup/v2/topic/persistent/public/default/a,b;c$d&e+f",
			partitions: "/admin/v2/persistent/public/default/a,b;c$d&e+f/partitions?checkAllowAutoCreation=true",
		},
		{
			topic:      "persistent://public/default/with space",
			lookup:     "/lookup/v2/topic/persistent/public/default/with+space",
			partitions: "/admin/v2/persistent/public/default/with+space/partitions?checkAllowAutoCreation=true",
		},
		{
			topic:      "persistent://public/default/100%",
			lookup:     "/lookup/v2/topic/persistent/public/default/100%25",
			partitions: "/admin/v2/persistent/public/default/100%25/partitions?checkAllowAutoCreation=true",
		},
		{
			topic:      "persistent://public/default/q?x#y",
			lookup:     "/lookup/v2/topic/persistent/public/default/q%3Fx%23y",
			partitions: "/admin/v2/persistent/public/default/q%3Fx%23y/partitions?checkAllowAutoCreation=true",
		},
		{
			topic:  "persistent://public/default/ünï-话题",
			lookup: "/lookup/v2/topic/persistent/public/default/%C3%BCn%C3%AF-%E8%AF%9D%E9%A2%98",
			partitions: "/admin/v2/persistent/public/default/%C3%BCn%C3%AF-%E8%AF%9D%E9%A2%98/partitions" +
				"?checkAllowAutoCreation=true",
		},
		{
			topic:      "persistent://public/my-cluster/default/legacy",
			lookup:     "/lookup/v2/destination/persistent/public/my-cluster/default/legacy",
			partitions: "/admin/persistent/public/my-cluster/default/legacy/partitions?checkAllowAutoCreation=true",
		},
		{
			// A legacy name whose local name has a slash, which GetTopicRestPath escapes.
			topic:      "persistent://public/my-cluster/default/a/b",
			lookup:     "/lookup/v2/destination/persistent/public/my-cluster/default/a/b",
			partitions: "/admin/persistent/public/my-cluster/default/a/b/partitions?checkAllowAutoCreation=true",
		},
	} {
		_, err := ls.Lookup(tc.topic)
		require.NoError(t, err, tc.topic)
		_, err = ls.GetPartitionedTopicMetadata(tc.topic)
		require.NoError(t, err, tc.topic)
		assert.Equal(t, []string{tc.lookup, tc.partitions}, received(), tc.topic)
	}

	// The schema requests, whose answer the test server does not give, so they fail.
	for topic, want := range map[string]string{
		"persistent://public/default/my-topic": "/admin/v2/schemas/public/default/my-topic/schema",
		"persistent://public/default/x%2Fy":    "/admin/v2/schemas/public/default/x/y/schema",
	} {
		_, _ = ls.GetSchema(topic, nil)
		assert.Equal(t, []string{want}, received(), topic)
	}
}

// TestHTTPLookupKeepsEscapedSlash checks that the HTTP lookup of a segment of a scalable topic,
// whose local name is "<parent>/<descriptor>", keeps the slash in it escaped: decoded, it would
// split the name into two path segments, and the broker would not find the topic.
func TestHTTPLookupKeepsEscapedSlash(t *testing.T) {
	ls, received := newRecordingHTTPLookupService(t)
	_, err := ls.Lookup("segment://public/default/my-topic/0000-7fff-1")
	require.NoError(t, err)
	_, err = ls.GetPartitionedTopicMetadata("segment://public/default/my-topic/0000-7fff-1")
	require.NoError(t, err)
	_, err = ls.Lookup("topic://public/default/my-topic")
	require.NoError(t, err)
	assert.Equal(t, []string{
		"/lookup/v2/topic/segment/public/default/my-topic%2F0000-7fff-1",
		"/admin/v2/segment/public/default/my-topic%2F0000-7fff-1/partitions?checkAllowAutoCreation=true",
		"/lookup/v2/topic/topic/public/default/my-topic",
	}, received())
}
