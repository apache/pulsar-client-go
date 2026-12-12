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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// Integration tests run against a Pulsar standalone. PULSAR_V5_SERVICE_URL and
// PULSAR_V5_ADMIN_URL override its default addresses.
var (
	serviceURL = envOr("PULSAR_V5_SERVICE_URL", "pulsar://localhost:6650")
	adminURL   = envOr("PULSAR_V5_ADMIN_URL", "http://localhost:8080")
	// httpServiceURL is the broker's HTTP service URL, which the client can be given instead of
	// serviceURL; PULSAR_V5_HTTP_SERVICE_URL overrides it, which is the admin URL by default.
	httpServiceURL = envOr("PULSAR_V5_HTTP_SERVICE_URL", adminURL)
	// adminTokenFile holds the token that authenticates the admin REST calls as a superuser of the
	// CI broker, which has authorization on; the client connections stay anonymous.
	// PULSAR_V5_ADMIN_TOKEN_FILE overrides it. The calls are anonymous when the file does not exist.
	adminTokenFile = envOr("PULSAR_V5_ADMIN_TOKEN_FILE", "../../integration-tests/tokens/admin-token")
)

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// quietLogger discards the client's logs, which keeps the test output readable.
func quietLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// newTestClient returns a client of serviceURL that is closed when the test ends.
func newTestClient(t *testing.T) *Client {
	t.Helper()
	c, err := NewClient(ClientOptions{URL: serviceURL, Logger: quietLogger()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// testNamespace is the namespace of the integration tests' topics. It is not public/default,
// whose policies the tests of other packages change while they share the broker: a
// max_topics_per_namespace set there fails every creation of a segment
// (https://github.com/apache/pulsar/issues/27934).
const testNamespace = "public/v5-test"

var testNamespaceCreated struct {
	sync.Mutex
	done bool
}

// ensureTestNamespace creates testNamespace once in the test binary.
func ensureTestNamespace(t *testing.T) {
	t.Helper()
	testNamespaceCreated.Lock()
	defer testNamespaceCreated.Unlock()
	if !testNamespaceCreated.done {
		ensureNamespace(t, testNamespace)
		testNamespaceCreated.done = true
	}
}

// newTopicName returns a unique scalable topic name in testNamespace, which it creates if needed.
func newTopicName(t *testing.T, prefix string) string {
	t.Helper()
	ensureTestNamespace(t)
	return newTopicNameIn(t, testNamespace, prefix)
}

// newTopicNameIn returns a unique scalable topic name in the namespace ns (tenant/namespace).
func newTopicNameIn(t *testing.T, ns, prefix string) string {
	t.Helper()
	return fmt.Sprintf("topic://%s/%s-%d", ns, prefix, time.Now().UnixNano())
}

// dedupNamespace is a namespace with deduplication enabled, for the tests that need it: the
// segments of a scalable topic follow the policies of its namespace.
const dedupNamespace = "public/v5-dedup"

// ensureDedupNamespace creates dedupNamespace if it does not exist, and enables deduplication on
// it.
func ensureDedupNamespace(t *testing.T) {
	t.Helper()
	ensureNamespace(t, dedupNamespace)
	adminDo(t, http.MethodPost, "/admin/v2/namespaces/"+dedupNamespace+"/deduplication", true, http.StatusNoContent)
}

// newTestNamespace creates and returns a namespace of its own for a test: "public/v5-<prefix>-<nanos>".
func newTestNamespace(t *testing.T, prefix string) string {
	t.Helper()
	ns := fmt.Sprintf("public/v5-%s-%d", prefix, time.Now().UnixNano())
	ensureNamespace(t, ns)
	return ns
}

// ensureNamespace creates the namespace ns (tenant/namespace) if it does not exist.
func ensureNamespace(t *testing.T, ns string) {
	t.Helper()
	status, body := adminRequest(t, http.MethodPut, "/admin/v2/namespaces/"+ns, nil)
	require.Contains(t, []int{http.StatusNoContent, http.StatusConflict}, status,
		"creating namespace %s: %s", ns, body)
}

// unloadNamespace unloads the namespace ns (tenant/namespace): the broker closes every topic of
// ns, including the segments of its scalable topics, and the clients reconnect to them. The
// controllers of the scalable topics, which are elected through the metadata store rather than
// owned with the namespace, stay in place. Tests that unload use a namespace of their own, so that
// the tests of other packages, which share the broker, are not disturbed.
func unloadNamespace(t *testing.T, ns string) {
	t.Helper()
	adminDo(t, http.MethodPut, "/admin/v2/namespaces/"+ns+"/unload", nil, http.StatusNoContent)
}

var adminClient = &http.Client{Timeout: 30 * time.Second}

// adminToken returns the token in adminTokenFile, or "" when the file does not exist.
var adminToken = sync.OnceValues(func() (string, error) {
	b, err := os.ReadFile(adminTokenFile)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	return strings.TrimSpace(string(b)), err
})

// adminDo sends a request to the admin REST API, with body encoded as JSON unless it is nil, and
// returns the response body. It fails the test unless the response status is want.
func adminDo(t *testing.T, method, path string, body any, want int) []byte {
	t.Helper()
	status, data := adminRequest(t, method, path, body)
	require.Equal(t, want, status, "%s %s: %s", method, path, data)
	return data
}

// adminRequest sends a request to the admin REST API, with body encoded as JSON unless it is nil,
// and returns the response status and body.
func adminRequest(t *testing.T, method, path string, body any) (int, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(t, err)
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, adminURL+path, r)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	token, err := adminToken()
	require.NoError(t, err, "reading the admin token from %s", adminTokenFile)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := adminClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, data
}

// localName returns the escaped local name of topic, which must be a topic in testNamespace whose
// name starts with scheme.
func localName(t *testing.T, topic, scheme string) string {
	t.Helper()
	local, ok := strings.CutPrefix(topic, scheme+testNamespace+"/")
	require.True(t, ok, "%q is not a %s topic in %s", topic, scheme, testNamespace)
	return url.PathEscape(local)
}

// scalableTopicPath returns the admin API path of a topic:// topic.
func scalableTopicPath(t *testing.T, topic string) string {
	t.Helper()
	name, ok := strings.CutPrefix(topic, topicScheme)
	require.True(t, ok, "%q is not a %s topic", topic, topicScheme)
	parts := strings.SplitN(name, "/", 3)
	require.Len(t, parts, 3, "%q has no tenant, namespace and local name", topic)
	return fmt.Sprintf("/admin/v2/scalable/%s/%s/%s", parts[0], parts[1], url.PathEscape(parts[2]))
}

// createScalableTopic creates a scalable topic with n initial segments.
func createScalableTopic(t *testing.T, topic string, n int) {
	t.Helper()
	createScalableTopicWithProperties(t, topic, n, map[string]string{})
}

// createScalableTopicWithProperties creates a scalable topic with n segments and the properties
// props (the body of PUT /admin/v2/scalable/{tenant}/{ns}/{topic}). createScalableTopic calls it
// with an empty map.
func createScalableTopicWithProperties(t *testing.T, topic string, n int, props map[string]string) {
	t.Helper()
	path := fmt.Sprintf("%s?numInitialSegments=%d", scalableTopicPath(t, topic), n)
	adminDo(t, http.MethodPut, path, props, http.StatusNoContent)
}

// deleteScalableTopic deletes a scalable topic: DELETE …?force=true, 204.
func deleteScalableTopic(t *testing.T, topic string) {
	t.Helper()
	adminDo(t, http.MethodDelete, scalableTopicPath(t, topic)+"?force=true", nil, http.StatusNoContent)
}

// scalableTopicExists reports whether GET of the topic's metadata answers 200 (false on 404).
func scalableTopicExists(t *testing.T, topic string) bool {
	t.Helper()
	status, body := adminRequest(t, http.MethodGet, scalableTopicPath(t, topic), nil)
	require.Contains(t, []int{http.StatusOK, http.StatusNotFound}, status, "GET %s: %s", topic, body)
	return status == http.StatusOK
}

// scalableTopicMetadata holds the fields of the admin API's ScalableTopicMetadata that tests use.
type scalableTopicMetadata struct {
	Epoch    int64                     `json:"epoch"`
	Segments map[int64]segmentMetadata `json:"segments"` // every segment, active or not
}

// segmentMetadata holds the fields of the admin API's ScalableTopicMetadata.SegmentInfo that
// tests use.
type segmentMetadata struct {
	SegmentID int64 `json:"segmentId"`
	HashRange struct {
		Start uint16 `json:"start"`
		End   uint16 `json:"end"` // inclusive
	} `json:"hashRange"`
	State             string   `json:"state"`             // ACTIVE or SEALED
	EntryBucketSplits []uint32 `json:"entryBucketSplits"` // the bounds of its entry buckets
}

// scalableMetadata returns the metadata of a scalable topic.
func scalableMetadata(t *testing.T, topic string) scalableTopicMetadata {
	t.Helper()
	var md scalableTopicMetadata
	body := adminDo(t, http.MethodGet, scalableTopicPath(t, topic), nil, http.StatusOK)
	require.NoError(t, json.Unmarshal(body, &md), "%s", body)
	return md
}

// active returns the active segments, sorted by hash range.
func (md scalableTopicMetadata) active() []segmentMetadata {
	segs := make([]segmentMetadata, 0, len(md.Segments))
	for _, s := range md.Segments {
		if s.State == "ACTIVE" {
			segs = append(segs, s)
		}
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].HashRange.Start < segs[j].HashRange.Start })
	return segs
}

// contains reports whether the segment's hash range contains hash.
func (s segmentMetadata) contains(hash uint16) bool {
	return s.HashRange.Start <= hash && hash <= s.HashRange.End
}

// topicName returns the segment:// name of the segment of the scalable topic.
func (s segmentMetadata) topicName(t *testing.T, topic string) string {
	t.Helper()
	name, err := segmentTopicName(topic, s.HashRange.Start, s.HashRange.End, s.SegmentID)
	require.NoError(t, err)
	return name
}

// segmentProducerNames returns the names of the producers connected to a segment of a scalable
// topic, from the admin API's segment stats.
func segmentProducerNames(t *testing.T, topic string, id int64) []string {
	t.Helper()
	var stats struct {
		Producers []struct {
			ProducerName string `json:"producerName"`
		} `json:"producers"`
	}
	path := fmt.Sprintf("%s/segments/%d/stats", scalableTopicPath(t, topic), id)
	body := adminDo(t, http.MethodGet, path, nil, http.StatusOK)
	require.NoError(t, json.Unmarshal(body, &stats), "%s", body)
	names := make([]string, 0, len(stats.Producers))
	for _, p := range stats.Producers {
		names = append(names, p.ProducerName)
	}
	return names
}

// subscriptionBacklog returns how many messages of a scalable topic the subscription sub has not
// acknowledged, over all the segments, from the admin API's topic stats.
func subscriptionBacklog(t *testing.T, topic, sub string) int64 {
	t.Helper()
	var stats struct {
		Subscriptions map[string]struct {
			MsgBacklog int64 `json:"msgBacklog"`
		} `json:"subscriptions"`
	}
	body := adminDo(t, http.MethodGet, scalableTopicPath(t, topic)+"/stats", nil, http.StatusOK)
	require.NoError(t, json.Unmarshal(body, &stats), "%s", body)
	s, ok := stats.Subscriptions[sub]
	require.True(t, ok, "topic %s has no subscription %q: %s", topic, sub, body)
	return s.MsgBacklog
}

// splitSegment splits an active segment of a scalable topic in two.
func splitSegment(t *testing.T, topic string, id int64) {
	t.Helper()
	path := fmt.Sprintf("%s/split/%d", scalableTopicPath(t, topic), id)
	adminDo(t, http.MethodPost, path, nil, http.StatusNoContent)
}

// mergeSegments merges two adjacent active segments of a scalable topic.
func mergeSegments(t *testing.T, topic string, a, b int64) {
	t.Helper()
	path := fmt.Sprintf("%s/merge/%d/%d", scalableTopicPath(t, topic), a, b)
	adminDo(t, http.MethodPost, path, nil, http.StatusNoContent)
}

// createPartitionedTopic creates a persistent:// topic in testNamespace with n partitions.
func createPartitionedTopic(t *testing.T, persistentTopic string, n int) {
	t.Helper()
	ensureTestNamespace(t)
	path := fmt.Sprintf("/admin/v2/persistent/%s/%s/partitions", testNamespace,
		localName(t, persistentTopic, "persistent://"))
	adminDo(t, http.MethodPut, path, n, http.StatusNoContent)
}

// pinSegments subscribes a queue consumer named pin at the earliest message that never
// acknowledges, so that the broker keeps the sealed segments of topic and their messages (design
// §7.1, "Sealed-segment cleanup"). The consumer is closed when the test ends.
func pinSegments(t *testing.T, c *Client, topic string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	q, err := SubscribeQueue(ctx, c, StringSchema(), QueueConsumerOptions{
		Topic:           topic,
		Subscription:    "pin",
		InitialPosition: SubscriptionPositionEarliest,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.Close() })
}

// readSegment reads the first n messages of a segment topic, or of the topic a legacy segment
// wraps, with a v4 Exclusive consumer that starts at the earliest message. It fails the test if
// they do not all arrive within 10 seconds.
func readSegment(t *testing.T, c *Client, segmentTopic string, n int) []pulsar.Message {
	t.Helper()
	v, err := v5bridge.SubscribeSegment(c.v4, pulsar.ConsumerOptions{
		Topic:                       segmentTopic,
		SubscriptionName:            fmt.Sprintf("read-segment-%d", time.Now().UnixNano()),
		Type:                        pulsar.Exclusive,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest,
	}, v5bridge.SegmentConsumerOptions{})
	require.NoError(t, err)
	consumer, ok := v.(pulsar.Consumer)
	require.True(t, ok, "SubscribeSegment returned %T", v)
	defer consumer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	msgs := make([]pulsar.Message, 0, n)
	for len(msgs) < n {
		m, err := consumer.Receive(ctx)
		require.NoError(t, err, "read %d of %d messages from %s", len(msgs), n, segmentTopic)
		msgs = append(msgs, m)
	}
	return msgs
}
