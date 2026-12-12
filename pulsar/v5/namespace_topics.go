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
	"slices"
	"sync"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/log"
)

// nsChild is what a namespace consumer runs for each topic of its set.
type nsChild interface{ Close() error }

// namespaceTopics keeps one child per topic of the newest set a namespace consumer was offered.
// Reconciling is level-triggered: start, then the reconcile goroutine, diff the newest set against
// the topics they track. A topic that joins is attached on a goroutine of its own, and retried
// with a backoff of its own until it attaches or leaves. A topic that leaves has its attach
// cancelled, its retry stopped and its child closed, on a goroutine that close waits for.
//
// mu guards the state below it, and the entries of topics. attach, a child's Close and onClosed
// never run with mu held.
type namespaceTopics[C nsChild] struct {
	attach   func(ctx context.Context, topic string) (C, error)
	onClosed func(topic string, child C)
	log      log.Logger
	// newRetryBackoff returns the backoff of the retries of the attach of a topic that joins the
	// set. Tests set it before start.
	newRetryBackoff func() *backoff

	ctx     context.Context // the parent of the attach contexts, cancelled by close
	cancel  context.CancelFunc
	wake    chan struct{}  // capacity 1: signals the reconcile goroutine that a set was offered
	closing chan struct{}  // closed by close, to stop the reconcile goroutine
	wg      sync.WaitGroup // the reconcile goroutine, the attaches, the retries and the closes

	mu      sync.Mutex
	offered []string                      // the newest offered set
	hasSet  bool                          // whether offered holds a set
	topics  map[string]*namespaceTopic[C] // attached, attaching or waiting to retry; emptied by close
	closed  bool
}

// namespaceTopic is a topic of the set. An entry is never reused: a topic that leaves and joins
// again gets a new entry, so a new attach context and a new backoff.
type namespaceTopic[C nsChild] struct {
	ctx      context.Context // the attach context, cancelled when the topic leaves or on close
	cancel   context.CancelFunc
	backoff  *backoff
	retry    *time.Timer   // the pending retry, if any
	child    C             // valid if attached
	attached bool          // whether an attach returned child
	tried    chan struct{} // closed once the first attempt has returned
}

// newNamespaceTopics returns the children of a namespace consumer. attach makes the child of a
// topic; ctx ends when the topic leaves the set or close is called. onClosed, if not nil, runs
// after a child's Close has returned. attach and onClosed run on goroutines that close waits for,
// so they must not take a lock that a caller of close holds.
func newNamespaceTopics[C nsChild](attach func(ctx context.Context, topic string) (C, error),
	onClosed func(topic string, child C), log log.Logger) *namespaceTopics[C] {
	ctx, cancel := context.WithCancel(context.Background())
	return &namespaceTopics[C]{
		attach:          attach,
		onClosed:        onClosed,
		log:             log,
		newRetryBackoff: func() *backoff { return newBackoff(100*time.Millisecond, 30*time.Minute) },
		ctx:             ctx,
		cancel:          cancel,
		wake:            make(chan struct{}, 1),
		topics:          map[string]*namespaceTopic[C]{},
		closing:         make(chan struct{}),
	}
}

// offer records the newest topic set and wakes the reconcile goroutine; it never blocks.
func (n *namespaceTopics[C]) offer(topics []string) {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.offered, n.hasSet = slices.Clone(topics), true
	n.mu.Unlock()
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// start reconciles once with the newest set (initial unless offer gave a newer one), waits for
// the first attempt of each topic it attaches, bounded by ctx, then starts the reconcile
// goroutine. It fails only with ctx's error, after closing.
func (n *namespaceTopics[C]) start(ctx context.Context, initial []string) error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil
	}
	set := initial
	if n.hasSet {
		set = n.offered
	}
	joined := n.reconcile(set)
	n.mu.Unlock()
	for _, e := range joined {
		select {
		case <-e.tried:
		case <-ctx.Done():
			n.close()
			return ctx.Err()
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.closed {
		n.wg.Go(n.run)
	}
	return nil
}

// attached returns the attached child of topic, if any.
func (n *namespaceTopics[C]) attached(topic string) (C, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if e := n.topics[topic]; e != nil && e.attached {
		return e.child, true
	}
	var zero C
	return zero, false
}

// inSet reports whether topic is attached, attaching or waiting to retry.
func (n *namespaceTopics[C]) inSet(topic string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.topics[topic] != nil
}

// close stops reconciling, cancels the attaches, closes every child concurrently and waits. It
// is idempotent.
func (n *namespaceTopics[C]) close() {
	n.mu.Lock()
	if !n.closed {
		n.closed = true
		close(n.closing)
		for topic, e := range n.topics {
			n.drop(topic, e)
		}
		clear(n.topics)
		n.cancel()
	}
	n.mu.Unlock()
	n.wg.Wait()
}

// run is the reconcile goroutine: it applies the newest offered set each time offer wakes it.
func (n *namespaceTopics[C]) run() {
	for {
		select {
		case <-n.closing:
			return
		case <-n.wake:
			n.mu.Lock()
			if !n.closed {
				n.reconcile(n.offered)
			}
			n.mu.Unlock()
		}
	}
}

// reconcile drops the topics that left set and attaches those that joined it, which it returns.
// It runs with mu held, before close, and never waits.
func (n *namespaceTopics[C]) reconcile(set []string) []*namespaceTopic[C] {
	want := make(map[string]struct{}, len(set))
	for _, topic := range set {
		want[topic] = struct{}{}
	}
	for topic, e := range n.topics {
		if _, ok := want[topic]; !ok {
			delete(n.topics, topic)
			n.drop(topic, e)
		}
	}
	joined := make([]*namespaceTopic[C], 0, len(want))
	for topic := range want {
		if n.topics[topic] != nil {
			continue
		}
		ctx, cancel := context.WithCancel(n.ctx)
		e := &namespaceTopic[C]{
			ctx:     ctx,
			cancel:  cancel,
			backoff: n.newRetryBackoff(),
			tried:   make(chan struct{}),
		}
		n.topics[topic] = e
		n.wg.Go(func() { n.try(topic, e) })
		joined = append(joined, e)
	}
	return joined
}

// drop cancels the attach of e, a topic that left the set, stops its retry and closes its child on
// a goroutine of its own. It runs with mu held, once e is no longer in topics.
func (n *namespaceTopics[C]) drop(topic string, e *namespaceTopic[C]) {
	e.cancel()
	if e.retry != nil && e.retry.Stop() {
		n.wg.Done() // the retry will not run
	}
	e.retry = nil
	if e.attached {
		child := e.child
		n.wg.Go(func() { n.closeChild(topic, child) })
	}
}

// try attaches topic once. A child that comes back after the topic left the set, or after close,
// is closed at once; a failure while the topic is still in the set schedules a retry.
func (n *namespaceTopics[C]) try(topic string, e *namespaceTopic[C]) {
	child, err := n.attach(e.ctx, topic)
	n.mu.Lock()
	current := n.topics[topic] == e // close empties topics
	switch {
	case current && err == nil:
		e.child, e.attached = child, true
	case current:
		delay := e.backoff.next()
		n.log.WithError(err).WithFields(log.Fields{"topic": topic, "delay": delay}).
			Warn("Failed to attach the consumer of a topic of the namespace, retrying after a backoff")
		n.wg.Add(1)
		e.retry = time.AfterFunc(delay, func() { n.retryAttach(topic, e) })
	}
	if !isClosed(e.tried) {
		close(e.tried)
	}
	n.mu.Unlock()
	if !current && err == nil {
		n.closeChild(topic, child)
	}
}

// retryAttach runs when the retry of e is due, and attaches topic again unless it left the set.
func (n *namespaceTopics[C]) retryAttach(topic string, e *namespaceTopic[C]) {
	defer n.wg.Done()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.topics[topic] != e {
		return
	}
	e.retry = nil
	n.wg.Go(func() { n.try(topic, e) })
}

// closeChild closes the child of topic, then calls onClosed.
func (n *namespaceTopics[C]) closeChild(topic string, child C) {
	if err := child.Close(); err != nil {
		n.log.WithError(err).WithField("topic", topic).Warn("Failed to close the consumer of a topic of the namespace")
	}
	if n.onClosed != nil {
		n.onClosed(topic, child)
	}
}
