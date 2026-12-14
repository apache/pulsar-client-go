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
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// nextTCWatchID allocates the client-assigned watch ids of TC-assignment watches. The first id
// is 1.
var nextTCWatchID atomic.Uint64

// tcTargets is one snapshot: the coordinator count and how to reach each named coordinator.
type tcTargets struct {
	parallelism uint32
	leaders     map[uint64]*internal.LookupResult
}

// tcWatch discovers the transaction coordinators through one CommandWatchTcAssignments session
// (PIP-473). One event goroutine owns the session: it handles the broker's updates in arrival
// order and re-establishes the session with backoff when the connection closes or an update
// reports a retryable error. Discovery is by watch only: a broker that does not support it
// fails the watch with ErrNotSupported.
type tcWatch struct {
	deps      txnDeps
	log       log.Logger
	watchID   uint64
	onTargets func(tcTargets)
	onFailure func(error)

	events *sessionEvents[tcWatchEvent]

	dialed  chan tcDialResult // capacity 1: the result of the dial in flight
	dialing sync.WaitGroup    // the dial goroutine in flight, if any

	closeOnce sync.Once
	closing   chan struct{} // closed to stop the event goroutine
	done      chan struct{} // closed when the event goroutine has exited

	// Owned by the event goroutine.
	cnx         internal.Connection // the connection of the registered session, nil if none
	gen         uint64              // the generation of the registered session
	useProxy    bool                // how to resolve the leaders of the registered session
	hasSnapshot bool                // whether a snapshot was applied
	backoff     *backoff
	retry       *time.Timer // the pending reconnect, if any
}

// tcWatchEvent is a command for, or the connection close (cmd == nil) of, the session of
// generation gen.
type tcWatchEvent struct {
	gen uint64
	cmd *pb.BaseCommand
}

type tcDialResult struct {
	cnx internal.Connection
	err error
}

// tcWatchSession is the handler registered for one attachment. Every attach registers a new
// generation, so the event goroutine drops the events of a superseded one, which a connection
// may deliver after the session was unregistered.
type tcWatchSession struct {
	w   *tcWatch
	gen uint64
}

var _ internal.ScalableSessionHandler = (*tcWatchSession)(nil)

func (s *tcWatchSession) HandleScalableCommand(cmd *pb.BaseCommand) {
	s.w.events.post(tcWatchEvent{gen: s.gen, cmd: cmd})
}

func (s *tcWatchSession) ScalableSessionClosed() {
	s.w.events.post(tcWatchEvent{gen: s.gen})
}

// newTCWatch starts the watch: it dials at once. onTargets receives each snapshot and onFailure
// the terminal failure, if any, both on the event goroutine, so neither may call close nor take
// a lock that a caller of close holds.
func newTCWatch(d txnDeps, onTargets func(tcTargets), onFailure func(error)) *tcWatch {
	w := &tcWatch{
		deps:      d,
		log:       d.logger,
		watchID:   nextTCWatchID.Add(1),
		onTargets: onTargets,
		onFailure: onFailure,
		events:    newSessionEvents[tcWatchEvent](),
		dialed:    make(chan tcDialResult, 1),
		closing:   make(chan struct{}),
		done:      make(chan struct{}),
		backoff:   newBackoff(100*time.Millisecond, 30*time.Second),
	}
	go w.run()
	return w
}

// close unregisters the session, sends CommandWatchTcAssignmentsClose without waiting for the
// broker and stops the event goroutine. It is idempotent and returns once the goroutine and the
// dial in flight, if any, have exited, so no callback runs and no connection is taken from the
// pool after it returns.
func (w *tcWatch) close() {
	w.closeOnce.Do(func() { close(w.closing) })
	<-w.done
	w.dialing.Wait()
}

func (w *tcWatch) isClosing() bool { return isClosed(w.closing) }

func (w *tcWatch) run() {
	defer close(w.done)
	defer w.shutdown()
	w.dial()
	for !w.isClosing() {
		var retry <-chan time.Time
		if w.retry != nil {
			retry = w.retry.C
		}
		select {
		case <-w.closing:
		case r := <-w.dialed:
			w.attach(r)
		case <-retry:
			w.retry = nil
			w.dial()
		case <-w.events.wake:
			for _, ev := range w.events.take() {
				if w.isClosing() {
					break
				}
				w.handle(ev)
			}
		}
	}
}

// dial takes a connection that supports TC discovery on its own goroutine, because the pool
// takes no context: the event goroutine stays free to handle close.
func (w *tcWatch) dial() {
	w.dialing.Add(1)
	go func() {
		defer w.dialing.Done()
		cnx, err := w.connect()
		w.dialed <- tcDialResult{cnx: cnx, err: err}
	}()
}

// connect returns a connection to the service URL's next host when it supports TC discovery.
// A broker that supports scalable topics or topic-list watchers without it cannot serve a watch.
// A proxy's lookup connection advertises none of them: it is paired with a broker of the proxy's
// choice, to ask that broker instead. As in the Java client, a connection that advertises topic-list
// watchers is not paired: behind a load balancer in front of brokers of mixed versions, the pairing
// dial could reach a newer broker, and every TC handler would then dial through the load balancer as
// if it were a proxy, reaching whichever broker it picks rather than the coordinator's leader.
func (w *tcWatch) connect() (internal.Connection, error) {
	host, err := w.deps.serviceHost()
	if err != nil {
		return nil, fromV4Error(err)
	}
	if host.Scheme != "pulsar" && host.Scheme != "pulsar+ssl" {
		return nil, newError(CategoryInvalidConfiguration, "TC assignment watches require a pulsar:// service URL", nil)
	}
	pool := w.deps.pool
	key := pool.GenerateRoundRobinIndex()
	probe, err := pool.GetConnection(host, host, key)
	if err != nil {
		return nil, fromV4Error(err)
	}
	if probe.SupportsTCMetadataDiscovery() {
		return probe, nil
	}
	if probe.SupportsScalableTopics() || probe.SupportsTopicWatchers() {
		return nil, newError(CategoryNotSupported, "broker does not support scalable-topics transactions", nil)
	}
	paired, err := pool.GetConnection(internal.ProxyToAnyBrokerURL, host, key)
	if err != nil {
		return nil, fromV4Error(err)
	}
	if !paired.SupportsTCMetadataDiscovery() {
		return nil, newError(CategoryNotSupported, "broker does not support scalable-topics transactions", nil)
	}
	return paired, nil
}

// attach registers a new session on the dialed connection and sends the watch request.
func (w *tcWatch) attach(r tcDialResult) {
	if r.err != nil {
		w.retryOrFail(r.err, errors.Is(r.err, ErrNotSupported) || errors.Is(r.err, ErrInvalidConfiguration))
		return
	}
	gen := w.gen + 1
	if err := r.cnx.RegisterScalableSession(internal.ScalableSessionTcWatch, w.watchID,
		&tcWatchSession{w: w, gen: gen}); err != nil {
		w.retryOrFail(newError(CategoryNotConnected, "cannot register the TC-assignments watch session", err), false)
		return
	}
	w.cnx, w.gen = r.cnx, gen
	w.useProxy = r.cnx.IsProxied() || w.deps.listenerName != ""
	err := w.deps.rpc.RequestOnCnxNoWait(context.Background(), r.cnx, pb.BaseCommand_WATCH_TC_ASSIGNMENTS,
		&pb.CommandWatchTcAssignments{WatchId: proto.Uint64(w.watchID)})
	if err != nil {
		w.detach()
		w.retryOrFail(newError(CategoryNotConnected, "cannot send the TC-assignments watch", err), false)
	}
}

// handle handles an event of the registered session and drops the events of any other.
func (w *tcWatch) handle(ev tcWatchEvent) {
	if w.cnx == nil || ev.gen != w.gen {
		w.log.WithField("watchID", w.watchID).Debug("Dropping an event of a superseded TC-assignments session")
		return
	}
	if ev.cmd == nil {
		w.detach()
		w.retryOrFail(newError(CategoryNotConnected, "the connection closed", nil), false)
		return
	}
	// A connection dispatches a command to a session only when its WatchTcAssignmentsUpdate
	// carries the watch id, so upd is never nil.
	upd := ev.cmd.GetWatchTcAssignmentsUpdate()
	if upd.Error != nil {
		w.detach()
		retryable := upd.GetError() == pb.ServerError_ServiceNotReady ||
			upd.GetError() == pb.ServerError_TooManyRequests
		w.retryOrFail(fromServerError(upd.GetError(), upd.GetMessage()), !retryable)
		return
	}
	w.apply(upd.GetSnapshot())
}

// apply resolves the leaders of a snapshot and passes them on. An entry without a usable URL
// is skipped.
func (w *tcWatch) apply(snap *pb.TcAssignmentsSnapshot) {
	w.backoff.reset()
	w.hasSnapshot = true
	t := tcTargets{
		parallelism: snap.GetParallelism(),
		leaders:     make(map[uint64]*internal.LookupResult, len(snap.GetAssignments())),
	}
	for _, a := range snap.GetAssignments() {
		u := a.GetBrokerServiceUrl()
		if w.deps.tls && a.GetBrokerServiceUrlTls() != "" {
			u = a.GetBrokerServiceUrlTls()
		}
		if u == "" {
			w.log.WithField("tcID", a.GetTcId()).Warn("Skipping a TC assignment without a usable broker URL")
			continue
		}
		r, err := w.deps.lookup.GetBrokerAddress(u, w.useProxy)
		if err != nil {
			w.log.WithError(err).WithFields(log.Fields{"tcID": a.GetTcId(), "url": u}).
				Warn("Skipping a TC assignment whose broker address cannot be resolved")
			continue
		}
		t.leaders[a.GetTcId()] = r
	}
	w.onTargets(t)
}

// retryOrFail handles a failed connect or a lost session. A terminal failure before the first
// snapshot (a broker without TC discovery, or an error update other than ServiceNotReady and
// TooManyRequests) fails the watch for good; anything else schedules a reconnect with backoff.
func (w *tcWatch) retryOrFail(err error, terminal bool) {
	if terminal && !w.hasSnapshot {
		w.log.WithError(err).Error("The TC-assignments watch failed")
		w.closeOnce.Do(func() { close(w.closing) })
		w.onFailure(err)
		return
	}
	delay := w.backoff.next()
	w.log.WithError(err).WithField("delay", delay).Warn("TC-assignments watch lost, reconnecting")
	w.retry = time.NewTimer(delay)
}

// detach unregisters the session, if any.
func (w *tcWatch) detach() {
	if w.cnx != nil {
		w.cnx.UnregisterScalableSession(internal.ScalableSessionTcWatch, w.watchID)
		w.cnx = nil
	}
}

// shutdown runs as the event goroutine exits: it unregisters the session, if any, and tells
// the broker.
func (w *tcWatch) shutdown() {
	if w.retry != nil {
		w.retry.Stop()
	}
	if cnx := w.cnx; cnx != nil {
		w.detach()
		if err := w.deps.rpc.RequestOnCnxNoWait(context.Background(), cnx,
			pb.BaseCommand_WATCH_TC_ASSIGNMENTS_CLOSE,
			&pb.CommandWatchTcAssignmentsClose{WatchId: proto.Uint64(w.watchID)}); err != nil {
			w.log.WithError(err).Debug("Failed to send the TC-assignments watch close")
		}
	}
}
