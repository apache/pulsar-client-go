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
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/log"
)

// A StreamConsumer converges onto the newest assignment of its controller in rounds, one at a
// time: start runs them until every segment is attached, and the reconcile goroutine, run, runs
// them as assignments arrive. A round attaches the new segments right away, and drains a segment
// before it detaches the segment or subscribes it again in the other mode: delivery from the
// segment stops at once, and its consumer closes only once the application has acknowledged what
// it received from the segment. The next round starts once the drains and subscribes of the
// current one have completed, and applies the newest assignment, so the assignments that arrive
// meanwhile are coalesced.

// attachAll runs rounds until one leaves every segment of the newest assignment attached, with a
// backoff after each round in which a subscribe failed. It fails with a subscribe failure that
// retrying cannot fix, with ctx's error once ctx ends, and with the last failure once the
// client's operation timeout has elapsed since the consumer was created.
func (s *StreamConsumer[T]) attachAll(ctx context.Context) error {
	var deadline <-chan time.Time
	if timeout := s.client.internals.OperationTimeout; timeout > 0 {
		timer := time.NewTimer(time.Until(s.created.Add(timeout)))
		defer timer.Stop()
		deadline = timer.C
	}
	retries := newBackoff(subscribeRetryInitial, subscribeRetryMax)
	for {
		target := s.latest.Load()
		err := s.round(target)
		switch {
		case isFatalSubscribeError(err), errors.Is(err, ErrAlreadyClosed):
			return err
		case ctx.Err() != nil:
			return ctx.Err()
		case err == nil && s.latest.Load() == target:
			return nil
		case err == nil:
			continue // a newer assignment arrived during the round
		}
		delay := retries.next()
		s.log.WithError(err).WithField("delay", delay).Warn("Retrying the failed segment subscribes after a backoff")
		retry := time.NewTimer(delay)
		select {
		case <-retry.C:
		case <-deadline:
			retry.Stop()
			return err
		case <-ctx.Done():
			retry.Stop()
			return ctx.Err()
		}
	}
}

// run is the reconcile goroutine, which applies the assignments that arrive after start. Woken by
// a newer assignment, or by the retry of a failed subscribe, it converges onto the newest
// assignment. After rounds in which a subscribe failed, or once a segment is lost, it retries after
// a backoff, with at most one retry pending; a round in which nothing failed resets the backoff
// and drops the pending retry.
func (s *StreamConsumer[T]) run() {
	defer close(s.done)
	backoff := newBackoff(subscribeRetryInitial, subscribeRetryMax)
	var retry *time.Timer
	defer func() {
		if retry != nil {
			retry.Stop()
		}
	}()
	armRetry := func() {
		if retry == nil {
			delay := backoff.next()
			s.log.WithField("delay", delay).Info("Retrying the failed segment subscribes after a backoff")
			retry = time.NewTimer(delay)
		}
	}
	for {
		var retryC <-chan time.Time
		if retry != nil {
			retryC = retry.C
		}
		select {
		case <-s.closing:
			return
		case <-s.wake:
		case <-retryC:
			retry = nil
		case <-s.retryWanted:
			armRetry()
			continue
		}
		err := s.converge()
		switch {
		case errors.Is(err, errStreamConsumerClosed):
			return
		case err != nil:
			armRetry()
		default:
			backoff.reset()
			if retry != nil {
				retry.Stop()
				retry = nil
			}
		}
	}
}

// converge runs rounds until one ends with the newest assignment unchanged, and returns the
// failure of the last one.
func (s *StreamConsumer[T]) converge() error {
	for {
		// A pending wake stands for the assignment that the round below applies.
		select {
		case <-s.wake:
		default:
		}
		target := s.latest.Load()
		err := s.round(target)
		if errors.Is(err, errStreamConsumerClosed) || s.latest.Load() == target {
			return err
		}
	}
}

// round applies target and waits until the drains and subscribes it started have completed, or
// the consumer closes. It returns the failure of a subscribe of a segment of target, preferring
// one that retrying cannot fix.
func (s *StreamConsumer[T]) round(target *assignment) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errStreamConsumerClosed
	}
	pending := s.applyLocked(target)
	s.mu.Unlock()
	for _, done := range pending {
		select {
		case <-done:
		case <-s.closing:
			return errStreamConsumerClosed
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStreamConsumerClosed
	}
	var err error
	for _, seg := range target.segments {
		if sc := s.segs[seg.id]; sc != nil && sc.failed {
			if isFatalSubscribeError(sc.err) {
				return sc.err
			}
			err = sc.err
		}
	}
	return err
}

// applyLocked converges the segments onto target. It drains every attached segment that left
// target, and every one whose subscription changed, which it subscribes again once drained. It
// subscribes every other segment of target that has no consumer, or whose last subscribe failed or
// whose consumer was lost. A segment that is attached as target has it is left alone. It returns
// the channels that are closed as these drains and subscribes complete.
func (s *StreamConsumer[T]) applyLocked(target *assignment) []<-chan struct{} {
	wanted := make(map[int64]bool, len(target.segments))
	for _, seg := range target.segments {
		wanted[seg.id] = true
	}
	var pending []<-chan struct{}
	var subscribing, drains []int64
	for id, sc := range s.segs {
		switch {
		case wanted[id]:
		case sc.failed:
			delete(s.segs, id) // its consumer is gone: there is nothing to drain
		default:
			pending = append(pending, s.drainLocked(sc, nil, target))
			drains = append(drains, id)
		}
	}
	for _, seg := range target.segments {
		switch sc := s.segs[seg.id]; {
		case sc == nil || sc.failed:
			pending = append(pending, s.subscribeLocked(seg).subscribed)
			subscribing = append(subscribing, seg.id)
		case !sc.seg.sameSubscription(seg):
			successor := seg
			pending = append(pending, s.drainLocked(sc, &successor, target))
			drains = append(drains, seg.id)
		}
	}
	if target != s.applied || len(pending) > 0 {
		slices.Sort(drains)
		s.log.WithFields(log.Fields{
			"epoch": target.epoch, "segments": describeSegments(target.segments),
			"subscribing": subscribing, "draining": drains,
		}).Info("Applying the assignment of the segments")
	}
	s.applied = target
	return pending
}

// describeSegments returns the ids and modes of segs, as "1:exclusive 2:shared".
func describeSegments(segs []assignedSegment) string {
	var b strings.Builder
	for i, seg := range segs {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%d:%s", seg.id, segmentMode(seg))
	}
	return b.String()
}

// segmentMode returns how the consumer attaches to seg: "exclusive" or "shared".
func segmentMode(seg assignedSegment) string {
	if seg.shared() {
		return "shared"
	}
	return "exclusive"
}

// subscribeLocked starts a subscribe of seg on another goroutine, as a new incarnation of the
// segment.
func (s *StreamConsumer[T]) subscribeLocked(seg assignedSegment) *streamSegment {
	ctx, cancel := context.WithCancel(context.Background())
	s.attaches++
	sc := &streamSegment{
		seg: seg, incarnation: s.attaches, ctx: ctx, cancel: cancel,
		subscribed: make(chan struct{}), drained: make(chan struct{}),
	}
	s.segs[seg.id] = sc
	s.tasks.Add(1)
	go s.attach(sc)
	return sc
}

// attach subscribes to the segment of sc and, if the segment is still wanted, starts its receive
// loop. A consumer that the subscribe returns after the segment was dropped, or after the
// StreamConsumer closed, is closed.
func (s *StreamConsumer[T]) attach(sc *streamSegment) {
	defer s.tasks.Done()
	defer close(sc.subscribed)
	recv, err := s.subscribe(sc.seg)
	s.mu.Lock()
	current := !s.closed && s.segs[sc.seg.id] == sc
	if current && err != nil {
		sc.err, sc.failed = err, true
		sc.cancel()
	} else if current {
		sc.recv = recv
		s.tasks.Add(1)
		go s.receive(sc)
	}
	s.mu.Unlock()
	fields := log.Fields{"segmentID": sc.seg.id, "shared": sc.seg.shared()}
	switch {
	case current && err != nil:
		s.log.WithError(err).WithFields(fields).Warn("Failed to subscribe to a segment")
	case current:
		s.log.WithFields(fields).Info("Attached a segment")
	case err == nil:
		recv.Close()
	}
}

// drainLocked starts the drain of sc, an attached segment that left the assignment or whose
// subscription changed. Delivery from sc stops at once, and its consumer closes once the
// application has acknowledged every message put into the queue from sc and every acknowledgment
// issued for sc has returned. successor, if not nil, is subscribed once the drain is done, unless
// an assignment newer than target, the assignment of the round, has arrived meanwhile: the next
// round then subscribes the segment, if it still wants it, as that assignment has it. It returns a
// channel that is closed once the drain, and the subscribe of successor, have completed.
//
// sc.recv is set: every round waits for all its subscribes, successors included, before the next applyLocked.
func (s *StreamConsumer[T]) drainLocked(sc *streamSegment, successor *assignedSegment,
	target *assignment) <-chan struct{} {
	sc.draining = true
	sc.cancel() // build drops a message caught in pushWith
	delete(s.segs, sc.seg.id)
	s.draining[sc.seg.id] = sc
	s.checkDrainedLocked(sc)
	done := make(chan struct{})
	s.tasks.Add(1)
	go s.drain(sc, successor, target, s.drainWarnInterval, done)
	return done
}

// drain waits until sc is drained, or until the StreamConsumer closes, then closes the consumer of
// sc, removes sc from the draining segments and subscribes successor, if any, unless the
// StreamConsumer closed or target is no longer the newest assignment. It closes done once that
// subscribe has completed.
func (s *StreamConsumer[T]) drain(sc *streamSegment, successor *assignedSegment, target *assignment,
	warnEvery time.Duration, done chan<- struct{}) {
	defer s.tasks.Done()
	defer close(done)
	began := time.Now()
	drained := s.awaitDrained(sc, began, warnEvery)
	// Once drained, no acknowledgment for sc is in flight, and none starts any more.
	sc.recv.Close()
	s.mu.Lock()
	delete(s.draining, sc.seg.id)
	var next *streamSegment
	// A successor that a newer assignment superseded would only deliver until the next round
	// drains it again. Skipped, it leaves the segment out of segs, which the next round subscribes
	// if it still wants it, while this round sees no failure and converge runs the next one.
	if successor != nil && !s.closed && s.latest.Load() == target {
		next = s.subscribeLocked(*successor)
	}
	s.mu.Unlock()
	fields := log.Fields{"segmentID": sc.seg.id, "shared": sc.seg.shared(), "waited": time.Since(began)}
	if drained {
		s.log.WithFields(fields).Info("Drained a segment and closed its consumer")
	} else {
		s.log.WithFields(fields).Info("Closed the consumer of a draining segment as the consumer closes")
	}
	if next != nil {
		<-next.subscribed
	}
}

// awaitDrained waits until sc is drained, and reports true, or until the StreamConsumer closes. It
// warns every warnEvery while it waits.
func (s *StreamConsumer[T]) awaitDrained(sc *streamSegment, began time.Time, warnEvery time.Duration) bool {
	ticker := time.NewTicker(warnEvery)
	defer ticker.Stop()
	for {
		select {
		case <-sc.drained:
			return true
		case <-s.closing:
			return false
		case <-ticker.C:
			fields := log.Fields{"segmentID": sc.seg.id, "shared": sc.seg.shared(), "waited": time.Since(began)}
			s.mu.Lock()
			fields["acksInFlight"] = sc.inflightAcks
			if sc.seg.shared() {
				fields["unacknowledged"] = len(sc.unacked)
			} else {
				fields["highest"], fields["acknowledged"] = sc.highest, sc.acked
				fields["acknowledgedInTxn"] = sc.txnAcked
			}
			s.mu.Unlock()
			s.log.WithFields(fields).
				Warn("A segment is still draining: waiting for the application to acknowledge what it received from it")
		}
	}
}

// checkDrainedLocked completes the drain of sc, if sc drains, once the application has
// acknowledged every message put into the queue from sc and every acknowledgment issued for sc has
// returned. It runs as the drain starts, and after the acknowledgments that an AckCumulative or
// AckCumulativeWithTxn call issued for sc have returned.
func (s *StreamConsumer[T]) checkDrainedLocked(sc *streamSegment) {
	if sc.draining && sc.inflightAcks == 0 && sc.ackedAll() && !isDone(sc.drained) {
		if sc.delivered != nil {
			// Only an incarnation that put messages into the queue has positions in their ids.
			s.released[sc.incarnation] = struct{}{}
		}
		close(sc.drained)
	}
}

// ackedAll reports whether every message put into the queue from sc has been acknowledged: none
// was put, or none is left unacknowledged on a shared segment, or the last position acknowledged
// on a segment owned alone, plainly or in a transaction, is at or past the highest message put
// into the queue, which after a replay can be above the latest one. The caller holds the
// StreamConsumer's mu.
func (sc *streamSegment) ackedAll() bool {
	switch {
	case sc.delivered == nil:
		return true
	case sc.seg.shared():
		return len(sc.unacked) == 0
	default:
		return compareV4(sc.acked, sc.highest) >= 0 || compareV4(sc.txnAcked, sc.highest) >= 0
	}
}

// segmentLost handles the end of the consumer of sc, which v4 closes on its own when it gives up
// reconnecting: the consumer is closed, and the segment is subscribed again on the next round,
// after a backoff. Its messages that were not acknowledged are redelivered to the new consumer.
func (s *StreamConsumer[T]) segmentLost(sc *streamSegment, err error) {
	s.mu.Lock()
	current := !s.closed && s.segs[sc.seg.id] == sc && !sc.failed
	if current {
		sc.err, sc.failed = err, true
		sc.cancel()
	}
	s.mu.Unlock()
	if !current {
		return
	}
	s.log.WithError(err).WithField("segmentID", sc.seg.id).Warn("The consumer of a segment closed, subscribing again")
	sc.recv.Close()
	notify(s.retryWanted)
}
