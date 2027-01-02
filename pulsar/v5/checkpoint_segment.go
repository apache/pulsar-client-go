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
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// readOutcome is why the reads of a reader of a segment stopped.
type readOutcome int

const (
	readStopped readOutcome = iota // the segment's ctx ended, or the queue closed
	readLost                       // the reader closed on its own
	readDrained                    // the segment is sealed, and has been read to its end
)

// run is the goroutine of sc. It resolves the position at which the segment starts and, while sc
// is held, waits until each parent of the segment has been read to its end. It then moves the
// messages of the segment's reader to the queue, and opens the reader again, after a backoff,
// whenever it closes on its own, until sc.ctx ends, the queue closes, the segment turns out not to
// exist, or the segment, sealed, has been read to its end. It closes the reader it opened before it
// returns.
func (c *CheckpointConsumer[T]) run(sc *checkpointSegment) {
	defer c.tasks.Done()
	defer func() { sc.resume, sc.queued, sc.incomplete = nil, nil, nil }()
	start, ok := c.resolveStart(sc)
	if !ok {
		return
	}
	c.mu.Lock()
	if sc.position == nil {
		sc.position, sc.received = start, start
	}
	held := sc.held
	c.mu.Unlock()
	sc.resume, sc.queued = start, start
	if held && !c.awaitRelease(sc) {
		return
	}
	for {
		r, readCtx, ok := c.openReader(sc)
		if !ok {
			return
		}
		outcome := c.read(readCtx, sc, r)
		c.closeReader(sc, r, outcome == readDrained)
		if outcome != readLost || !sleepUnlessDone(sc, sc.backoff.next()) {
			return
		}
	}
}

// resolveStart returns the position at which sc starts, which is never the latest sentinel: the
// latest position of a segment is resolved to the id of its last message, so that the checkpoint
// holds a position that a later consumer resumes from. It reports false if the goroutine of sc must
// stop.
func (c *CheckpointConsumer[T]) resolveStart(sc *checkpointSegment) (pulsar.MessageID, bool) {
	start := c.from.startFor(sc.seg.id)
	if !isLatestID(start) {
		return start, true
	}
	ok := c.retry(sc, "resolve the latest position of a segment", func() error {
		id, err := c.lastID(sc.seg)
		if err == nil {
			start = id
		}
		return err
	})
	return start, ok
}

// awaitRelease makes sc ready, since start does not wait for a segment whose parents are still
// being read, then waits until sc is released. It reports false if sc.ctx ends first.
func (c *CheckpointConsumer[T]) awaitRelease(sc *checkpointSegment) bool {
	if !isDone(sc.ready) {
		close(sc.ready)
	}
	c.log.WithField("segmentID", sc.seg.id).Info("Holding a segment until its parents have been read to their end")
	select {
	case <-sc.release:
		return true
	case <-sc.ctx.Done():
		return false
	}
}

// openReader opens the reader of sc after sc.resume, retrying until it opens, and makes sc ready.
// It returns the reader and the context of its reads, which apply cancels once it seals the
// segment. It reports false if the goroutine of sc must stop.
func (c *CheckpointConsumer[T]) openReader(sc *checkpointSegment) (segmentReader, context.Context, bool) {
	var r segmentReader
	ok := c.retry(sc, "open the reader of a segment", func() error {
		var err error
		r, err = c.open(sc.seg, sc.resume)
		return err
	})
	if !ok {
		return nil, nil, false
	}
	if sc.ctx.Err() != nil {
		// The segment left the target, or the consumer closed, while the reader opened.
		r.Close()
		return nil, nil, false
	}
	sc.backoff.reset()
	readCtx, cancelRead := context.WithCancel(sc.ctx)
	c.mu.Lock()
	sc.cancelRead = cancelRead
	c.mu.Unlock()
	if !isDone(sc.ready) {
		close(sc.ready)
	}
	c.log.WithFields(log.Fields{"segmentID": sc.seg.id, "start": sc.resume}).Info("Opened the reader of a segment")
	return r, readCtx, true
}

// read moves the messages of r, the reader of sc, to the queue, and reports why it stopped: r
// closed on its own, as v4 does when it gives up reconnecting; sc.ctx ended or the queue closed; or
// the segment, sealed, has been read to its end.
//
// While the segment is not sealed, r reads with readCtx, which apply cancels once it seals the
// segment. Once the segment is sealed, as it may already be when r opens, each read first checks
// whether the broker has told r that r reached the end of the segment, then probes whether r has a
// message left. The segment has been read to its end once r reached the end and the probe succeeds
// and reports no message left. Without the end, a message may still come, as from a transaction
// that commits: r, with no message left, waits for one for at most the probe interval, then checks
// again. A probe that fails cannot tell, so r waits in the same way, unless r closed, as v4 closes
// a reader that gives up reconnecting: that is a reader that closed on its own.
func (c *CheckpointConsumer[T]) read(readCtx context.Context, sc *checkpointSegment, r segmentReader) readOutcome {
	sealed := false
	for {
		if !sealed && c.isSealed(sc) {
			sealed = true
			c.log.WithField("segmentID", sc.seg.id).Info("Reading a sealed segment to its end")
		}
		ctx, cancel := readCtx, context.CancelFunc(func() {})
		if sealed {
			// The end first: once r has it, a probe that reports no message left is final.
			end := r.ReachedEndOfTopic()
			has, err := r.HasNextOrErr()
			switch {
			case errors.Is(err, errSegmentReaderClosed):
				return c.readerFailed(sc, err)
			case err != nil:
				c.probeFailed(sc, err)
				ctx, cancel = context.WithTimeout(sc.ctx, c.probeInterval)
			case has:
				ctx = sc.ctx
			case end:
				return readDrained
			default:
				ctx, cancel = context.WithTimeout(sc.ctx, c.probeInterval)
			}
		}
		m, err := r.Next(ctx)
		ended := ctx.Err() != nil // before cancel, which ends ctx
		cancel()
		if err != nil {
			if ended && sc.ctx.Err() == nil {
				continue // apply sealed the segment, or the probe interval elapsed
			}
			return c.readerFailed(sc, err)
		}
		if compareV4(m.ID(), sc.queued) <= 0 {
			continue // already queued: the reader opened again before an incomplete chunked message
		}
		ok, err := c.queue.pushWith(sc.ctx, func() *Message[T] { return c.build(sc, r, m) })
		if err != nil || !ok {
			return readStopped
		}
	}
}

// readerFailed returns why the reads of sc stop, now that its reader failed with err: sc.ctx ended,
// or else the reader closed on its own, which it logs.
func (c *CheckpointConsumer[T]) readerFailed(sc *checkpointSegment, err error) readOutcome {
	if sc.ctx.Err() != nil {
		return readStopped
	}
	c.log.WithError(err).WithField("segmentID", sc.seg.id).Warn("The reader of a segment closed, opening it again")
	return readLost
}

// probeFailed records err, the failure of a probe of the reader of sc, whose segment is sealed,
// for a message left: the segment is not read to its end yet, and the reader is probed again. A
// failure once sc.ctx has ended is ignored.
func (c *CheckpointConsumer[T]) probeFailed(sc *checkpointSegment, err error) {
	if sc.ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	sc.lastErr = err
	c.mu.Unlock()
	c.log.WithError(err).WithField("segmentID", sc.seg.id).
		Warn("Failed to probe a sealed segment for a message left, probing it again")
}

// isSealed reports whether the segment of sc is sealed.
func (c *CheckpointConsumer[T]) isSealed(sc *checkpointSegment) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return sc.sealed
}

// build returns the message to queue for m, read from sc with r, and makes m the last message queued
// from sc, and the position of m the one after which the reader of sc opens again. The queue calls it
// with its lock held, so that the positions follow the order of the queue. Once sc.ctx has ended,
// build returns nil, which drops m.
func (c *CheckpointConsumer[T]) build(sc *checkpointSegment, r segmentReader, m pulsar.Message) *Message[T] {
	if sc.ctx.Err() != nil {
		return nil
	}
	incomplete := r.IncompleteChunkID(m)
	sc.resume = resumeAfter(m.ID(), incomplete, sc.resume, sc.incomplete)
	sc.queued, sc.incomplete = m.ID(), incomplete
	msg := newMessage(m, newMessageID(sc.seg.id, m.ID()), c.topic, c.schema, c.ws)
	msg.source, msg.resume = sc, sc.resume
	return msg
}

// resumeAfter returns the position after which a reader receives every message that follows the
// message id in its segment. incomplete is the id of the earliest first chunk among the chunked
// messages that were incomplete when the message arrived, nil if there was none; last and
// lastIncomplete are the position and the incomplete of the message before it.
//
// That position is id itself, unless a chunked message was incomplete: its last chunk, which is its
// place in the segment, comes after id, but a reader needs its first chunk, which comes before id.
// The position then stays before the first chunk, so that a reader that starts there receives the
// messages in between again.
func resumeAfter(id, incomplete, last, lastIncomplete pulsar.MessageID) pulsar.MessageID {
	switch {
	case incomplete == nil:
		return id
	case lastIncomplete == nil || compareV4(incomplete, lastIncomplete) == 0:
		// The message before arrived before the first chunk, or has the same position.
		return last
	default:
		// An earlier chunked message has completed. The message before may have arrived after the first
		// chunk, so its id is too late, and its position is before the earlier one, which is no longer
		// needed. So the position moves on even while chunked messages keep overlapping.
		return pulsar.NewMessageID(incomplete.LedgerID(), incomplete.EntryID()-1, -1, incomplete.PartitionIdx())
	}
}

// closeReader closes r, the reader of sc. If drained, the segment, sealed, has been read to its
// end: it is not read again while it stays in the target, the segments that were held for it
// alone are released, and its position becomes, once the last message queued from the segment is
// received, a copy of the id of that message, which keeps no reference to r: a chunked message that
// is still incomplete never completes.
func (c *CheckpointConsumer[T]) closeReader(sc *checkpointSegment, r segmentReader, drained bool) {
	var last pulsar.MessageID
	if drained {
		last = detachedID(sc.queued)
	}
	c.mu.Lock()
	cancelRead := sc.cancelRead
	sc.cancelRead = nil
	if drained {
		sc.drained, sc.last = true, last
		if compareV4(sc.received, last) == 0 {
			sc.position, sc.received = last, last
		}
		c.releaseLocked()
	}
	c.mu.Unlock()
	cancelRead()
	r.Close()
	if drained {
		c.log.WithField("segmentID", sc.seg.id).Info("Read a sealed segment to its end, and closed its reader")
	}
}

// retry runs op until it succeeds, which it reports, or sc.ctx ends, with the backoff of sc
// between the attempts. A failure because the segment is not found makes the segment gone: it has
// no position any more, it no longer holds the segments created from it, and retry gives up. A
// failure that retrying cannot fix, before sc is ready, makes sc ready with that failure, which
// fails start, and the retries go on. A failure once sc.ctx has ended is ignored.
func (c *CheckpointConsumer[T]) retry(sc *checkpointSegment, what string, op func() error) bool {
	for sc.ctx.Err() == nil {
		err := op()
		if err == nil {
			return true
		}
		if sc.ctx.Err() != nil {
			return false
		}
		c.mu.Lock()
		sc.lastErr = err
		gone := errors.Is(err, ErrNotFound)
		if gone {
			sc.gone, sc.position = true, nil
			c.releaseLocked()
		}
		c.mu.Unlock()
		if gone {
			if !isDone(sc.ready) {
				close(sc.ready)
			}
			c.log.WithError(err).WithField("segmentID", sc.seg.id).
				Warn("Failed to " + what + ": the segment does not exist and is not read")
			return false
		}
		if isFatalReaderError(err) && !isDone(sc.ready) {
			sc.err = err
			close(sc.ready)
		}
		delay := sc.backoff.next()
		c.log.WithError(err).WithFields(log.Fields{"segmentID": sc.seg.id, "delay": delay}).
			Warn("Failed to " + what + ", retrying after a backoff")
		if !sleepUnlessDone(sc, delay) {
			return false
		}
	}
	return false
}

// sleepUnlessDone waits for d, and reports true, or until sc.ctx ends.
func sleepUnlessDone(sc *checkpointSegment, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-sc.ctx.Done():
		return false
	}
}
