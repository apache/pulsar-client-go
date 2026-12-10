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
	"errors"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/log"
)

// run is the goroutine of sc. It resolves the position at which the segment starts, then moves the
// messages of the segment's reader to the queue, and opens the reader again, after a backoff,
// whenever it closes on its own, until sc.ctx ends, the queue closes or the segment turns out not
// to exist. It closes the reader it opened before it returns.
func (c *CheckpointConsumer[T]) run(sc *checkpointSegment) {
	defer c.tasks.Done()
	start, ok := c.resolveStart(sc)
	if !ok {
		return
	}
	c.mu.Lock()
	if sc.position == nil {
		sc.position = start
	}
	c.mu.Unlock()
	sc.resume = start
	for {
		r, ok := c.openReader(sc)
		if !ok {
			return
		}
		lost := c.read(sc, r)
		c.closeReader(sc, r)
		if !lost || !sleepUnlessDone(sc, sc.backoff.next()) {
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

// openReader opens the reader of sc after sc.resume, retrying until it opens, and makes sc ready.
// It reports false if the goroutine of sc must stop.
func (c *CheckpointConsumer[T]) openReader(sc *checkpointSegment) (segmentReader, bool) {
	var r segmentReader
	ok := c.retry(sc, "open the reader of a segment", func() error {
		var err error
		r, err = c.open(sc.seg, sc.resume)
		return err
	})
	if !ok {
		return nil, false
	}
	sc.backoff.reset()
	c.mu.Lock()
	sc.reader = r
	c.mu.Unlock()
	if !isDone(sc.ready) {
		close(sc.ready)
	}
	c.log.WithFields(log.Fields{"segmentID": sc.seg.id, "start": sc.resume}).Info("Opened the reader of a segment")
	return r, true
}

// read moves the messages of r, the reader of sc, to the queue. It reports true when r closed on
// its own, as v4 does when it gives up reconnecting, and false once sc.ctx has ended or the queue
// has closed.
func (c *CheckpointConsumer[T]) read(sc *checkpointSegment, r segmentReader) bool {
	for {
		m, err := r.Next(sc.ctx)
		if err != nil {
			if sc.ctx.Err() != nil {
				return false
			}
			c.log.WithError(err).WithField("segmentID", sc.seg.id).Warn("The reader of a segment closed, opening it again")
			return true
		}
		ok, err := c.queue.pushWith(sc.ctx, func() *Message[T] { return c.build(sc, m) })
		if err != nil || !ok {
			return false
		}
	}
}

// build returns the message to queue for m, read from sc, and makes m the message after which the
// reader of sc opens again. The queue calls it with its lock held, so the message that the reader
// opens after is the last one queued. Once sc.ctx has ended, build returns nil, which drops m.
func (c *CheckpointConsumer[T]) build(sc *checkpointSegment, m pulsar.Message) *Message[T] {
	if sc.ctx.Err() != nil {
		return nil
	}
	sc.resume = m.ID()
	msg := newMessage(m, newMessageID(sc.seg.id, m.ID()), c.topic, c.schema)
	msg.source = sc
	return msg
}

// closeReader closes r, the reader of sc.
func (c *CheckpointConsumer[T]) closeReader(sc *checkpointSegment, r segmentReader) {
	c.mu.Lock()
	sc.reader = nil
	c.mu.Unlock()
	r.Close()
}

// retry runs op until it succeeds, which it reports, or sc.ctx ends, with the backoff of sc
// between the attempts. A failure because the segment is not found makes the segment gone: it has
// no position any more, and retry gives up. A failure that retrying cannot fix, before sc is ready,
// makes sc ready with that failure, which fails start, and the retries go on. A failure once sc.ctx
// has ended is ignored.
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
