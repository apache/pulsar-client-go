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

package pulsar

import "sync"

// A buffered MessageChannel may have dispatchers from different clients. A
// sender already waiting on a full channel would take the first slot freed
// by a drain, overtaking the buffered messages and leaving no room for them.
// Coordinate just those writers while filtering the channel, without taking
// a lock on the normal dispatch path.
type messageChannelWriters struct {
	mu          sync.Mutex
	dispatchers map[*messageChannelWriter]struct{}
}

type messageChannelWriter struct {
	pause chan chan struct{}
	done  chan struct{}
}

var messageChannels sync.Map // chan ConsumerMessage -> *messageChannelWriters

func lockMessageChannel(ch chan ConsumerMessage) *messageChannelWriters {
	for {
		v, _ := messageChannels.LoadOrStore(ch, &messageChannelWriters{})
		w := v.(*messageChannelWriters)
		w.mu.Lock()
		// The last dispatcher may have unregistered while we waited.
		if current, _ := messageChannels.Load(ch); current == w {
			return w
		}
		w.mu.Unlock()
	}
}

func (w *messageChannelWriters) unlock(ch chan ConsumerMessage) {
	if len(w.dispatchers) == 0 {
		messageChannels.Delete(ch)
	}
	w.mu.Unlock()
}

func (d *messageChannelWriter) register(ch chan ConsumerMessage) {
	d.pause = make(chan chan struct{})
	d.done = make(chan struct{})
	w := lockMessageChannel(ch)
	if w.dispatchers == nil {
		w.dispatchers = make(map[*messageChannelWriter]struct{})
	}
	w.dispatchers[d] = struct{}{}
	w.unlock(ch)
}

func (d *messageChannelWriter) unregister(ch chan ConsumerMessage) {
	// Wake a concurrent drain before waiting for its lock.
	close(d.done)
	w := lockMessageChannel(ch)
	delete(w.dispatchers, d)
	w.unlock(ch)
}

// Return only the seeking consumer's messages, for restoration on failure.
// Put the others back during the drain. A Nack could exhaust their
// delivery attempts before the application has seen them.
func drainMessagesForSeek(ch chan ConsumerMessage, owner Consumer) []ConsumerMessage {
	if cap(ch) == 0 {
		return nil
	}

	w := lockMessageChannel(ch)
	defer w.unlock(ch)
	// Check the length under the lock: another seek may have temporarily
	// emptied the channel and still be putting our messages back.
	if len(ch) == 0 {
		return nil
	}
	resume := make(chan struct{})
	defer close(resume)
	for d := range w.dispatchers {
		select {
		case d.pause <- resume:
		case <-d.done:
		}
	}

	drained := drainMessageCh(ch)
	own := drained[:0]
	for _, cm := range drained {
		if cm.Consumer == nil || cm.Consumer == owner {
			own = append(own, cm)
		} else {
			// All writers are paused, so each message still has its slot.
			ch <- cm
		}
	}
	clear(drained[len(own):])
	return own
}
