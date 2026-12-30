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
	"fmt"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// segmentReader reads one segment. A v4 reader, through v4SegmentReader, implements it.
type segmentReader interface {
	Next(ctx context.Context) (pulsar.Message, error)
	// HasNextOrErr reports whether the reader has a message left to read, as v4's HasNext does,
	// except that it fails when it cannot tell, where HasNext reports false: when the lookup of the
	// last message id of the segment fails, as when the broker cannot be reached within the client's
	// operation timeout, and, wrapping errSegmentReaderClosed, once the reader is closed, as when v4
	// closed it on its own after it gave up reconnecting.
	HasNextOrErr() (bool, error)
	// ReachedEndOfTopic reports whether the broker told the reader that it has read every message
	// of its segment, which is sealed.
	ReachedEndOfTopic() bool
	Close()
}

// errSegmentReaderClosed is wrapped by the failure of HasNextOrErr on a segment reader that is
// closed.
var errSegmentReaderClosed = v5bridge.ErrReaderClosed

// readerSegment is the segment that a reader reads.
type readerSegment struct {
	id          int64
	attachTopic string
	legacy      bool
}

// readerConfig is what the readers of the segments of a topic share.
type readerConfig struct {
	name              string                 // each reader is <name>-seg-<id>
	receiverQueueSize int                    // 0 or less means the v4 default
	decryption        *MessageDecryptionInfo // copied for each reader
	schema            pulsar.Schema
}

// exclusiveStart returns the id to give to a v4 reader so that it starts after start.
//
// The id of a message that is not in a batch has no batch index in Java, which reads back as -1,
// while the v4 reader numbers the message 0 when it receives it. It compares the two to find the
// messages up to its start, so with -1 it would deliver the message again. The sentinels, and an id
// without an entry, name no message and stay as they are.
func exclusiveStart(start pulsar.MessageID) pulsar.MessageID {
	if start.BatchIdx() >= 0 || start.EntryID() < 0 || isLatestID(start) {
		return start
	}
	return pulsar.NewMessageID(start.LedgerID(), start.EntryID(), 0, start.PartitionIdx())
}

// segmentReaderOptions returns the v4 options of a reader of seg that starts after start.
func segmentReaderOptions(cfg readerConfig, seg readerSegment, start pulsar.MessageID) pulsar.ReaderOptions {
	o := pulsar.ReaderOptions{
		Topic:                   seg.attachTopic,
		Name:                    fmt.Sprintf("%s-seg-%d", cfg.name, seg.id),
		StartMessageID:          exclusiveStart(start),
		StartMessageIDInclusive: false,
		ReceiverQueueSize:       cfg.receiverQueueSize,
		Schema:                  cfg.schema,
		Properties:              segmentProperties(nil, seg.legacy),
	}
	if cfg.decryption != nil {
		d := *cfg.decryption
		o.Decryption = &d
	}
	return o
}

// v4SegmentReader adds HasNextOrErr and ReachedEndOfTopic to a v4 reader.
type v4SegmentReader struct {
	pulsar.Reader
}

func (r v4SegmentReader) HasNextOrErr() (bool, error) {
	hasNext, err := v5bridge.HasNextOrErr(r.Reader)
	return hasNext, fromV4Error(err)
}

func (r v4SegmentReader) ReachedEndOfTopic() bool {
	return v5bridge.ReachedEndOfTopic(r.Reader)
}

// openSegmentReader opens a reader of seg that starts after start.
func openSegmentReader(c *Client, cfg readerConfig, seg readerSegment, start pulsar.MessageID) (segmentReader, error) {
	v, err := v5bridge.CreateSegmentReader(c.v4, segmentReaderOptions(cfg, seg, start),
		v5bridge.SegmentConsumerOptions{})
	if err != nil {
		return nil, fromV4Error(err)
	}
	r, ok := v.(pulsar.Reader)
	if !ok {
		return nil, newError(CategoryUnknown, fmt.Sprintf("CreateSegmentReader returned %T", v), nil)
	}
	return v4SegmentReader{Reader: r}, nil
}

// lastMessageIDOf opens a reader at the latest position, returns its GetLastMessageID, and closes it.
func lastMessageIDOf(c *Client, cfg readerConfig, seg readerSegment) (pulsar.MessageID, error) {
	r, err := openSegmentReader(c, cfg, seg, pulsar.LatestMessageID())
	if err != nil {
		return nil, err
	}
	defer r.Close()
	v4r, ok := r.(v4SegmentReader)
	if !ok {
		return nil, newError(CategoryUnknown, fmt.Sprintf("segment reader is a %T", r), nil)
	}
	id, err := v4r.GetLastMessageID()
	if err != nil {
		return nil, fromV4Error(err)
	}
	return id, nil
}
