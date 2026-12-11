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
	"strings"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/internal/v5bridge"
)

// ErrorCategory classifies a pulsarv5 error. Match it with errors.Is against
// the Err* sentinels.
type ErrorCategory int

const (
	CategoryUnknown ErrorCategory = iota
	CategoryNotFound
	CategoryAuthentication
	CategoryAuthorization
	CategoryTimeout
	CategoryAlreadyClosed
	CategoryProducerBusy
	CategoryConsumerBusy
	CategoryIncompatibleSchema
	CategoryTopicTerminated
	CategoryNotConnected
	CategoryProducerQueueFull
	CategoryMemoryBufferFull
	CategoryTransactionConflict
	CategoryCrypto
	CategoryInvalidConfiguration
	CategoryInvalidServiceURL
	CategoryNotSupported
)

var categoryNames = map[ErrorCategory]string{
	CategoryUnknown:              "unknown error",
	CategoryNotFound:             "not found",
	CategoryAuthentication:       "authentication failed",
	CategoryAuthorization:        "authorization failed",
	CategoryTimeout:              "timeout",
	CategoryAlreadyClosed:        "already closed",
	CategoryProducerBusy:         "producer busy",
	CategoryConsumerBusy:         "consumer busy",
	CategoryIncompatibleSchema:   "incompatible schema",
	CategoryTopicTerminated:      "topic terminated",
	CategoryNotConnected:         "not connected",
	CategoryProducerQueueFull:    "producer queue full",
	CategoryMemoryBufferFull:     "memory buffer full",
	CategoryTransactionConflict:  "transaction conflict",
	CategoryCrypto:               "crypto error",
	CategoryInvalidConfiguration: "invalid configuration",
	CategoryInvalidServiceURL:    "invalid service URL",
	CategoryNotSupported:         "not supported",
}

// String returns a short description of the category.
func (c ErrorCategory) String() string {
	if s, ok := categoryNames[c]; ok {
		return s
	}
	return "unknown error"
}

// Error is the error type returned by the pulsarv5 package.
type Error struct {
	Category ErrorCategory
	Message  string
	Cause    error
}

// Error implements the error interface.
func (e *Error) Error() string {
	s := e.Category.String()
	if e.Message != "" {
		s += ": " + e.Message
	}
	if e.Cause != nil {
		s += ": " + e.Cause.Error()
	}
	return s
}

// Unwrap returns the underlying cause, if any.
func (e *Error) Unwrap() error { return e.Cause }

// Is reports true when target is a sentinel (no message, no cause) of the same category.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	if !ok || t == nil {
		return false
	}
	return t.Message == "" && t.Cause == nil && t.Category == e.Category
}

// Sentinel errors, one per category, for use with errors.Is.
var (
	ErrUnknown              = &Error{Category: CategoryUnknown}
	ErrNotFound             = &Error{Category: CategoryNotFound}
	ErrAuthentication       = &Error{Category: CategoryAuthentication}
	ErrAuthorization        = &Error{Category: CategoryAuthorization}
	ErrTimeout              = &Error{Category: CategoryTimeout}
	ErrAlreadyClosed        = &Error{Category: CategoryAlreadyClosed}
	ErrProducerBusy         = &Error{Category: CategoryProducerBusy}
	ErrConsumerBusy         = &Error{Category: CategoryConsumerBusy}
	ErrIncompatibleSchema   = &Error{Category: CategoryIncompatibleSchema}
	ErrTopicTerminated      = &Error{Category: CategoryTopicTerminated}
	ErrNotConnected         = &Error{Category: CategoryNotConnected}
	ErrProducerQueueFull    = &Error{Category: CategoryProducerQueueFull}
	ErrMemoryBufferFull     = &Error{Category: CategoryMemoryBufferFull}
	ErrTransactionConflict  = &Error{Category: CategoryTransactionConflict}
	ErrCrypto               = &Error{Category: CategoryCrypto}
	ErrInvalidConfiguration = &Error{Category: CategoryInvalidConfiguration}
	ErrInvalidServiceURL    = &Error{Category: CategoryInvalidServiceURL}
	ErrNotSupported         = &Error{Category: CategoryNotSupported}
)

func newError(c ErrorCategory, msg string, cause error) *Error {
	return &Error{Category: c, Message: msg, Cause: cause}
}

const serverErrorPrefix = "server error: "

// fromV4Error maps an error returned by the v4 client to a *Error. nil stays
// nil; *Error values, context.Canceled and context.DeadlineExceeded pass
// through unchanged.
func fromV4Error(err error) error {
	if err == nil {
		return nil
	}
	var v5err *Error
	if errors.As(err, &v5err) {
		return err
	}
	// A transaction error comes before the ctx passthrough: when the coordinator's own timeout
	// ends a registration, v4 joins the ctx error to ErrTransaction, though the caller's ctx is live.
	if errors.Is(err, pulsar.ErrTransaction) {
		return newError(CategoryTransactionConflict, "", err)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var txnErr *v5bridge.TxnServerError
	if errors.As(err, &txnErr) {
		return newError(categoryFromServerError(txnErr.Code), txnErr.Message, err)
	}
	var v4err *pulsar.Error
	if errors.As(err, &v4err) {
		return newError(categoryFromV4Result(v4err.Result()), "", err)
	}
	switch {
	case errors.Is(err, internal.ErrRequestTimeOut):
		return newError(CategoryTimeout, "", err)
	case isConnectionClosed(err):
		return newError(CategoryNotConnected, "", err)
	}
	if msg := err.Error(); strings.HasPrefix(msg, serverErrorPrefix) {
		rest := msg[len(serverErrorPrefix):]
		if name, detail, ok := strings.Cut(rest, ":"); ok {
			if v, found := pb.ServerError_value[strings.TrimSpace(name)]; found {
				return newError(categoryFromServerError(pb.ServerError(v)), strings.TrimSpace(detail), err)
			}
		}
	}
	return newError(CategoryUnknown, "", err)
}

// isConnectionClosed reports whether err, or an error it wraps, is v4's ErrConnectionClosed. v4
// fails the requests still pending on a connection that closes with an unexported error of the
// same text, which is matched by its text.
func isConnectionClosed(err error) bool {
	return errors.Is(err, internal.ErrConnectionClosed) ||
		anyError(err, func(e error) bool { return e.Error() == internal.ErrConnectionClosed.Error() })
}

// fromServerError maps a broker ServerError and its message to a *Error.
func fromServerError(se pb.ServerError, msg string) *Error {
	return newError(categoryFromServerError(se), msg, nil)
}

func categoryFromV4Result(r pulsar.Result) ErrorCategory {
	switch r {
	case pulsar.TopicNotFound:
		return CategoryNotFound
	case pulsar.AuthenticationError, pulsar.ErrorGettingAuthenticationData:
		return CategoryAuthentication
	case pulsar.AuthorizationError:
		return CategoryAuthorization
	case pulsar.TimeoutError:
		return CategoryTimeout
	case pulsar.AlreadyClosedError, pulsar.ProducerClosed, pulsar.ConsumerClosed:
		return CategoryAlreadyClosed
	case pulsar.ProducerFenced:
		return CategoryProducerBusy
	case pulsar.ConsumerBusy:
		return CategoryConsumerBusy
	case pulsar.SchemaFailure:
		return CategoryIncompatibleSchema
	case pulsar.TopicTerminated:
		return CategoryTopicTerminated
	case pulsar.ConnectError, pulsar.NotConnectedError, pulsar.LookupError, pulsar.ServiceUnitNotReady:
		return CategoryNotConnected
	case pulsar.ProducerQueueIsFull:
		return CategoryProducerQueueFull
	case pulsar.ClientMemoryBufferIsFull:
		return CategoryMemoryBufferFull
	case pulsar.InvalidStatus, pulsar.TransactionNoFoundError:
		return CategoryTransactionConflict
	case pulsar.CryptoError:
		return CategoryCrypto
	case pulsar.InvalidConfiguration, pulsar.InvalidTopicName, pulsar.InvalidBatchBuilderType,
		pulsar.InvalidMessage, pulsar.MessageTooBig:
		return CategoryInvalidConfiguration
	case pulsar.InvalidURL:
		return CategoryInvalidServiceURL
	case pulsar.OperationNotSupported:
		return CategoryNotSupported
	default:
		return CategoryUnknown
	}
}

func categoryFromServerError(se pb.ServerError) ErrorCategory {
	switch se {
	case pb.ServerError_TopicNotFound, pb.ServerError_SubscriptionNotFound, pb.ServerError_ConsumerNotFound:
		return CategoryNotFound
	case pb.ServerError_AuthenticationError:
		return CategoryAuthentication
	case pb.ServerError_AuthorizationError, pb.ServerError_NotAllowedError:
		return CategoryAuthorization
	case pb.ServerError_ConsumerBusy, pb.ServerError_ConsumerAssignError:
		return CategoryConsumerBusy
	case pb.ServerError_ProducerBusy, pb.ServerError_ProducerFenced:
		return CategoryProducerBusy
	case pb.ServerError_IncompatibleSchema:
		return CategoryIncompatibleSchema
	case pb.ServerError_TopicTerminatedError:
		return CategoryTopicTerminated
	case pb.ServerError_ServiceNotReady, pb.ServerError_TooManyRequests:
		return CategoryNotConnected
	case pb.ServerError_InvalidTxnStatus, pb.ServerError_TransactionConflict,
		pb.ServerError_TransactionNotFound, pb.ServerError_TransactionCoordinatorNotFound:
		return CategoryTransactionConflict
	case pb.ServerError_InvalidTopicName:
		return CategoryInvalidConfiguration
	case pb.ServerError_UnsupportedVersionError:
		return CategoryNotSupported
	default:
		return CategoryUnknown
	}
}
