// SPDX-FileCopyrightText: 2024 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package libpdgo

import (
	"time"

	"github.com/xmidt-org/wrp-go/v5"
)

// CancelFunc is a function that cancels a listener registration.
type CancelFunc func()

// Registered is emitted when the adapter confirms registration.
type Registered struct {
	// At holds the time when the registration was confirmed.
	At time.Time

	// Status is the status code from the authorization message.
	Status int64
}

// RegisteredListener is the interface that must be implemented by types that
// want to receive Registered notifications.
type RegisteredListener interface {
	OnRegistered(Registered)
}

// RegisteredListenerFunc is a function type that implements RegisteredListener.
type RegisteredListenerFunc func(Registered)

func (f RegisteredListenerFunc) OnRegistered(r Registered) {
	f(r)
}

// Keepalive is emitted when a ServiceAlive message is received from the adapter.
type Keepalive struct {
	// At holds the time when the keepalive was received.
	At time.Time
}

// KeepaliveListener is the interface that must be implemented by types that
// want to receive Keepalive notifications.
type KeepaliveListener interface {
	OnKeepalive(Keepalive)
}

// KeepaliveListenerFunc is a function type that implements KeepaliveListener.
type KeepaliveListenerFunc func(Keepalive)

func (f KeepaliveListenerFunc) OnKeepalive(k Keepalive) {
	f(k)
}

// MsgListener is the interface that must be implemented by types that want
// to receive wrp.Message notifications.
type MsgListener interface {
	OnMessage(wrp.Message)
}

// MsgListenerFunc is a function type that implements MsgListener.
type MsgListenerFunc func(wrp.Message)

func (f MsgListenerFunc) OnMessage(m wrp.Message) {
	f(m)
}

// ErrorEvent is emitted for connection/protocol errors.
type ErrorEvent struct {
	// At holds the time when the error occurred.
	At time.Time

	// Err is the error that occurred.
	Err error
}

// ErrorListener is the interface that must be implemented by types that
// want to receive ErrorEvent notifications.
type ErrorListener interface {
	OnError(ErrorEvent)
}

// ErrorListenerFunc is a function type that implements ErrorListener.
type ErrorListenerFunc func(ErrorEvent)

func (f ErrorListenerFunc) OnError(e ErrorEvent) {
	f(e)
}
