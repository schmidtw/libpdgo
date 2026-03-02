// SPDX-FileCopyrightText: 2024 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

// Package testadapter provides a minimal adapter for testing. It mimics the
// server side of the libparodus protocol: receives service registrations,
// sends authorization-accepted messages, sends periodic keepalives, and
// relays WRP messages to/from registered clients.
package testadapter

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/xmidt-org/wrp-go/v5"
	"go.nanomsg.org/mangos/v3"
	"go.nanomsg.org/mangos/v3/protocol"
	"go.nanomsg.org/mangos/v3/protocol/pull"
	"go.nanomsg.org/mangos/v3/protocol/push"

	// register transports
	_ "go.nanomsg.org/mangos/v3/transport/tcp"
)

var (
	authAcceptedMsg = wrp.MustEncode(
		&wrp.Message{
			Type: wrp.AuthorizationMessageType,
			Status: func() *int64 {
				s := int64(200)
				return &s
			}(),
		},
		wrp.Msgpack)

	serviceAliveMsg = wrp.MustEncode(
		&wrp.Message{
			Type: wrp.ServiceAliveMessageType,
		},
		wrp.Msgpack)
)

// Adapter is a minimal test adapter that mimics the server side of the
// libparodus protocol.
type Adapter struct {
	lock              sync.Mutex
	wg                sync.WaitGroup
	cancel            context.CancelFunc
	pullSock          protocol.Socket
	clientPushSock    protocol.Socket
	received          []wrp.Message
	listenURL         string
	recvTimeout       time.Duration
	sendTimeout       time.Duration
	keepaliveInterval time.Duration
}

// New creates a new test Adapter that listens on the given URL.
func New(listenURL string, recvTimeout, sendTimeout, keepaliveInterval time.Duration) *Adapter {
	return &Adapter{
		listenURL:         listenURL,
		recvTimeout:       recvTimeout,
		sendTimeout:       sendTimeout,
		keepaliveInterval: keepaliveInterval,
	}
}

// Start begins listening for client messages. It blocks until the PULL socket
// is ready, then runs a receive loop in a goroutine.
func (a *Adapter) Start(ctx context.Context) error {
	sock, err := pull.NewSocket()
	if err != nil {
		return err
	}

	err = sock.SetOption(mangos.OptionRecvDeadline, a.recvTimeout)
	if err != nil {
		_ = sock.Close()
		return err
	}

	err = sock.Listen(a.listenURL)
	if err != nil {
		_ = sock.Close()
		return err
	}

	// Create an internal context derived from the parent so Stop() can
	// cancel all goroutines immediately without waiting for the parent
	// context to expire.
	var runCtx context.Context
	runCtx, a.cancel = context.WithCancel(ctx)

	a.lock.Lock()
	a.pullSock = sock
	a.lock.Unlock()

	a.wg.Go(func() {
		a.receive(runCtx)
	})

	return nil
}

// Stop cancels all goroutines, waits for them to finish, and closes sockets.
func (a *Adapter) Stop() {
	if a.cancel != nil {
		a.cancel()
	}

	a.wg.Wait()

	a.lock.Lock()
	if a.pullSock != nil {
		_ = a.pullSock.Close()
		a.pullSock = nil
	}
	if a.clientPushSock != nil {
		_ = a.clientPushSock.Close()
		a.clientPushSock = nil
	}
	a.lock.Unlock()
}

// SendToClient sends a WRP message to the registered client.
func (a *Adapter) SendToClient(msg wrp.Message) error {
	a.lock.Lock()
	sock := a.clientPushSock
	a.lock.Unlock()

	if sock == nil {
		return errors.New("no client connected")
	}

	var buf []byte
	if err := wrp.NewEncoderBytes(&buf, wrp.Msgpack).Encode(&msg); err != nil {
		return err
	}

	return sock.Send(buf)
}

// GetReceived returns a copy of all WRP messages received from the client.
func (a *Adapter) GetReceived() []wrp.Message {
	a.lock.Lock()
	defer a.lock.Unlock()

	out := make([]wrp.Message, len(a.received))
	copy(out, a.received)
	return out
}

func (a *Adapter) receive(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		a.lock.Lock()
		sock := a.pullSock
		a.lock.Unlock()

		if sock == nil {
			return
		}

		bytes, err := sock.Recv()
		if errors.Is(err, mangos.ErrRecvTimeout) {
			continue
		}
		if err != nil {
			return
		}

		var msg wrp.Message
		err = wrp.NewDecoderBytes(bytes, wrp.Msgpack).Decode(&msg)
		if err != nil {
			continue
		}

		switch msg.Type {
		case wrp.ServiceRegistrationMessageType:
			a.handleRegistration(ctx, msg)
		default:
			a.lock.Lock()
			a.received = append(a.received, msg)
			a.lock.Unlock()
		}
	}
}

func (a *Adapter) handleRegistration(ctx context.Context, msg wrp.Message) {
	clientURL := msg.URL

	pushSock, err := push.NewSocket()
	if err != nil {
		return
	}

	if err = pushSock.SetOption(mangos.OptionSendDeadline, a.sendTimeout); err != nil {
		_ = pushSock.Close()
		return
	}

	if err = pushSock.SetOption(mangos.OptionWriteQLen, 1); err != nil {
		_ = pushSock.Close()
		return
	}

	if err = pushSock.Dial(clientURL); err != nil {
		_ = pushSock.Close()
		return
	}

	a.lock.Lock()
	if a.clientPushSock != nil {
		_ = a.clientPushSock.Close()
	}
	a.clientPushSock = pushSock
	a.lock.Unlock()

	// Send authorization accepted.
	_ = pushSock.Send(authAcceptedMsg)

	// Start keepalive goroutine.
	a.wg.Go(func() {
		a.keepalive(ctx, pushSock)
	})
}

func (a *Adapter) keepalive(ctx context.Context, sock protocol.Socket) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(a.keepaliveInterval):
		}

		if err := sock.Send(serviceAliveMsg); err != nil {
			return
		}
	}
}
