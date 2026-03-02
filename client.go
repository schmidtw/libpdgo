// SPDX-FileCopyrightText: 2024 Comcast Cable Communications Management, LLC
// SPDX-FileCopyrightText: 2026 Weston Schmidt <weston_schmidt@alumni.purdue.edu>
// SPDX-License-Identifier: Apache-2.0

package libpdgo

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/xmidt-org/eventor"
	"github.com/xmidt-org/wrp-go/v5"
	"go.nanomsg.org/mangos/v3"
	"go.nanomsg.org/mangos/v3/protocol"
	"go.nanomsg.org/mangos/v3/protocol/pull"
	"go.nanomsg.org/mangos/v3/protocol/push"

	// register transports
	_ "go.nanomsg.org/mangos/v3/transport/tcp"
)

var (
	ErrAlreadyStarted = errors.New("client already started")
	ErrNotStarted     = errors.New("client not started")
)

// Client is a Go client for connecting to the libparodus adapter. It implements
// wrp.Processor, allowing it to be used in the xmidt-agent message pipeline.
type Client struct {
	lock     sync.Mutex
	wg       sync.WaitGroup
	shutdown context.CancelFunc

	// Config (set in New / options)
	adapterURL  string
	listenURL   string
	serviceName string
	handlers    []wrp.Processor
	recvTimeout time.Duration
	sendTimeout time.Duration
	nowFunc     func() time.Time

	// Eventor listeners
	registeredListeners eventor.Eventor[RegisteredListener]
	keepaliveListeners  eventor.Eventor[KeepaliveListener]
	msgListeners        eventor.Eventor[MsgListener]
	errorListeners      eventor.Eventor[ErrorListener]

	// Runtime
	pushSock   protocol.Socket
	pullSock   protocol.Socket
	registered chan struct{}
}

// Compile-time check that Client implements wrp.Processor.
var _ wrp.Processor = (*Client)(nil)

// New creates a new Client with the given parameters and options. The client
// does not connect until Start is called.
func New(adapterURL, listenURL, serviceName string, opts ...Option) (*Client, error) {
	c := Client{
		adapterURL:  adapterURL,
		listenURL:   listenURL,
		serviceName: serviceName,
		recvTimeout: time.Second,
		sendTimeout: time.Second,
		nowFunc:     time.Now,
	}

	required := []Option{
		validateAdapterURL(),
		validateListenURL(),
		validateServiceName(),
	}

	opts = append(opts, required...)

	for _, o := range opts {
		if o != nil {
			if err := o.apply(&c); err != nil {
				return nil, err
			}
		}
	}

	return &c, nil
}

// Start connects to the adapter, sends a service registration message, and
// blocks until the adapter confirms the registration or the context is canceled.
func (c *Client) Start(ctx context.Context) error {
	registered, err := c.start()
	if err != nil {
		return err
	}
	if registered == nil {
		return nil // already started
	}

	// Block until registered or context canceled.
	select {
	case <-registered:
		return nil
	case <-ctx.Done():
		c.Stop()
		return ctx.Err()
	}
}

// start performs the locked setup: creates sockets, sends the registration
// message, commits state, and starts the receive goroutine. It returns the
// registered channel to wait on, or nil if the client is already started.
func (c *Client) start() (chan struct{}, error) {
	c.lock.Lock()
	defer c.lock.Unlock()

	if c.shutdown != nil {
		return nil, nil
	}

	runCtx, shutdown := context.WithCancel(context.Background())

	pullSock, pushSock, err := c.setupSockets()
	if err != nil {
		shutdown()
		return nil, err
	}

	// Send service registration message to the adapter.
	regMsg := wrp.Message{
		Type:        wrp.ServiceRegistrationMessageType,
		URL:         c.listenURL,
		ServiceName: c.serviceName,
	}

	var buf []byte
	if err := wrp.NewEncoderBytes(&buf, wrp.Msgpack).Encode(&regMsg); err != nil {
		_ = pullSock.Close()
		_ = pushSock.Close()
		shutdown()
		return nil, err
	}

	if err := pushSock.Send(buf); err != nil {
		_ = pullSock.Close()
		_ = pushSock.Close()
		shutdown()
		return nil, err
	}

	// Point of no return — commit state and start the receive goroutine.
	registered := make(chan struct{})
	c.shutdown = shutdown
	c.pullSock = pullSock
	c.pushSock = pushSock
	c.registered = registered

	c.wg.Go(func() {
		c.receive(runCtx)
	})

	return registered, nil
}

// Stop stops the client. If the client is already stopped, this is a no-op.
func (c *Client) Stop() {
	c.lock.Lock()
	shutdown := c.shutdown

	if shutdown != nil {
		shutdown()
	}

	c.shutdown = nil
	pullSock := c.pullSock
	pushSock := c.pushSock
	c.pullSock = nil
	c.pushSock = nil
	c.lock.Unlock()

	c.wg.Wait()

	if pullSock != nil {
		_ = pullSock.Close()
	}
	if pushSock != nil {
		_ = pushSock.Close()
	}
}

// Send encodes and sends a WRP message to the adapter via the PUSH socket.
func (c *Client) Send(msg wrp.Message) error {
	c.lock.Lock()
	sock := c.pushSock
	c.lock.Unlock()

	if sock == nil {
		return ErrNotStarted
	}

	var buf []byte
	if err := wrp.NewEncoderBytes(&buf, wrp.Msgpack).Encode(&msg); err != nil {
		return err
	}

	return sock.Send(buf)
}

// ProcessWRP implements wrp.Processor, delegating to Send.
func (c *Client) ProcessWRP(_ context.Context, msg wrp.Message) error {
	return c.Send(msg)
}

// AddRegisteredListener adds a listener for Registered events.
func (c *Client) AddRegisteredListener(l RegisteredListener) CancelFunc {
	return CancelFunc(c.registeredListeners.Add(l))
}

// AddKeepaliveListener adds a listener for Keepalive events.
func (c *Client) AddKeepaliveListener(l KeepaliveListener) CancelFunc {
	return CancelFunc(c.keepaliveListeners.Add(l))
}

// AddMessageListener adds a listener for incoming WRP messages.
func (c *Client) AddMessageListener(l MsgListener) CancelFunc {
	return CancelFunc(c.msgListeners.Add(l))
}

// AddErrorListener adds a listener for error events.
func (c *Client) AddErrorListener(l ErrorListener) CancelFunc {
	return CancelFunc(c.errorListeners.Add(l))
}

// AddHandler adds a handler to the list of handlers called when a WRP message
// is received from the adapter.
func (c *Client) AddHandler(h wrp.Processor) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.handlers = append(c.handlers, h)
}

// receive is the main receive loop. It reads messages from the PULL socket,
// decodes them, and dispatches them based on type.
func (c *Client) receive(ctx context.Context) {
	registeredOnce := sync.Once{}

	for {
		if ctx.Err() != nil {
			return
		}

		c.lock.Lock()
		sock := c.pullSock
		c.lock.Unlock()

		if sock == nil {
			return
		}

		bytes, err := sock.Recv()
		if errors.Is(err, mangos.ErrRecvTimeout) {
			continue
		}
		if err != nil {
			c.errorListeners.Visit(func(l ErrorListener) {
				l.OnError(ErrorEvent{
					At:  c.nowFunc(),
					Err: err,
				})
			})
			continue
		}

		var msg wrp.Message
		err = wrp.NewDecoderBytes(bytes, wrp.Msgpack).Decode(&msg)
		if err != nil {
			c.errorListeners.Visit(func(l ErrorListener) {
				l.OnError(ErrorEvent{
					At:  c.nowFunc(),
					Err: err,
				})
			})
			continue
		}

		switch msg.Type {
		case wrp.AuthorizationMessageType:
			var status int64
			if msg.Status != nil {
				status = *msg.Status
			}
			registeredOnce.Do(func() {
				close(c.registered)
			})
			c.registeredListeners.Visit(func(l RegisteredListener) {
				l.OnRegistered(Registered{
					At:     c.nowFunc(),
					Status: status,
				})
			})

		case wrp.ServiceAliveMessageType:
			c.keepaliveListeners.Visit(func(l KeepaliveListener) {
				l.OnKeepalive(Keepalive{
					At: c.nowFunc(),
				})
			})

		case wrp.Invalid0MessageType, wrp.Invalid1MessageType:
			// Drop invalid messages.
			continue

		default:
			// Forward to handlers and notify message listeners.
			c.lock.Lock()
			handlers := make([]wrp.Processor, len(c.handlers))
			copy(handlers, c.handlers)
			c.lock.Unlock()
			for _, h := range handlers {
				_ = h.ProcessWRP(ctx, msg)
			}
			c.msgListeners.Visit(func(l MsgListener) {
				l.OnMessage(msg)
			})
		}
	}
}

// setupSockets creates and configures the PULL and PUSH sockets. On error,
// any sockets that were successfully created are closed before returning.
func (c *Client) setupSockets() (pullSock protocol.Socket, pushSock protocol.Socket, err error) {
	defer func() {
		if err != nil {
			if pullSock != nil {
				_ = pullSock.Close()
			}
			if pushSock != nil {
				_ = pushSock.Close()
			}
		}
	}()

	pullSock, err = pull.NewSocket()
	if err != nil {
		return nil, nil, err
	}

	if err = pullSock.SetOption(mangos.OptionRecvDeadline, c.recvTimeout); err != nil {
		return nil, nil, err
	}

	if err = pullSock.Listen(c.listenURL); err != nil {
		return nil, nil, err
	}

	pushSock, err = push.NewSocket()
	if err != nil {
		return nil, nil, err
	}

	if err = pushSock.SetOption(mangos.OptionSendDeadline, c.sendTimeout); err != nil {
		return nil, nil, err
	}

	if err = pushSock.SetOption(mangos.OptionWriteQLen, 1); err != nil {
		return nil, nil, err
	}

	if err = pushSock.Dial(c.adapterURL); err != nil {
		return nil, nil, err
	}

	return pullSock, pushSock, nil
}
