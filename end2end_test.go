// SPDX-FileCopyrightText: 2024 Comcast Cable Communications Management, LLC
// SPDX-FileCopyrightText: 2026 Weston Schmidt <weston_schmidt@alumni.purdue.edu>
// SPDX-License-Identifier: Apache-2.0

package libpdgo

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xmidt-org/libpdgo/internal/testadapter"
	"github.com/xmidt-org/wrp-go/v5"
)

type recordingHandler struct {
	lock sync.Mutex
	msgs []wrp.Message
}

func (h *recordingHandler) ProcessWRP(_ context.Context, msg wrp.Message) error {
	h.lock.Lock()
	defer h.lock.Unlock()
	h.msgs = append(h.msgs, msg)
	return nil
}

func (h *recordingHandler) getMessages() []wrp.Message {
	h.lock.Lock()
	defer h.lock.Unlock()
	out := make([]wrp.Message, len(h.msgs))
	copy(out, h.msgs)
	return out
}

func waitFor(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	for !check() {
		if ctx.Err() != nil {
			t.Fatal("timed out waiting for condition")
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestEnd2End_Registration(t *testing.T) {
	adapterURL := "tcp://127.0.0.1:16660"
	clientURL := "tcp://127.0.0.1:16661"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adapter := testadapter.New(adapterURL, 100*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond)
	err := adapter.Start(ctx)
	require.NoError(t, err)
	defer adapter.Stop()

	handler := &recordingHandler{}

	var registeredCalled int
	var registeredLock sync.Mutex

	c, err := New(adapterURL, clientURL, "test-svc", Handler(handler),
		ReceiveTimeout(100*time.Millisecond),
		SendTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)

	c.AddRegisteredListener(RegisteredListenerFunc(func(r Registered) {
		registeredLock.Lock()
		registeredCalled++
		registeredLock.Unlock()
		assert.Equal(t, int64(200), r.Status)
		assert.False(t, r.At.IsZero())
	}))

	err = c.Start(ctx)
	require.NoError(t, err)
	defer c.Stop()

	// Verify registered was called.
	waitFor(t, ctx, func() bool {
		registeredLock.Lock()
		defer registeredLock.Unlock()
		return registeredCalled > 0
	})
}

func TestEnd2End_Keepalive(t *testing.T) {
	adapterURL := "tcp://127.0.0.1:16662"
	clientURL := "tcp://127.0.0.1:16663"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adapter := testadapter.New(adapterURL, 100*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond)
	err := adapter.Start(ctx)
	require.NoError(t, err)
	defer adapter.Stop()

	handler := &recordingHandler{}

	var keepaliveCalled int
	var keepaliveLock sync.Mutex

	c, err := New(adapterURL, clientURL, "test-svc", Handler(handler),
		ReceiveTimeout(100*time.Millisecond),
		SendTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)

	c.AddKeepaliveListener(KeepaliveListenerFunc(func(k Keepalive) {
		keepaliveLock.Lock()
		keepaliveCalled++
		keepaliveLock.Unlock()
		assert.False(t, k.At.IsZero())
	}))

	err = c.Start(ctx)
	require.NoError(t, err)
	defer c.Stop()

	// Wait for at least one keepalive.
	waitFor(t, ctx, func() bool {
		keepaliveLock.Lock()
		defer keepaliveLock.Unlock()
		return keepaliveCalled > 0
	})
}

func TestEnd2End_SendMessages(t *testing.T) {
	adapterURL := "tcp://127.0.0.1:16664"
	clientURL := "tcp://127.0.0.1:16665"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adapter := testadapter.New(adapterURL, 100*time.Millisecond, 100*time.Millisecond, 200*time.Millisecond)
	err := adapter.Start(ctx)
	require.NoError(t, err)
	defer adapter.Stop()

	handler := &recordingHandler{}

	c, err := New(adapterURL, clientURL, "test-svc", Handler(handler),
		ReceiveTimeout(100*time.Millisecond),
		SendTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)

	err = c.Start(ctx)
	require.NoError(t, err)
	defer c.Stop()

	// Send a message from client to adapter.
	sendMsg := wrp.Message{
		Type:        wrp.SimpleEventMessageType,
		Source:      "mac:112233445566/test-svc",
		Destination: "event:testing/something",
	}

	err = c.Send(sendMsg)
	require.NoError(t, err)

	// Wait for the adapter to receive the message.
	waitFor(t, ctx, func() bool {
		return len(adapter.GetReceived()) > 0
	})

	received := adapter.GetReceived()
	assert.Equal(t, wrp.SimpleEventMessageType, received[0].Type)
	assert.Equal(t, "mac:112233445566/test-svc", received[0].Source)
	assert.Equal(t, "event:testing/something", received[0].Destination)
}

func TestEnd2End_ProcessWRP(t *testing.T) {
	adapterURL := "tcp://127.0.0.1:16666"
	clientURL := "tcp://127.0.0.1:16667"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adapter := testadapter.New(adapterURL, 100*time.Millisecond, 100*time.Millisecond, 200*time.Millisecond)
	err := adapter.Start(ctx)
	require.NoError(t, err)
	defer adapter.Stop()

	handler := &recordingHandler{}

	c, err := New(adapterURL, clientURL, "test-svc", Handler(handler),
		ReceiveTimeout(100*time.Millisecond),
		SendTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)

	err = c.Start(ctx)
	require.NoError(t, err)
	defer c.Stop()

	// Use ProcessWRP (wrp.Processor interface).
	sendMsg := wrp.Message{
		Type:        wrp.SimpleEventMessageType,
		Source:      "mac:112233445566/test-svc",
		Destination: "event:testing/something",
	}

	err = c.ProcessWRP(ctx, sendMsg)
	require.NoError(t, err)

	waitFor(t, ctx, func() bool {
		return len(adapter.GetReceived()) > 0
	})

	received := adapter.GetReceived()
	assert.Equal(t, wrp.SimpleEventMessageType, received[0].Type)
}

func TestEnd2End_ReceiveMessages(t *testing.T) {
	adapterURL := "tcp://127.0.0.1:16668"
	clientURL := "tcp://127.0.0.1:16669"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adapter := testadapter.New(adapterURL, 100*time.Millisecond, 100*time.Millisecond, 200*time.Millisecond)
	err := adapter.Start(ctx)
	require.NoError(t, err)
	defer adapter.Stop()

	handler := &recordingHandler{}

	var msgCalled int
	var msgLock sync.Mutex

	c, err := New(adapterURL, clientURL, "test-svc", Handler(handler),
		ReceiveTimeout(100*time.Millisecond),
		SendTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)

	c.AddMessageListener(MsgListenerFunc(func(m wrp.Message) {
		msgLock.Lock()
		msgCalled++
		msgLock.Unlock()
	}))

	err = c.Start(ctx)
	require.NoError(t, err)
	defer c.Stop()

	// Send a message from adapter to client.
	err = adapter.SendToClient(wrp.Message{
		Type:        wrp.SimpleEventMessageType,
		Source:      "mac:112233445566/cloud",
		Destination: "mac:112233445566/test-svc",
	})
	require.NoError(t, err)

	// Wait for handler to receive the message.
	waitFor(t, ctx, func() bool {
		return len(handler.getMessages()) > 0
	})

	msgs := handler.getMessages()
	assert.Equal(t, wrp.SimpleEventMessageType, msgs[0].Type)
	assert.Equal(t, "mac:112233445566/cloud", msgs[0].Source)

	// Wait for message listener to be called.
	waitFor(t, ctx, func() bool {
		msgLock.Lock()
		defer msgLock.Unlock()
		return msgCalled > 0
	})
}

func TestEnd2End_GracefulShutdown(t *testing.T) {
	adapterURL := "tcp://127.0.0.1:16670"
	clientURL := "tcp://127.0.0.1:16671"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adapter := testadapter.New(adapterURL, 100*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond)
	err := adapter.Start(ctx)
	require.NoError(t, err)
	defer adapter.Stop()

	handler := &recordingHandler{}

	c, err := New(adapterURL, clientURL, "test-svc", Handler(handler),
		ReceiveTimeout(100*time.Millisecond),
		SendTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)

	err = c.Start(ctx)
	require.NoError(t, err)

	// Stop should return cleanly.
	c.Stop()

	// Double-stop should be safe.
	c.Stop()

	// Sending after stop should fail.
	err = c.Send(wrp.Message{})
	assert.ErrorIs(t, err, ErrNotStarted)
}

func TestEnd2End_ContextCancellation(t *testing.T) {
	adapterURL := "tcp://127.0.0.1:16672"
	clientURL := "tcp://127.0.0.1:16673"

	// Use a very short timeout so we don't wait long.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	// Don't start an adapter — the client should fail/timeout.
	handler := &recordingHandler{}

	c, err := New(adapterURL, clientURL, "test-svc", Handler(handler),
		ReceiveTimeout(100*time.Millisecond),
		SendTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)

	err = c.Start(ctx)
	assert.Error(t, err)
}

func TestEnd2End_StartIdempotent(t *testing.T) {
	adapterURL := "tcp://127.0.0.1:16674"
	clientURL := "tcp://127.0.0.1:16675"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adapter := testadapter.New(adapterURL, 100*time.Millisecond, 100*time.Millisecond, 200*time.Millisecond)
	err := adapter.Start(ctx)
	require.NoError(t, err)
	defer adapter.Stop()

	handler := &recordingHandler{}

	c, err := New(adapterURL, clientURL, "test-svc", Handler(handler),
		ReceiveTimeout(100*time.Millisecond),
		SendTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)

	err = c.Start(ctx)
	require.NoError(t, err)
	defer c.Stop()

	// Second Start should be a no-op.
	err = c.Start(ctx)
	assert.NoError(t, err)
}
