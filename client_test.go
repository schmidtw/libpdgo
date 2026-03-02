// SPDX-FileCopyrightText: 2024 Comcast Cable Communications Management, LLC
// SPDX-FileCopyrightText: 2026 Weston Schmidt <weston_schmidt@alumni.purdue.edu>
// SPDX-License-Identifier: Apache-2.0

package libpdgo

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xmidt-org/wrp-go/v5"
)

func TestNew_Valid(t *testing.T) {
	c, err := New(
		"tcp://127.0.0.1:6666",
		"tcp://127.0.0.1:7777",
		"test",
		Handler(noopHandler{}),
	)
	require.NoError(t, err)
	require.NotNil(t, c)

	assert.Equal(t, "tcp://127.0.0.1:6666", c.adapterURL)
	assert.Equal(t, "tcp://127.0.0.1:7777", c.listenURL)
	assert.Equal(t, "test", c.serviceName)
	assert.Len(t, c.handlers, 1)
	assert.NotNil(t, c.nowFunc)
}

func TestNew_WithOptions(t *testing.T) {
	c, err := New(
		"tcp://127.0.0.1:6666",
		"tcp://127.0.0.1:7777",
		"test",
		ReceiveTimeout(500),
		SendTimeout(300),
	)
	require.NoError(t, err)
	require.NotNil(t, c)

	assert.Equal(t, 500, int(c.recvTimeout))
	assert.Equal(t, 300, int(c.sendTimeout))
}

func TestNew_MissingParams(t *testing.T) {
	_, err := New("", "tcp://127.0.0.1:7777", "test")
	assert.ErrorIs(t, err, ErrInvalidInput)

	_, err = New("tcp://127.0.0.1:6666", "", "test")
	assert.ErrorIs(t, err, ErrInvalidInput)

	_, err = New("tcp://127.0.0.1:6666", "tcp://127.0.0.1:7777", "")
	assert.ErrorIs(t, err, ErrInvalidInput)
}

func TestNew_NoHandlers(t *testing.T) {
	c, err := New("tcp://127.0.0.1:6666", "tcp://127.0.0.1:7777", "test")
	require.NoError(t, err)
	require.NotNil(t, c)
	assert.Empty(t, c.handlers)
}

func TestStopIdempotent(t *testing.T) {
	c, err := New(
		"tcp://127.0.0.1:6666",
		"tcp://127.0.0.1:7777",
		"test",
	)
	require.NoError(t, err)

	// Stop without Start should be safe.
	c.Stop()
	c.Stop()
}

func TestSendNotStarted(t *testing.T) {
	c, err := New(
		"tcp://127.0.0.1:6666",
		"tcp://127.0.0.1:7777",
		"test",
	)
	require.NoError(t, err)

	err = c.Send(wrp.Message{})
	assert.ErrorIs(t, err, ErrNotStarted)
}

func TestAddHandler(t *testing.T) {
	c, err := New(
		"tcp://127.0.0.1:6666",
		"tcp://127.0.0.1:7777",
		"test",
	)
	require.NoError(t, err)

	c.AddHandler(noopHandler{})
	assert.Len(t, c.handlers, 1)

	c.AddHandler(noopHandler{})
	assert.Len(t, c.handlers, 2)
}

func TestAddListeners(t *testing.T) {
	c, err := New(
		"tcp://127.0.0.1:6666",
		"tcp://127.0.0.1:7777",
		"test",
	)
	require.NoError(t, err)

	cancel1 := c.AddRegisteredListener(RegisteredListenerFunc(func(Registered) {}))
	assert.NotNil(t, cancel1)
	cancel1()

	cancel2 := c.AddKeepaliveListener(KeepaliveListenerFunc(func(Keepalive) {}))
	assert.NotNil(t, cancel2)
	cancel2()

	cancel3 := c.AddMessageListener(MsgListenerFunc(func(wrp.Message) {}))
	assert.NotNil(t, cancel3)
	cancel3()

	cancel4 := c.AddErrorListener(ErrorListenerFunc(func(ErrorEvent) {}))
	assert.NotNil(t, cancel4)
	cancel4()
}
