// SPDX-FileCopyrightText: 2024 Comcast Cable Communications Management, LLC
// SPDX-FileCopyrightText: 2026 Weston Schmidt <weston_schmidt@alumni.purdue.edu>
// SPDX-License-Identifier: Apache-2.0

package libpdgo

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xmidt-org/wrp-go/v5"
)

type noopHandler struct{}

func (noopHandler) ProcessWRP(context.Context, wrp.Message) error { return nil }

func TestReceiveTimeout(t *testing.T) {
	c := &Client{}
	err := ReceiveTimeout(5 * time.Second).apply(c)
	require.NoError(t, err)
	assert.Equal(t, 5*time.Second, c.recvTimeout)
}

func TestSendTimeout(t *testing.T) {
	c := &Client{}
	err := SendTimeout(3 * time.Second).apply(c)
	require.NoError(t, err)
	assert.Equal(t, 3*time.Second, c.sendTimeout)
}

func TestNowFunc(t *testing.T) {
	fixed := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	c := &Client{}
	err := NowFunc(func() time.Time { return fixed }).apply(c)
	require.NoError(t, err)
	assert.Equal(t, fixed, c.nowFunc())
}

func TestValidateAdapterURL(t *testing.T) {
	c := &Client{}
	err := validateAdapterURL().apply(c)
	assert.ErrorIs(t, err, ErrInvalidInput)

	c.adapterURL = "tcp://127.0.0.1:6666"
	err = validateAdapterURL().apply(c)
	assert.NoError(t, err)
}

func TestValidateListenURL(t *testing.T) {
	c := &Client{}
	err := validateListenURL().apply(c)
	assert.ErrorIs(t, err, ErrInvalidInput)

	c.listenURL = "tcp://127.0.0.1:7777"
	err = validateListenURL().apply(c)
	assert.NoError(t, err)
}

func TestValidateServiceName(t *testing.T) {
	c := &Client{}
	err := validateServiceName().apply(c)
	assert.ErrorIs(t, err, ErrInvalidInput)

	c.serviceName = "test"
	err = validateServiceName().apply(c)
	assert.NoError(t, err)
}

func TestHandler(t *testing.T) {
	c := &Client{}
	err := Handler(noopHandler{}).apply(c)
	require.NoError(t, err)
	assert.Len(t, c.handlers, 1)

	// nil handler is ignored.
	err = Handler(nil).apply(c)
	require.NoError(t, err)
	assert.Len(t, c.handlers, 1)
}

func TestNewValidation(t *testing.T) {
	tests := []struct {
		name        string
		adapterURL  string
		listenURL   string
		serviceName string
		expectErr   bool
	}{
		{
			name:      "missing adapter URL",
			expectErr: true,
		},
		{
			name:       "missing listen URL",
			adapterURL: "tcp://127.0.0.1:6666",
			expectErr:  true,
		},
		{
			name:       "missing service name",
			adapterURL: "tcp://127.0.0.1:6666",
			listenURL:  "tcp://127.0.0.1:7777",
			expectErr:  true,
		},
		{
			name:        "all valid",
			adapterURL:  "tcp://127.0.0.1:6666",
			listenURL:   "tcp://127.0.0.1:7777",
			serviceName: "test",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(tc.adapterURL, tc.listenURL, tc.serviceName)
			if tc.expectErr {
				assert.Error(t, err)
				assert.Nil(t, c)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, c)
			}
		})
	}
}
