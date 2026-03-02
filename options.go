// SPDX-FileCopyrightText: 2024 Comcast Cable Communications Management, LLC
// SPDX-FileCopyrightText: 2026 Weston Schmidt <weston_schmidt@alumni.purdue.edu>
// SPDX-License-Identifier: Apache-2.0

package libpdgo

import (
	"errors"
	"fmt"
	"time"

	"github.com/xmidt-org/wrp-go/v5"
)

var ErrInvalidInput = errors.New("invalid input")

// Option is the interface implemented by types that can be used to
// configure the Client.
type Option interface {
	apply(*Client) error
}

type optionFunc func(*Client) error

func (f optionFunc) apply(c *Client) error {
	return f(c)
}

var _ Option = optionFunc(nil)

// ReceiveTimeout sets the receive deadline on the PULL socket.
func ReceiveTimeout(d time.Duration) Option {
	return optionFunc(func(c *Client) error {
		c.recvTimeout = d
		return nil
	})
}

// SendTimeout sets the send deadline on the PUSH socket.
func SendTimeout(d time.Duration) Option {
	return optionFunc(func(c *Client) error {
		c.sendTimeout = d
		return nil
	})
}

// NowFunc sets the function used to get the current time. Useful for testing.
func NowFunc(f func() time.Time) Option {
	return optionFunc(func(c *Client) error {
		c.nowFunc = f
		return nil
	})
}

// Handler adds a WRP message handler to the client. Multiple handlers can be
// added and each will be called when a message is received.
func Handler(h wrp.Processor) Option {
	return optionFunc(func(c *Client) error {
		if h != nil {
			c.handlers = append(c.handlers, h)
		}
		return nil
	})
}

// -- Validators (private) -----------------------------------------------------

func validateAdapterURL() Option {
	return optionFunc(func(c *Client) error {
		if c.adapterURL == "" {
			return fmt.Errorf("%w: adapter URL is required", ErrInvalidInput)
		}
		return nil
	})
}

func validateListenURL() Option {
	return optionFunc(func(c *Client) error {
		if c.listenURL == "" {
			return fmt.Errorf("%w: listen URL is required", ErrInvalidInput)
		}
		return nil
	})
}

func validateServiceName() Option {
	return optionFunc(func(c *Client) error {
		if c.serviceName == "" {
			return fmt.Errorf("%w: service name is required", ErrInvalidInput)
		}
		return nil
	})
}
