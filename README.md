<!--
SPDX-FileCopyrightText: 2026 Weston Schmidt <weston_schmidt@alumni.purdue.edu>
SPDX-License-Identifier: Apache-2.0
-->

# libpdgo

A Go client library for connecting to a [libparodus](https://github.com/xmidt-org/libparodus) adapter. It communicates over [nanomsg](https://nanomsg.org/) (mangos) using the [WRP](https://github.com/xmidt-org/wrp-go) message protocol and implements `wrp.Processor`, allowing it to be used directly in the [xmidt-agent](https://github.com/xmidt-org/xmidt-agent) message pipeline.

## Overview

libpdgo manages the full lifecycle of a libparodus client connection:

1. Creates a PULL socket to receive messages from the adapter.
2. Creates a PUSH socket to send messages to the adapter.
3. Sends a service registration message and blocks until the adapter confirms.
4. Runs a background receive loop that dispatches incoming messages to handlers and event listeners.

All public methods are safe for concurrent use.

## Installation

```bash
go get github.com/xmidt-org/libpdgo
```

## Usage

### Basic Client

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/xmidt-org/libpdgo"
    "github.com/xmidt-org/wrp-go/v5"
)

type myHandler struct{}

func (h *myHandler) ProcessWRP(_ context.Context, msg wrp.Message) error {
    fmt.Printf("received: src=%s dst=%s\n", msg.Source, msg.Destination)
    return nil
}

func main() {
    client, err := libpdgo.New(
        "tcp://127.0.0.1:6666", // adapter URL
        "tcp://127.0.0.1:7777", // listen URL
        "my-service",           // service name
        libpdgo.Handler(&myHandler{}),
    )
    if err != nil {
        log.Fatal(err)
    }

    ctx := context.Background()
    if err := client.Start(ctx); err != nil {
        log.Fatal(err)
    }
    defer client.Stop()

    // Send a message to the adapter.
    err = client.Send(wrp.Message{
        Type:        wrp.SimpleEventMessageType,
        Source:      "mac:112233445566/my-service",
        Destination: "event:device-status/online",
    })
    if err != nil {
        log.Fatal(err)
    }
}
```

### Handlers

Handlers implement `wrp.Processor` and are called for each WRP message received from the adapter (excluding protocol messages like registration and keepalive).

Handlers can be added at construction time via options, or at any time via `AddHandler`:

```go
// Via option at construction.
client, err := libpdgo.New(adapterURL, listenURL, serviceName,
    libpdgo.Handler(handlerA),
    libpdgo.Handler(handlerB),
)

// Or dynamically at any time.
client.AddHandler(handlerC)
```

Multiple handlers are called in order. It is valid to create a client with no handlers.

### Event Listeners

Register listeners to observe protocol-level events. Each returns a `CancelFunc` to unregister.

```go
// Registration confirmed by the adapter.
cancel := client.AddRegisteredListener(libpdgo.RegisteredListenerFunc(func(r libpdgo.Registered) {
    fmt.Printf("registered: status=%d\n", r.Status)
}))
defer cancel()

// Periodic keepalive from the adapter.
client.AddKeepaliveListener(libpdgo.KeepaliveListenerFunc(func(k libpdgo.Keepalive) {
    fmt.Printf("keepalive at %s\n", k.At)
}))

// Incoming WRP messages (in addition to handlers).
client.AddMessageListener(libpdgo.MsgListenerFunc(func(m wrp.Message) {
    fmt.Printf("message: %s -> %s\n", m.Source, m.Destination)
}))

// Connection or protocol errors.
client.AddErrorListener(libpdgo.ErrorListenerFunc(func(e libpdgo.ErrorEvent) {
    fmt.Printf("error: %v\n", e.Err)
}))
```

### Options

| Option | Default | Description |
|---|---|---|
| `Handler(wrp.Processor)` | none | Adds a message handler. May be specified multiple times. |
| `ReceiveTimeout(time.Duration)` | `1s` | Receive deadline on the PULL socket. |
| `SendTimeout(time.Duration)` | `1s` | Send deadline on the PUSH socket. |
| `NowFunc(func() time.Time)` | `time.Now` | Clock function, useful for testing. |

### Using as a wrp.Processor

`Client` implements `wrp.Processor`, so it can be plugged directly into any pipeline that accepts one:

```go
var processor wrp.Processor = client
err := processor.ProcessWRP(ctx, msg) // delegates to client.Send
```

## CLI Tool

A small CLI is included for manual testing:

```bash
go run ./cmd/libpdgo --service-name my-service listen
go run ./cmd/libpdgo --service-name my-service send --source mac:112233445566/my-service --destination event:test
```

Run with `--help` for all flags.

## Development

### Prerequisites

- Go 1.24 or higher

### Running Tests

```bash
go test ./...
```

The test suite includes end-to-end tests that start a local test adapter and exercise the full registration, keepalive, send, and receive paths.

## License

[Apache 2.0](LICENSE)
