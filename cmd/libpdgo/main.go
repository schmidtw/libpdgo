// SPDX-FileCopyrightText: 2024 Comcast Cable Communications Management, LLC
// SPDX-FileCopyrightText: 2026 Weston Schmidt <weston_schmidt@alumni.purdue.edu>
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/alecthomas/kong"
	"github.com/xmidt-org/libpdgo"
	"github.com/xmidt-org/wrp-go/v5"
)

type CLI struct {
	AdapterURL  string    `help:"Adapter PULL socket URL." default:"tcp://127.0.0.1:6666"`
	ListenURL   string    `help:"Client PULL socket URL." default:"tcp://127.0.0.1:7777"`
	ServiceName string    `help:"Service name to register." required:""`
	Listen      ListenCmd `cmd:"" help:"Connect and log received messages."`
	Send        SendCmd   `cmd:"" help:"Send a WRP message."`
}

type ListenCmd struct{}

func (l *ListenCmd) Run(cli *CLI) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	handler := &printHandler{}

	client, err := libpdgo.New(cli.AdapterURL, cli.ListenURL, cli.ServiceName, libpdgo.Handler(handler))
	if err != nil {
		return fmt.Errorf("creating client: %w", err)
	}

	client.AddRegisteredListener(libpdgo.RegisteredListenerFunc(func(r libpdgo.Registered) {
		fmt.Printf("[registered] status=%d at=%s\n", r.Status, r.At)
	}))

	client.AddKeepaliveListener(libpdgo.KeepaliveListenerFunc(func(k libpdgo.Keepalive) {
		fmt.Printf("[keepalive] at=%s\n", k.At)
	}))

	client.AddErrorListener(libpdgo.ErrorListenerFunc(func(e libpdgo.ErrorEvent) {
		fmt.Printf("[error] err=%v at=%s\n", e.Err, e.At)
	}))

	fmt.Printf("Connecting to adapter at %s, listening on %s as %q...\n",
		cli.AdapterURL, cli.ListenURL, cli.ServiceName)

	if err := client.Start(ctx); err != nil {
		return fmt.Errorf("starting client: %w", err)
	}
	defer client.Stop()

	fmt.Println("Registered. Listening for messages... (Ctrl+C to quit)")
	<-ctx.Done()
	fmt.Println("\nShutting down.")
	return nil
}

type SendCmd struct {
	Source      string `help:"WRP source locator." required:""`
	Destination string `help:"WRP destination locator." required:""`
	Payload     string `help:"Message payload." default:""`
}

func (s *SendCmd) Run(cli *CLI) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	handler := &printHandler{}

	client, err := libpdgo.New(cli.AdapterURL, cli.ListenURL, cli.ServiceName, libpdgo.Handler(handler))
	if err != nil {
		return fmt.Errorf("creating client: %w", err)
	}

	if err := client.Start(ctx); err != nil {
		return fmt.Errorf("starting client: %w", err)
	}
	defer client.Stop()

	msg := wrp.Message{
		Type:        wrp.SimpleEventMessageType,
		Source:      s.Source,
		Destination: s.Destination,
		Payload:     []byte(s.Payload),
	}

	if err := client.Send(msg); err != nil {
		return fmt.Errorf("sending message: %w", err)
	}

	fmt.Printf("Sent message: src=%s dst=%s\n", s.Source, s.Destination)
	return nil
}

type printHandler struct{}

func (p *printHandler) ProcessWRP(_ context.Context, msg wrp.Message) error {
	fmt.Printf("[message] type=%s src=%s dst=%s payload=%s\n",
		msg.Type, msg.Source, msg.Destination, string(msg.Payload))
	return nil
}

func main() {
	var cli CLI
	kctx := kong.Parse(&cli,
		kong.Name("libpdgo"),
		kong.Description("A CLI client for the libparodus adapter."),
	)
	err := kctx.Run(&cli)
	kctx.FatalIfErrorf(err)
}
