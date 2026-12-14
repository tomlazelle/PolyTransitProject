// Command polytransit-admin inspects and replays failed messages (the ._error and ._invalid queues).
//
//	polytransit-admin [--amqp-url URL] inspect <queue> [--limit N] [--show-payload]
//	polytransit-admin [--amqp-url URL] replay <queue> [--id ID]... [--limit N] [--dry-run]
//
// The broker URL defaults to $POLYTRANSIT_AMQP_URL. <queue> must end in ._error or ._invalid. Exit codes: 0 done, 1 a replay failed, was
// incomplete or cancelled (or the broker could not be used), 2 usage.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

const usage = `polytransit-admin [--amqp-url URL] inspect <queue> [--limit N] [--show-payload]
polytransit-admin [--amqp-url URL] replay <queue> [--id ID]... [--limit N] [--dry-run]
Broker URL defaults to $POLYTRANSIT_AMQP_URL. <queue> must end in ._error or ._invalid.`

type ids []string

func (i *ids) String() string     { return strings.Join(*i, ",") }
func (i *ids) Set(v string) error { *i = append(*i, v); return nil }

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	fs := flag.NewFlagSet("polytransit-admin", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	url := fs.String("amqp-url", os.Getenv("POLYTRANSIT_AMQP_URL"), "RabbitMQ URL")
	limit := fs.Int("limit", 0, "most messages to handle (default 20 for inspect, 10 for replay; at most 1000)")
	dryRun := fs.Bool("dry-run", false, "report what a replay would do")
	show := fs.Bool("show-payload", false, "include payloads and validation text")
	var only ids
	fs.Var(&only, "id", "replay only this message id (repeatable)")
	// Flags may come before or after the command and queue.
	var positional []string
	rest := args
	for {
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fmt.Println(usage)
				return 0
			}
			return 2
		}
		if fs.NArg() == 0 {
			break
		}
		positional = append(positional, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if *url == "" || len(positional) != 2 || (positional[0] != "inspect" && positional[0] != "replay") {
		fmt.Fprintln(os.Stderr, usage)
		return 2
	}
	command, queue := positional[0], positional[1]
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt) // Ctrl+C stops between messages
	defer stop()
	opts := polytransit.AdminOptions{Limit: *limit, ShowPayload: *show, IDs: only, DryRun: *dryRun}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	var ae *polytransit.AdminError
	if command == "inspect" {
		out, err := polytransit.InspectFailed(ctx, *url, queue, opts)
		if err != nil {
			return fail(err, errors.As(err, &ae))
		}
		_ = enc.Encode(out)
		return 0
	}
	report, err := polytransit.ReplayFailed(ctx, *url, queue, opts)
	if report != nil {
		_ = enc.Encode(report)
	}
	if err != nil {
		return fail(err, errors.As(err, &ae))
	}
	if !report.OK() {
		return 1
	}
	return 0
}

func fail(err error, usageError bool) int {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	if usageError {
		return 2
	}
	return 1
}
