// Command interop-outbox is the Go side of the cross-SDK outbox interop harness (interop/outbox/run.py). Test tooling only.
//
//	write    --scope S --contract C --text T   enqueue one event row (prints "WROTE <message-id>")
//	dispatch --scope S                          dispatch committed rows of the scope until SIGTERM/SIGINT (prints "READY")
//
// Environment: POLYTRANSIT_POSTGRES_URL; POLYTRANSIT_TRANSPORT = rabbitmq | azure | aws;
// rabbitmq: POLYTRANSIT_AMQP_URL; azure: POLYTRANSIT_ASB_CONNECTION_STRING;
// aws: AWS_REGION, default credential chain, POLYTRANSIT_AWS_NAME_PREFIX (default "ptsmoke-"),
// POLYTRANSIT_AWS_ENDPOINT_URL or AWS_ENDPOINT_URL (optional, LocalStack).
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
	"github.com/tomlazelle/PolyTransitProject/go/awssnssqs"
	"github.com/tomlazelle/PolyTransitProject/go/azureservicebus"
)

const app = "interop-outbox-go"

func main() {
	if len(os.Args) < 2 {
		fail(errors.New("usage: interop-outbox write|dispatch [flags]"))
	}
	var err error
	switch os.Args[1] {
	case "write":
		err = write(os.Args[2:])
	case "dispatch":
		err = dispatch(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q (write, dispatch)", os.Args[1])
	}
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

func openDB() (*sql.DB, error) {
	url := os.Getenv("POLYTRANSIT_POSTGRES_URL")
	if url == "" {
		return nil, errors.New("POLYTRANSIT_POSTGRES_URL is not set")
	}
	return sql.Open("pgx", url)
}

func write(args []string) error {
	fs := flag.NewFlagSet("write", flag.ExitOnError)
	scope := fs.String("scope", "", "outbox scope")
	contract := fs.String("contract", "", "event contract name")
	text := fs.String("text", "", "payload text")
	_ = fs.Parse(args)
	if *scope == "" || *contract == "" {
		return errors.New("--scope and --contract are required")
	}
	ctx := context.Background()
	db, err := openDB()
	if err != nil {
		return err
	}
	defer db.Close()
	store, err := polytransit.NewPostgresOutboxStore(*scope, db)
	if err != nil {
		return err
	}
	if err := store.CreateSchema(ctx); err != nil {
		return err
	}
	id, err := polytransit.NewContractIdentity(*contract, "1.0")
	if err != nil {
		return err
	}
	msg, err := prepare(id, *text)
	if err != nil {
		return err
	}
	writer, err := polytransit.NewOutboxWriter(*scope, nil)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := writer.Enqueue(ctx, polytransit.SQLTx(tx), msg); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	fmt.Println("WROTE " + msg.MessageID())
	return nil
}

// prepare builds the message Messaging.PrepareEvent would (same envelope and headers) without a registry or validation.
func prepare(id polytransit.ContractIdentity, text string) (polytransit.OutboundMessage, error) {
	messageID, correlation := uuid.NewString(), uuid.NewString()
	payload, err := json.Marshal(map[string]string{"text": text, "writer": "go"})
	if err != nil {
		return polytransit.OutboundMessage{}, err
	}
	env, err := json.Marshal(map[string]any{
		"messageId": messageID, "messageType": id.Name, "contractVersion": id.Version,
		"timestamp": time.Now().UTC().Format(time.RFC3339Nano), "source": app,
		"correlationId": correlation, "causationId": nil, "payload": json.RawMessage(payload),
	})
	if err != nil {
		return polytransit.OutboundMessage{}, err
	}
	return polytransit.OutboundMessage{
		Contract: id,
		Body:     env,
		Headers: map[string]string{
			polytransit.HeaderMessageID: messageID, "x-message-type": id.Name, "x-contract-version": id.Version,
			"x-messaging-protocol-version": polytransit.ProtocolVersion, "x-source": app, polytransit.HeaderCorrelationID: correlation,
		},
	}, nil
}

func newTransport(log *slog.Logger) (polytransit.Transport, error) {
	kind := os.Getenv("POLYTRANSIT_TRANSPORT")
	if kind == "" {
		kind = "rabbitmq"
	}
	switch kind {
	case "rabbitmq":
		url := os.Getenv("POLYTRANSIT_AMQP_URL")
		if url == "" {
			url = "amqp://guest:guest@localhost:5672/"
		}
		return polytransit.NewRabbitMQTransport(polytransit.RabbitMQConfig{ApplicationName: app, URL: url, Logger: log})
	case "azure":
		cs := os.Getenv("POLYTRANSIT_ASB_CONNECTION_STRING")
		if cs == "" {
			return nil, errors.New("POLYTRANSIT_ASB_CONNECTION_STRING is not set")
		}
		return azureservicebus.New(app, azureservicebus.Options{ConnectionString: cs, ProvisioningMode: polytransit.CreateIfMissing, Logger: log})
	case "aws":
		prefix, ok := os.LookupEnv("POLYTRANSIT_AWS_NAME_PREFIX")
		if !ok {
			prefix = "ptsmoke-"
		}
		endpoint := os.Getenv("POLYTRANSIT_AWS_ENDPOINT_URL")
		if endpoint == "" {
			endpoint = os.Getenv("AWS_ENDPOINT_URL")
		}
		return awssnssqs.New(app, awssnssqs.Options{
			Region: os.Getenv("AWS_REGION"), ServiceURL: endpoint, NamePrefix: prefix, NoPrefix: prefix == "",
			ProvisioningMode: polytransit.CreateIfMissing, Logger: log,
		})
	default:
		return nil, fmt.Errorf("POLYTRANSIT_TRANSPORT must be rabbitmq, azure or aws (got %q)", kind)
	}
}

func dispatch(args []string) error {
	fs := flag.NewFlagSet("dispatch", flag.ExitOnError)
	scope := fs.String("scope", "", "outbox scope")
	_ = fs.Parse(args)
	if *scope == "" {
		return errors.New("--scope is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	db, err := openDB()
	if err != nil {
		return err
	}
	defer db.Close()
	store, err := polytransit.NewPostgresOutboxStore(*scope, db)
	if err != nil {
		return err
	}
	if err := store.CreateSchema(ctx); err != nil { // idempotent, never destructive
		return err
	}
	transport, err := newTransport(log)
	if err != nil {
		return err
	}
	d, err := polytransit.NewOutboxDispatcher(store, transport, polytransit.OutboxOptions{PollInterval: 200 * time.Millisecond}, log)
	if err != nil {
		return err
	}
	if err := d.Start(ctx); err != nil {
		return err
	}
	fmt.Println("READY")
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return d.Stop(sctx)
}
