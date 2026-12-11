package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	defaultBroker = "localhost:19092"
	defaultTopic  = "ticket-events"
	dlqTopic      = "ticket-events.dlq"
)

type TicketEvent struct {
	ID            string    `json:"id"`
	TicketID      string    `json:"ticket_id"`
	Sequence      int       `json:"sequence"`
	SchemaVersion int       `json:"schema_version"`
	Type          string    `json:"type"`
	Status        string    `json:"status"`
	OccurredAt    time.Time `json:"occurred_at"`
}

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return errors.New("usage: go run . produce|consume|relay [options]")
	}
	ctx := context.Background()
	switch os.Args[1] {
	case "create":
		return runCreate(ctx, os.Args[2:])
	case "produce":
		return runProduce(ctx, os.Args[2:])
	case "consume":
		return runConsume(ctx, os.Args[2:])
	case "relay":
		return runRelay(ctx, os.Args[2:])
	default:
		return fmt.Errorf("unknown command %q", os.Args[1])
	}
}

func runCreate(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("create", flag.ContinueOnError)
	ticket := flags.String("ticket", "ticket-101", "ticket key")
	status := flags.String("status", "open", "ticket status")
	if err := flags.Parse(args); err != nil {
		return err
	}
	db, err := openStore(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	eventID, err := createTicket(ctx, db, *ticket, *status)
	if err != nil {
		return err
	}
	fmt.Printf("ticket=%s event=%s saved with outbox\n", *ticket, eventID)
	return nil
}

func newEvent(ticketID string, sequence int, status string) (TicketEvent, error) {
	if ticketID == "" || sequence < 1 || status == "" {
		return TicketEvent{}, errors.New("ticket, positive sequence and status are required")
	}
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		return TicketEvent{}, err
	}
	return TicketEvent{ID: "evt-" + hex.EncodeToString(random[:]), TicketID: ticketID,
		Sequence: sequence, SchemaVersion: 1, Type: "ticket.status_changed", Status: status,
		OccurredAt: time.Now().UTC()}, nil
}

func encodeEvent(event TicketEvent) ([]byte, error) { return json.Marshal(event) }

func newWriter(topic string) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP(defaultBroker), Topic: topic, Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, AllowAutoTopicCreation: false}
}

func runProduce(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("produce", flag.ContinueOnError)
	ticket := flags.String("ticket", "ticket-101", "ticket key")
	sequence := flags.Int("sequence", 1, "business sequence")
	status := flags.String("status", "open", "ticket status")
	if err := flags.Parse(args); err != nil {
		return err
	}
	event, err := newEvent(*ticket, *sequence, *status)
	if err != nil {
		return err
	}
	body, err := encodeEvent(event)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	writer := newWriter(defaultTopic)
	defer writer.Close()
	if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(event.TicketID), Value: body, Time: event.OccurredAt}); err != nil {
		return err
	}
	fmt.Printf("event=%s ticket=%s sequence=%d\n", event.ID, event.TicketID, event.Sequence)
	return nil
}

func runConsume(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("consume", flag.ContinueOnError)
	group := flags.String("group", "ticket-workers-v1", "consumer group")
	if err := flags.Parse(args); err != nil {
		return err
	}
	return consume(ctx, defaultBroker, defaultTopic, *group)
}

func consume(ctx context.Context, broker, topic, group string) error {
	db, err := openStore(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, Topic: topic,
		GroupID: group, MinBytes: 1, MaxBytes: 10e6, CommitInterval: 0, StartOffset: kafka.FirstOffset})
	defer reader.Close()
	deadLetterWriter := newWriter(dlqTopic)
	defer deadLetterWriter.Close()
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		event, err := validateEvent(message.Value)
		if err != nil {
			dead := DeadLetter{SourceTopic: message.Topic, SourcePartition: message.Partition,
				SourceOffset: message.Offset, Key: string(message.Key), RawValue: message.Value,
				Reason: err.Error(), RejectedAt: time.Now().UTC()}
			body, marshalErr := json.Marshal(dead)
			if marshalErr != nil {
				return marshalErr
			}
			if writeErr := deadLetterWriter.WriteMessages(ctx, kafka.Message{Key: message.Key, Value: body}); writeErr != nil {
				return fmt.Errorf("write DLQ for %s/%d: %w", message.Topic, message.Offset, writeErr)
			}
		} else if err := applyEvent(ctx, db, event); err != nil {
			return fmt.Errorf("apply %s: %w", event.ID, err)
		}
		if err := reader.CommitMessages(ctx, message); err != nil {
			return err
		}
		fmt.Printf("group=%s partition=%d offset=%d\n", group, message.Partition, message.Offset)
	}
}

func runRelay(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("relay", flag.ContinueOnError)
	interval := flags.Duration("interval", time.Second, "poll interval")
	if err := flags.Parse(args); err != nil {
		return err
	}
	db, err := openStore(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	writer := newWriter(defaultTopic)
	defer writer.Close()
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()
	for {
		if err := relayBatch(ctx, db, writer, 50); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func validateEvent(data []byte) (TicketEvent, error) {
	var event TicketEvent
	if err := json.Unmarshal(data, &event); err != nil {
		return TicketEvent{}, fmt.Errorf("decode JSON: %w", err)
	}
	if event.SchemaVersion != 1 {
		return TicketEvent{}, fmt.Errorf("unsupported schema_version %d", event.SchemaVersion)
	}
	if event.ID == "" || event.TicketID == "" || event.Sequence < 1 || event.Type == "" || event.Status == "" {
		return TicketEvent{}, errors.New("id, ticket_id, positive sequence, type and status are required")
	}
	return event, nil
}
