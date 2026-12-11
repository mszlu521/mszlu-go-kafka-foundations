package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
)

type DeadLetter struct {
	SourceTopic     string    `json:"source_topic"`
	SourcePartition int       `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
	Key             string    `json:"key"`
	RawValue        []byte    `json:"raw_value"`
	Reason          string    `json:"reason"`
	RejectedAt      time.Time `json:"rejected_at"`
}

func openStore(ctx context.Context) (*sql.DB, error) {
	user, password := os.Getenv("MYSQL_USER"), os.Getenv("MYSQL_PASSWORD")
	if user == "" {
		user = "root"
	}
	port := os.Getenv("MYSQL_PORT")
	if port == "" {
		port = "3306"
	}
	dsn := fmt.Sprintf("%s:%s@tcp(127.0.0.1:%s)/go_kafka_lab?parseTime=true", user, password, port)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("connect to go_kafka_lab: %w", err)
	}
	return db, nil
}

func applyEvent(ctx context.Context, db *sql.DB, event TicketEvent) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO ticket_event_inbox(event_id,ticket_id,event_type) VALUES(?,?,?) ON DUPLICATE KEY UPDATE event_id=event_id`, event.ID, event.TicketID, event.Type)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 0 {
		return tx.Commit()
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO ticket_projection(ticket_id,last_sequence,last_event_id,status) VALUES (?,?,?,?)
		ON DUPLICATE KEY UPDATE
		last_event_id=IF(VALUES(last_sequence)>last_sequence,VALUES(last_event_id),last_event_id),
		status=IF(VALUES(last_sequence)>last_sequence,VALUES(status),status),
		last_sequence=GREATEST(last_sequence,VALUES(last_sequence))`, event.TicketID, event.Sequence, event.ID, event.Status)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func createTicket(ctx context.Context, db *sql.DB, ticketID, status string) (string, error) {
	event, err := newEvent(ticketID, 1, status)
	if err != nil {
		return "", err
	}
	payload, err := encodeEvent(event)
	if err != nil {
		return "", err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO ticket_business(ticket_id,status) VALUES(?,?)`, event.TicketID, event.Status); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO event_outbox(event_id,aggregate_id,event_type,schema_version,payload) VALUES(?,?,?,?,?)`, event.ID, event.TicketID, event.Type, event.SchemaVersion, payload); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return event.ID, nil
}

type outboxRecord struct {
	ID, AggregateID, EventType string
	Payload                    []byte
}

func relayBatch(ctx context.Context, db *sql.DB, writer *kafka.Writer, limit int) error {
	rows, err := db.QueryContext(ctx, `SELECT event_id,aggregate_id,event_type,payload FROM event_outbox WHERE published_at IS NULL ORDER BY created_at,event_id LIMIT ?`, limit)
	if err != nil {
		return err
	}
	var batch []outboxRecord
	for rows.Next() {
		var item outboxRecord
		if err := rows.Scan(&item.ID, &item.AggregateID, &item.EventType, &item.Payload); err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, item := range batch {
		if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(item.AggregateID), Value: item.Payload}); err != nil {
			return err
		}
		result, err := db.ExecContext(ctx, `UPDATE event_outbox SET published_at=NOW(6) WHERE event_id=? AND published_at IS NULL`, item.ID)
		if err != nil {
			return err
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if changed != 1 {
			return fmt.Errorf("outbox %s was not marked published", item.ID)
		}
	}
	return nil
}
