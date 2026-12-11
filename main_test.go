package main

import (
	"encoding/json"
	"testing"
)

func TestValidateEventAcceptsVersionOne(t *testing.T) {
	input := []byte(`{"id":"evt-1","ticket_id":"ticket-1","sequence":1,"schema_version":1,"type":"ticket.status_changed","status":"open"}`)
	event, err := validateEvent(input)
	if err != nil {
		t.Fatal(err)
	}
	if event.ID != "evt-1" || event.TicketID != "ticket-1" {
		t.Fatalf("event=%+v", event)
	}
}

func TestValidateEventRejectsUnknownSchemaAndMissingFields(t *testing.T) {
	for name, raw := range map[string]string{
		"unknown schema": `{"id":"evt-1","ticket_id":"t-1","sequence":1,"schema_version":2,"type":"change","status":"open"}`,
		"missing ticket": `{"id":"evt-1","sequence":1,"schema_version":1,"type":"change","status":"open"}`,
		"invalid json":   `{"id":`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := validateEvent([]byte(raw)); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestEventKeyAndPayloadAreSeparate(t *testing.T) {
	event, err := newEvent("ticket-42", 3, "resolved")
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := validateEvent(body)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.TicketID != "ticket-42" || decoded.Sequence != 3 || decoded.Status != "resolved" {
		t.Fatalf("decoded=%+v", decoded)
	}
}
