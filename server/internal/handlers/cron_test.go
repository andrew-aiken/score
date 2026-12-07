package handlers_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/andrew-aiken/score/internal/handlers"
	"github.com/andrew-aiken/score/internal/nats"

	"github.com/go-co-op/gocron/v2"
)

func TestStartScoringCron(t *testing.T) {
	cronHandler, closedHandler := setupCronHandlers(t)

	tests := []testObj{
		{
			Name: "StartCron",
			Request: request{
				Method: "PUT",
			},
			Handler:          cronHandler,
			ExpectedCode:     http.StatusOK,
			MessageSubstring: "Started Scoring CronJob",
		},
		{
			Name: "PersistFailure",
			Request: request{
				Method: "PUT",
			},
			Handler:          closedHandler,
			ExpectedCode:     http.StatusInternalServerError,
			MessageSubstring: "Failed to persist scoring state",
		},
	}

	runCronTests(t, tests, func(h handlers.Handler) http.HandlerFunc { return h.StartScoringCron })

	enabled, err := nats.GetScoringEnabled(cronHandler.NatsKVClient)
	if err != nil {
		t.Fatalf("Failed to read scoring state: %v", err)
	}
	if !enabled {
		t.Error("Scoring state was not persisted as enabled")
	}
}

func TestStopScoringCron(t *testing.T) {
	cronHandler, closedHandler := setupCronHandlers(t)

	if err := nats.PutScoringEnabled(cronHandler.NatsKVClient, true); err != nil {
		t.Fatalf("Failed to seed scoring state: %v", err)
	}

	tests := []testObj{
		{
			Name: "StopCron",
			Request: request{
				Method: "PUT",
			},
			Handler:          cronHandler,
			ExpectedCode:     http.StatusOK,
			MessageSubstring: "Stopped Scoring CronJob",
		},
		{
			Name: "PersistFailure",
			Request: request{
				Method: "PUT",
			},
			Handler:          closedHandler,
			ExpectedCode:     http.StatusInternalServerError,
			MessageSubstring: "Failed to persist scoring state",
		},
	}

	runCronTests(t, tests, func(h handlers.Handler) http.HandlerFunc { return h.StopScoringCron })

	enabled, err := nats.GetScoringEnabled(cronHandler.NatsKVClient)
	if err != nil {
		t.Fatalf("Failed to read scoring state: %v", err)
	}
	if enabled {
		t.Error("Scoring state was not persisted as disabled")
	}
}

// setupCronHandlers returns a working handler and one whose NATS connection is already closed
func setupCronHandlers(t *testing.T) (handlers.Handler, handlers.Handler) {
	s, err := gocron.NewScheduler()
	if err != nil {
		t.Fatal(err.Error())
	}
	t.Cleanup(func() {
		err := s.Shutdown()
		if err != nil {
			t.Errorf("Failed to stop cron scheduler: %s", err.Error())
		}
	})

	cronHandler, nc, server := setupNatsHandler(t)
	t.Cleanup(server.Shutdown)
	t.Cleanup(nc.Close)
	cronHandler.CronScheduler = s

	closedHandler, closedNc, closedServer := setupNatsHandler(t)
	t.Cleanup(closedServer.Shutdown)
	closedNc.Close()
	closedHandler.CronScheduler = s

	return cronHandler, closedHandler
}

func runCronTests(t *testing.T, tests []testObj, handlerFunc func(handlers.Handler) http.HandlerFunc) {
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			req, err := http.NewRequest(tt.Request.Method, "/", strings.NewReader(tt.Body))
			if err != nil {
				t.Fatal(err)
			}

			for k, v := range tt.Headers {
				req.Header.Set(k, v)
			}

			rr := httptest.NewRecorder()
			handler := handlerFunc(tt.Handler)

			handler.ServeHTTP(rr, req)

			if status := rr.Code; status != tt.ExpectedCode {
				t.Errorf("handler returned wrong status code: got %v want %v", status, tt.ExpectedCode)
			}

			if tt.MessageSubstring != "" && !strings.Contains(rr.Body.String(), tt.MessageSubstring) {
				t.Errorf("handler returned unexpected body: got %v want %v", rr.Body.String(), tt.MessageSubstring)
			}
		})
	}
}
