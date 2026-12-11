package handlers_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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

func TestStopScoringCron_PersistFailureResumesScoring(t *testing.T) {
	s, err := gocron.NewScheduler()
	if err != nil {
		t.Fatal(err.Error())
	}
	t.Cleanup(func() {
		if err := s.Shutdown(); err != nil {
			t.Errorf("Failed to stop cron scheduler: %s", err.Error())
		}
	})

	var runs atomic.Int64
	if _, err := s.NewJob(gocron.DurationJob(10*time.Millisecond), gocron.NewTask(func() { runs.Add(1) })); err != nil {
		t.Fatal(err.Error())
	}
	s.Start()

	closedHandler, closedNc, closedServer := setupNatsHandler(t)
	t.Cleanup(closedServer.Shutdown)
	closedNc.Close()
	closedHandler.CronScheduler = s

	rr := httptest.NewRecorder()
	closedHandler.StopScoringCron(rr, httptest.NewRequest(http.MethodPut, "/", nil))
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected %d when the state can't be persisted, got %d", http.StatusInternalServerError, rr.Code)
	}

	// The persisted state is still enabled, so the scheduler must be running again
	before := runs.Load()
	time.Sleep(100 * time.Millisecond)
	if runs.Load() == before {
		t.Error("expected scoring to resume after failing to persist the disabled state")
	}
}

func TestStopScoringCron_InFlightTriggerTimeout(t *testing.T) {
	s, err := gocron.NewScheduler(gocron.WithStopTimeout(50 * time.Millisecond))
	if err != nil {
		t.Fatal(err.Error())
	}

	// A trigger that outlives the stop timeout makes StopJobs return ErrStopExecutorTimedOut
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	if _, err := s.NewJob(gocron.DurationJob(time.Hour), gocron.NewTask(func() {
		started <- struct{}{}
		<-release
	}), gocron.WithStartAt(gocron.WithStartImmediately())); err != nil {
		t.Fatal(err.Error())
	}
	t.Cleanup(func() {
		close(release)
		_ = s.Shutdown()
	})
	s.Start()
	<-started

	cronHandler, nc, server := setupNatsHandler(t)
	t.Cleanup(server.Shutdown)
	t.Cleanup(nc.Close)
	cronHandler.CronScheduler = s

	if err := nats.PutScoringEnabled(cronHandler.NatsKVClient, true); err != nil {
		t.Fatalf("Failed to seed scoring state: %v", err)
	}

	rr := httptest.NewRecorder()
	cronHandler.StopScoringCron(rr, httptest.NewRequest(http.MethodPut, "/", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected %d since scheduling stopped, got %d: %s", http.StatusOK, rr.Code, rr.Body.String())
	}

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
