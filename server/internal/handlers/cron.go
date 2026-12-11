package handlers

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/andrew-aiken/score/internal/nats"

	"github.com/go-co-op/gocron/v2"
)

// StartScoringCron handles starting the scoring cronjob
func (h *Handler) StartScoringCron(w http.ResponseWriter, r *http.Request) {
	if err := nats.PutScoringEnabled(h.NatsKVClient, true); err != nil {
		slog.Error("Failed to persist scoring state", "error", err.Error())
		w.WriteHeader(http.StatusInternalServerError)
		encodeJson(w, map[string]string{"error": "Failed to persist scoring state"})
		return
	}

	h.CronScheduler.Start()

	slog.Info("Starting check cron")

	encodeJson(w, "Started Scoring CronJob")
}

// StopScoringCron handles stopping the scoring cronjob
func (h *Handler) StopScoringCron(w http.ResponseWriter, r *http.Request) {
	// Stop before persisting so a failed stop never leaves scoring running while saved as disabled
	err := h.CronScheduler.StopJobs()

	// The scheduler is stopped even when an in-flight trigger misses the stop timeout
	if errors.Is(err, gocron.ErrStopJobsTimedOut) || errors.Is(err, gocron.ErrStopExecutorTimedOut) {
		slog.Warn("Scoring cronjob stopped but a running check trigger did not finish in time", "error", err.Error())
	} else if err != nil {
		slog.Error("Failed to stop check cronjob", "error", err.Error())
		w.WriteHeader(http.StatusInternalServerError)
		encodeJson(w, map[string]string{"error": "Failed to stop scoring cronjob"})
		return
	}

	if err := nats.PutScoringEnabled(h.NatsKVClient, false); err != nil {
		// Resume scoring so the running state matches the still-enabled persisted state
		h.CronScheduler.Start()
		slog.Error("Failed to persist scoring state, scoring resumed", "error", err.Error())
		w.WriteHeader(http.StatusInternalServerError)
		encodeJson(w, map[string]string{"error": "Failed to persist scoring state"})
		return
	}

	slog.Info("Stopping check cron")

	encodeJson(w, "Stopped Scoring CronJob")
}
