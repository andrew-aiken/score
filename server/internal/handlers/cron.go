package handlers

import (
	"log/slog"
	"net/http"

	"github.com/andrew-aiken/score/internal/nats"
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
	if err := nats.PutScoringEnabled(h.NatsKVClient, false); err != nil {
		slog.Error("Failed to persist scoring state", "error", err.Error())
		w.WriteHeader(http.StatusInternalServerError)
		encodeJson(w, map[string]string{"error": "Failed to persist scoring state"})
		return
	}

	err := h.CronScheduler.StopJobs()

	if err != nil {
		slog.Error("Failed to stop check cronjob", "error", err.Error())
		w.WriteHeader(http.StatusInternalServerError)
		encodeJson(w, map[string]string{"error": "Failed to stop scoring cronjob"})
		return
	}

	slog.Info("Stopping check cron")

	encodeJson(w, "Stopped Scoring CronJob") // TODO: switch to json encoding
}
