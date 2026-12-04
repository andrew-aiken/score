package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/andrew-aiken/score/internal/score"

	"github.com/nats-io/nats.go"
)

const (
	streamName   = "results"
	consumerName = "results-watcher"
	fetchBatch   = 100
	fetchWait    = 5 * time.Second
	// retryDelay is how long NATS waits before redelivering a batch that failed to insert
	retryDelay = 5 * time.Second
	// fetchErrorDelay pauses after an unexpected fetch error so a persistent failure doesn't spin
	fetchErrorDelay = time.Second
)

// Consume binds to the durable "results-watcher" pull consumer on the "results" stream and inserts every message into sqlite database.
// Fetch and insert failures are retried, so it only returns an error if the consumer can't be bound
func Consume(ctx context.Context, js nats.JetStreamContext, db *DB) (err error) {
	sub, err := js.PullSubscribe("", "", nats.Bind(streamName, consumerName))
	if err != nil {
		return err
	}
	defer func() {
		natsUnsubErr := sub.Unsubscribe()
		if err != nil && natsUnsubErr != nil {
			err = natsUnsubErr
		}
	}()

	ensureUnlimitedRedelivery(js)

	for {
		if ctx.Err() != nil {
			return nil
		}

		fetchCtx, cancelFetch := context.WithTimeout(ctx, fetchWait)
		msgs, err := sub.Fetch(fetchBatch, nats.Context(fetchCtx))
		cancelFetch()

		if err != nil {
			if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}

			slog.Error("Failed to fetch results, retrying", "error", err.Error())
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(fetchErrorDelay):
			}
			continue
		}

		insertBatch(ctx, db, msgs)
	}
}

// ensureUnlimitedRedelivery migrates consumers created with a MaxDeliver limit, inserts are idempotent so redelivery is always safe
func ensureUnlimitedRedelivery(js nats.JetStreamContext) {
	info, err := js.ConsumerInfo(streamName, consumerName)
	if err != nil {
		slog.Warn("Unable to read results consumer config", "error", err.Error())
		return
	}
	if info.Config.MaxDeliver == -1 {
		return
	}

	cfg := info.Config
	cfg.MaxDeliver = -1
	if _, err := js.UpdateConsumer(streamName, &cfg); err != nil {
		slog.Warn("Unable to remove the results consumer redelivery limit, results may be dropped after repeated failures", "max_deliver", info.Config.MaxDeliver, "error", err.Error())
		return
	}

	slog.Info("Removed results consumer redelivery limit", "previous_max_deliver", info.Config.MaxDeliver)
}

// insertBatch stores msgs and acks them; if the insert fails they are nak'd so NATS redelivers them later
func insertBatch(ctx context.Context, db *DB, msgs []*nats.Msg) {
	slog.Debug("Inserting batch of records", "length", len(msgs))

	rows := make([]Row, 0, len(msgs))
	toAck := make([]*nats.Msg, 0, len(msgs))

	for _, msg := range msgs {
		var results score.PublishedResults

		// Convert the nats objects into a golang object
		if err := json.Unmarshal(msg.Data, &results); err != nil {
			slog.Error("Failed to unmarshal published results, dropping message", "subject", msg.Subject, "error", err.Error())
			if termErr := msg.Term(); termErr != nil {
				slog.Error("Failed to terminate, unable to parse message", "subject", msg.Subject, "error", termErr.Error())
			}
			continue
		}

		meta, err := msg.Metadata()
		if err != nil {
			slog.Error("Failed to read message metadata, dropping message", "subject", msg.Subject, "error", err.Error())
			if termErr := msg.Term(); termErr != nil {
				slog.Error("Failed to terminate message with missing metadata", "subject", msg.Subject, "error", termErr.Error())
			}
			continue
		}

		teamID, checkName, err := parseSubject(msg.Subject)
		if err != nil {
			slog.Error("Failed to parse subject, dropping message", "subject", msg.Subject, "error", err.Error())
			if termErr := msg.Term(); termErr != nil {
				slog.Error("Failed to terminate message, unable to parse subject", "subject", msg.Subject, "error", termErr.Error())
			}
			continue
		}

		rows = append(rows, Row{
			StreamSeq: meta.Sequence.Stream,
			Subject:   msg.Subject,
			TeamID:    teamID,
			CheckName: checkName,
			Message:   results.Message,
			Passed:    results.Passed,
			Points:    results.Points,
			Details:   results.Details,
			Timestamp: results.Timestamp,
		})
		toAck = append(toAck, msg)
	}

	if err := db.InsertBatch(ctx, rows); err != nil {
		slog.Error("Failed to insert results batch, will be redelivered", "rows", len(rows), "retry_in", retryDelay, "error", err.Error())
		for _, msg := range toAck {
			if err := msg.NakWithDelay(retryDelay); err != nil {
				slog.Error("Failed to nak message", "subject", msg.Subject, "error", err.Error())
			}
		}
		return
	}

	for _, msg := range toAck {
		if err := msg.Ack(); err != nil {
			slog.Error("Failed to ack message after insert", "subject", msg.Subject, "error", err.Error())
		}
	}
}

// parseSubject extracts the team ID and check name from a subject
func parseSubject(subject string) (teamID uint16, checkName string, err error) {
	parts := strings.Split(subject, ".")
	if len(parts) != 4 {
		return 0, "", fmt.Errorf("expected 4 dot-separated segments, got %d", len(parts))
	}

	id, err := strconv.ParseUint(parts[1], 10, 16)
	if err != nil {
		return 0, "", fmt.Errorf("parse team id: %w", err)
	}

	return uint16(id), parts[2], nil
}
