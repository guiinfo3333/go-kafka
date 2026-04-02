package app

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"go-kafka/internal/config"
	"go-kafka/internal/infra/db"
	"go-kafka/internal/infra/kafka"
	"go-kafka/internal/infra/repository"
	"go-kafka/internal/usecase"
)

type Application struct {
	logger *log.Logger

	pg       *db.Postgres
	consumer *kafka.Consumer

	saveMessage usecase.SaveMessage
}

type payloadV1 struct {
	Content string `json:"content"`
}

func New(cfg config.Config, logger *log.Logger) (*Application, error) {
	if logger == nil {
		return nil, errors.New("logger is nil")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pg, err := db.NewPostgres(ctx, cfg.DB)
	if err != nil {
		return nil, err
	}

	repo := repository.NewMessagePostgres(pg.Pool)
	saveUC := usecase.NewSaveMessage(repo)

	consumer := kafka.NewConsumer(cfg.Kafka)

	return &Application{
		logger:      logger,
		pg:          pg,
		consumer:    consumer,
		saveMessage: saveUC,
	}, nil
}

func (a *Application) Close() {
	if a == nil {
		return
	}
	if a.consumer != nil {
		_ = a.consumer.Close()
	}
	if a.pg != nil {
		a.pg.Close()
	}
}

func (a *Application) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		msg, err := a.consumer.Fetch(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			a.logger.Printf("kafka fetch error: %v", err)
			continue
		}

		content, err := decodeContent(msg)
		if err != nil {
			a.logger.Printf("invalid message (offset=%d): %v", msg.Offset, err)
			// Commit invalid messages to avoid poison-pill loops.
			_ = a.consumer.Commit(ctx, msg)
			continue
		}

		saved, err := a.saveMessage.Execute(ctx, content)
		if err != nil {
			a.logger.Printf("db save error (offset=%d): %v", msg.Offset, err)
			// Do NOT commit; message will be retried.
			continue
		}

		if err := a.consumer.Commit(ctx, msg); err != nil {
			a.logger.Printf("kafka commit error (offset=%d): %v", msg.Offset, err)
			continue
		}

		a.logger.Printf("saved message id=%d offset=%d", saved.ID, msg.Offset)
	}
}

func decodeContent(msg kafkago.Message) (string, error) {
	b := msg.Value
	if len(b) == 0 {
		return "", errors.New("empty payload")
	}

	// Accept either raw string or JSON {"content":"..."}
	if b[0] == '{' {
		var p payloadV1
		if err := json.Unmarshal(b, &p); err != nil {
			return "", err
		}
		return p.Content, nil
	}

	return string(b), nil
}
