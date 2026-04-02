package ports

import (
	"context"

	"go-kafka/internal/domain"
)

type MessageRepository interface {
	Save(ctx context.Context, msg domain.Message) (domain.Message, error)
}
