package usecase

import (
	"context"
	"strings"
	"time"

	"go-kafka/internal/domain"
	"go-kafka/internal/ports"
)

type SaveMessage struct {
	repo ports.MessageRepository
}

func NewSaveMessage(repo ports.MessageRepository) SaveMessage {
	return SaveMessage{repo: repo}
}

func (uc SaveMessage) Execute(ctx context.Context, content string) (domain.Message, error) {
	content = strings.TrimSpace(content)
	if content == "" {
		return domain.Message{}, domain.ErrInvalidMessage
	}

	msg := domain.Message{
		Content:   content,
		CreatedAt: time.Now().UTC(),
	}

	return uc.repo.Save(ctx, msg)
}
