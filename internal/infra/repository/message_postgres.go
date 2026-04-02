package repository

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"go-kafka/internal/domain"
	"go-kafka/internal/ports"
)

type MessagePostgres struct {
	pool *pgxpool.Pool
}

var _ ports.MessageRepository = (*MessagePostgres)(nil)

func NewMessagePostgres(pool *pgxpool.Pool) *MessagePostgres {
	return &MessagePostgres{pool: pool}
}

func (r *MessagePostgres) Save(ctx context.Context, msg domain.Message) (domain.Message, error) {
	row := r.pool.QueryRow(ctx,
		`INSERT INTO messages (content, created_at) VALUES ($1, $2)
		 RETURNING id, created_at`,
		msg.Content, msg.CreatedAt,
	)
	if err := row.Scan(&msg.ID, &msg.CreatedAt); err != nil {
		return domain.Message{}, err
	}
	return msg, nil
}
