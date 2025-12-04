package repository

import (
	"context"
	"database/sql"
	"errors"
)

var ErrNotFound = errors.New("not found")

type PostgresRepo struct {
	DB *sql.DB
}

func NewPostgresRepo(db *sql.DB) *PostgresRepo {
	return &PostgresRepo{DB: db}
}

func (r *PostgresRepo) CreateUser(ctx context.Context, email, passwordHash string) (int, error) {
	var id int
	err := r.DB.QueryRowContext(ctx,
		"INSERT INTO users (email, password_hash) VALUES ($1, $2) RETURNING id",
		email, passwordHash,
	).Scan(&id)
	return id, err
}

func (r *PostgresRepo) GetUserByEmail(ctx context.Context, email string) (*User, error) {
	var u User
	err := r.DB.QueryRowContext(ctx,
		"SELECT id, email, password_hash, created_at FROM users WHERE email=$1",
		email,
	).Scan(&u.ID, &u.Email, &u.PasswordHash, &u.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	return &u, err
}

func (r *PostgresRepo) CreateMessage(ctx context.Context, userID int, content string) (int, error) {
	var id int
	err := r.DB.QueryRowContext(ctx,
		"INSERT INTO messages (user_id, content) VALUES ($1, $2) RETURNING id",
		userID, content,
	).Scan(&id)
	return id, err
}

func (r *PostgresRepo) GetMessage(ctx context.Context, id int) (*Message, error) {
	var m Message
	err := r.DB.QueryRowContext(ctx,
		"SELECT id, user_id, content, status, created_at, updated_at FROM messages WHERE id=$1",
		id,
	).Scan(&m.ID, &m.UserID, &m.Content, &m.Status, &m.CreatedAt, &m.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	return &m, err
}

func (r *PostgresRepo) UpdateMessageStatus(ctx context.Context, id int, status string) error {
	res, err := r.DB.ExecContext(ctx,
		"UPDATE messages SET status=$1, updated_at=now() WHERE id=$2",
		status, id,
	)
	if err != nil {
		return err
	}
	aff, _ := res.RowsAffected()
	if aff == 0 {
		return ErrNotFound
	}
	return nil
}
