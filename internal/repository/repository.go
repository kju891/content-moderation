package repository

import (
	"context"
)

type UserRepository interface {
	CreateUser(ctx context.Context, email, passwordHash string) (int, error)
	GetUserByEmail(ctx context.Context, email string) (*User, error)
}

type MessageRepository interface {
	CreateMessage(ctx context.Context, userID int, content string) (int, error)
	GetMessage(ctx context.Context, id int) (*Message, error)
	UpdateMessageStatus(ctx context.Context, id int, status string) error
}

type InMemoryUserRepo struct {
	users map[string]*User
	nextID int
}

func NewInMemoryUserRepo() *InMemoryUserRepo {
	return &InMemoryUserRepo{
		users: make(map[string]*User),
		nextID: 1,
	}
}

func (r *InMemoryUserRepo) CreateUser(ctx context.Context, email, passwordHash string) (int, error) {
	id := r.nextID
	r.nextID++
	u := &User{ID: id, Email: email, PasswordHash: passwordHash}
	r.users[email] = u
	return id, nil
}

func (r *InMemoryUserRepo) GetUserByEmail(ctx context.Context, email string) (*User, error) {
	if u, ok := r.users[email]; ok {
		return u, nil
	}
	return nil, ErrNotFound
}

type InMemoryMessageRepo struct {
	msgs map[int]*Message
	nextID int
}

func NewInMemoryMessageRepo() *InMemoryMessageRepo {
	return &InMemoryMessageRepo{
		msgs: make(map[int]*Message),
		nextID: 1,
	}
}

func (r *InMemoryMessageRepo) CreateMessage(ctx context.Context, userID int, content string) (int, error) {
	id := r.nextID
	r.nextID++
	m := &Message{ID: id, UserID: userID, Content: content, Status: "pending"}
	r.msgs[id] = m
	return id, nil
}

func (r *InMemoryMessageRepo) GetMessage(ctx context.Context, id int) (*Message, error) {
	if m, ok := r.msgs[id]; ok {
		return m, nil
	}
	return nil, ErrNotFound
}

func (r *InMemoryMessageRepo) UpdateMessageStatus(ctx context.Context, id int, status string) error {
	if m, ok := r.msgs[id]; ok {
		m.Status = status
		return nil
	}
	return ErrNotFound
}
