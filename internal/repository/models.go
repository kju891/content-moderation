package repository

import "time"

type User struct {
	ID           int
	Email        string
	PasswordHash string
	CreatedAt    time.Time
}

type Message struct {
	ID        int
	UserID    int
	Content   string
	Status    string
	CreatedAt time.Time
	UpdatedAt time.Time
}
