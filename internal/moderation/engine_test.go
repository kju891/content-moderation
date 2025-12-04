package moderation

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"content/internal/kafka"
	"content/internal/repository"
)

type mockProducer struct {
	mu   sync.Mutex
	recs [][]byte
}

func (m *mockProducer) Produce(ctx context.Context, key, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recs = append(m.recs, value)
	return nil
}

func (m *mockProducer) Close() {}

func TestModerateText(t *testing.T) {
	if moderateText("hello") != "approved" {
		t.Fatal("expected approved")
	}
	if moderateText("this is spam message") != "rejected" {
		t.Fatal("expected rejected")
	}
}

func TestEngineProcessesJobs(t *testing.T) {
	repo := repository.NewInMemoryMessageRepo()
	ctx := context.Background()

	id, _ := repo.CreateMessage(ctx, 1, "this is spam")
	mp := &mockProducer{}

	engine := NewModerationEngine(repo, mp, 2, 10)
	engine.Start()
	defer engine.Stop()

	engine.Submit(Job{MessageID: id, Content: "this is spam"})

	time.Sleep(200 * time.Millisecond)

	msg, _ := repo.GetMessage(ctx, id)
	if msg.Status != "rejected" {
		t.Fatalf("expected status rejected, got %s", msg.Status)
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()
	if len(mp.recs) == 0 {
		t.Fatal("expected producer to receive at least one event")
	}
	var evt struct {
		MessageID int    `json:"message_id"`
		Status    string `json:"status"`
	}
	_ = json.Unmarshal(mp.recs[0], &evt)
	if evt.MessageID != id || evt.Status != "rejected" {
		t.Fatal("event has wrong data")
	}

	_ = kafka.Producer(mp) // чтобы убедиться, что интерфейс реализован (компиляторно)
}
