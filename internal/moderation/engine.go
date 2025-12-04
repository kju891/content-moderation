package moderation

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"sync"
	"time"

	"content/internal/kafka"
	"content/internal/repository"
)

type Job struct {
	MessageID int
	Content   string
}

type Engine interface {
	Submit(job Job)
	Start()
	Stop()
}

type ModerationEngine struct {
	repo     repository.MessageRepository
	producer kafka.Producer

	workers int
	jobs    chan Job
	wg      sync.WaitGroup

	stopOnce sync.Once
	cancel   context.CancelFunc
}

func NewModerationEngine(repo repository.MessageRepository, producer kafka.Producer, workers int, queueSize int) *ModerationEngine {
	return &ModerationEngine{
		repo:     repo,
		producer: producer,
		workers:  workers,
		jobs:     make(chan Job, queueSize),
	}
}

func (e *ModerationEngine) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel
	for i := 0; i < e.workers; i++ {
		e.wg.Add(1)
		go e.worker(ctx, i)
	}
	log.Printf("moderation engine started with %d workers\n", e.workers)
}

func (e *ModerationEngine) Stop() {
	e.stopOnce.Do(func() {
		if e.cancel != nil {
			e.cancel()
		}
		close(e.jobs)
		e.wg.Wait()
		log.Println("moderation engine stopped")
	})
}

func (e *ModerationEngine) Submit(job Job) {
	e.jobs <- job
}

func (e *ModerationEngine) worker(ctx context.Context, id int) {
	defer e.wg.Done()
	log.Printf("worker %d started\n", id)
	for {
		select {
		case <-ctx.Done():
			log.Printf("worker %d stopped\n", id)
			return
		case job, ok := <-e.jobs:
			if !ok {
				log.Printf("worker %d jobs channel closed\n", id)
				return
			}

			status := moderateText(job.Content)
			if err := e.repo.UpdateMessageStatus(ctx, job.MessageID, status); err != nil {
				log.Printf("worker %d: failed to update status for message %d: %v\n", id, job.MessageID, err)
				continue
			}

			log.Printf("worker %d: moderated message %d: %s\n", id, job.MessageID, status)

			if e.producer != nil {
				evt := struct {
					MessageID int       `json:"message_id"`
					Status    string    `json:"status"`
					At        time.Time `json:"at"`
				}{
					MessageID: job.MessageID,
					Status:    status,
					At:        time.Now(),
				}
				b, _ := json.Marshal(evt)
				if err := e.producer.Produce(ctx, []byte("moderation"), b); err != nil {
					log.Printf("worker %d: failed to produce moderation event for message %d: %v\n", id, job.MessageID, err)
				}
			}
		}
	}
}

func moderateText(text string) string {
	lower := strings.ToLower(text)
	banned := []string{"spam", "xxx", "badword"}
	for _, b := range banned {
		if strings.Contains(lower, b) {
			return "rejected"
		}
	}
	return "approved"
}
