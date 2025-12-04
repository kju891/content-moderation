package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"net"
	"time"

	"content/internal/config"
	"content/internal/kafka"
	"content/internal/moderation"
	"content/internal/repository"
	"content/proto/moderationpb"

	_ "github.com/lib/pq"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type server struct {
	moderationpb.UnimplementedModerationServiceServer
	repo repository.MessageRepository
}

func (s *server) GetMessageStatus(ctx context.Context, req *moderationpb.StatusRequest) (*moderationpb.StatusResponse, error) {
	msg, err := s.repo.GetMessage(ctx, int(req.MessageId))
	if err != nil {
		return &moderationpb.StatusResponse{
			MessageId: req.MessageId,
			Status:    "not_found",
		}, nil
	}
	return &moderationpb.StatusResponse{
		MessageId: int32(msg.ID),
		Status:    msg.Status,
	}, nil
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal("config error:", err)
	}

	db, err := sql.Open("postgres", cfg.Postgres.DSN)
	if err != nil {
		log.Fatal("postgres connect error:", err)
	}
	if err := db.Ping(); err != nil {
		log.Fatal("postgres ping error:", err)
	}
	log.Println("connected to postgres")

	repo := repository.NewPostgresRepo(db)

	prod, err := kafka.NewFranzProducer(cfg.Kafka.Brokers, "moderation-events")
	if err != nil {
		log.Fatal("kafka producer error:", err)
	}
	defer prod.Close()
	log.Println("kafka producer created")

	engine := moderation.NewModerationEngine(repo, prod, 4, 100)
	engine.Start()
	defer engine.Stop()

	consumer, err := kafka.NewFranzConsumer(cfg.Kafka.Brokers, "moderation-group-2", "messages")
	if err != nil {
		log.Fatal("kafka consumer error:", err)
	}
	defer consumer.Close()
	log.Println("kafka consumer created")

	go func() {
		ctx := context.Background()
		for {
			records, err := consumer.Poll(ctx)
			if err != nil {
				log.Println("consumer error:", err)
				time.Sleep(time.Second)
				continue
			}
			if len(records) == 0 {
				continue
			}

			log.Printf("received %d records from Kafka\n", len(records))

			for _, rec := range records {
				var evt struct {
					ID      int    `json:"id"`
					UserID  int    `json:"user_id"`
					Content string `json:"content"`
				}
				if err := json.Unmarshal(rec.Value, &evt); err != nil {
					log.Println("unmarshal error:", err)
					continue
				}

				log.Printf("submit job for message %d (user %d)\n", evt.ID, evt.UserID)

				engine.Submit(moderation.Job{
					MessageID: evt.ID,
					Content:   evt.Content,
				})
			}
		}
	}()

	lis, err := net.Listen("tcp", cfg.GRPC.ModerationAddr)
	if err != nil {
		log.Fatal("listen error:", err)
	}

	grpcServer := grpc.NewServer()
	moderationpb.RegisterModerationServiceServer(grpcServer, &server{repo: repo})
	reflection.Register(grpcServer)

	log.Println("Moderation service listening on", cfg.GRPC.ModerationAddr)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatal("grpc serve error:", err)
	}
}
