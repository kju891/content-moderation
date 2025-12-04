package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"content/internal/auth"
	"content/internal/cache"
	"content/internal/config"
	"content/internal/kafka"
	"content/internal/repository"
	"content/internal/utils"
	"content/proto/moderationpb"

	"github.com/go-chi/chi/v5"
	_ "github.com/lib/pq"
	"google.golang.org/grpc"
)

type Server struct {
	db         *sql.DB
	users      repository.UserRepository
	messages   repository.MessageRepository
	cache      cache.Cache
	jwt        auth.TokenService
	producer   kafka.Producer
	grpcClient moderationpb.ModerationServiceClient
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal("config error:", err)
	}

	db, err := sql.Open("postgres", cfg.Postgres.DSN)
	if err != nil {
		log.Fatal(err)
	}

	userRepo := repository.NewPostgresRepo(db)
	msgRepo := repository.NewPostgresRepo(db)

	redisCache := cache.NewRedisCache(cfg.Redis.Addr)
	jwtSvc := auth.NewJWTService(cfg.JWT.Secret)

	prod, err := kafka.NewFranzProducer(cfg.Kafka.Brokers, "messages")
	if err != nil {
		log.Fatal(err)
	}

	grpcConn, err := grpc.Dial(cfg.GRPC.ModerationAddr, grpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}
	grpcClient := moderationpb.NewModerationServiceClient(grpcConn)

	srv := &Server{
		db:         db,
		users:      userRepo,
		messages:   msgRepo,
		cache:      redisCache,
		jwt:        jwtSvc,
		producer:   prod,
		grpcClient: grpcClient,
	}

	r := chi.NewRouter()
	r.Post("/signup", srv.handleSignup)
	r.Post("/login", srv.handleLogin)
	r.Group(func(pr chi.Router) {
		pr.Use(srv.authMiddleware)
		pr.Post("/messages", srv.handleCreateMessage)
		pr.Get("/messages/{id}", srv.handleGetMessage)
		pr.Get("/messages/{id}/status", srv.handleGetStatusViaGRPC)
	})

	log.Println("API Gateway listening on", cfg.HTTP.Addr)
	log.Fatal(http.ListenAndServe(cfg.HTTP.Addr, r))
}

func hashPassword(pw string) string {
	h := sha256.Sum256([]byte(pw))
	return hex.EncodeToString(h[:])
}

func (s *Server) handleSignup(w http.ResponseWriter, r *http.Request) {
	type req struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	var body req
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		utils.JSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return
	}
	ctx := r.Context()

	_, err := s.users.GetUserByEmail(ctx, body.Email)
	if err == nil {
		utils.JSON(w, http.StatusConflict, map[string]string{"error": "user exists"})
		return
	}

	id, err := s.users.CreateUser(ctx, body.Email, hashPassword(body.Password))
	if err != nil {
		utils.JSON(w, http.StatusInternalServerError, map[string]string{"error": "db error"})
		return
	}

	utils.JSON(w, http.StatusOK, map[string]any{"id": id})
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	type req struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	var body req
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		utils.JSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return
	}
	ctx := r.Context()

	user, err := s.users.GetUserByEmail(ctx, body.Email)
	if err != nil || user.PasswordHash != hashPassword(body.Password) {
		utils.JSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid credentials"})
		return
	}

	token, err := s.jwt.GenerateToken(user.ID)
	if err != nil {
		utils.JSON(w, http.StatusInternalServerError, map[string]string{"error": "token error"})
		return
	}

	utils.JSON(w, http.StatusOK, map[string]string{"token": token})
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := r.Header.Get("Authorization")
		if h == "" {
			utils.JSON(w, http.StatusUnauthorized, map[string]string{"error": "missing token"})
			return
		}
		token := strings.TrimPrefix(h, "Bearer ")
		id, err := s.jwt.ValidateToken(token)
		if err != nil {
			utils.JSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid token"})
			return
		}
		ctx := context.WithValue(r.Context(), "user_id", id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) handleCreateMessage(w http.ResponseWriter, r *http.Request) {
	type req struct {
		Content string `json:"content"`
	}
	var body req
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		utils.JSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return
	}

	userID := r.Context().Value("user_id").(int)
	ctx := r.Context()

	id, err := s.messages.CreateMessage(ctx, userID, body.Content)
	if err != nil {
		utils.JSON(w, http.StatusInternalServerError, map[string]string{"error": "db error"})
		return
	}

	payload, _ := json.Marshal(map[string]any{
		"id":      id,
		"user_id": userID,
		"content": body.Content,
		"created": time.Now().UTC().Format(time.RFC3339),
	})

	go func() {
		pctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := s.producer.Produce(pctx, []byte(strconv.Itoa(id)), payload); err != nil {
			log.Println("kafka produce error:", err)
		}
	}()

	utils.JSON(w, http.StatusOK, map[string]any{
		"id":     id,
		"status": "pending",
	})
}

func (s *Server) handleGetMessage(w http.ResponseWriter, r *http.Request) {
	idStr := chi.URLParam(r, "id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		utils.JSON(w, http.StatusBadRequest, map[string]string{"error": "invalid id"})
		return
	}
	ctx := r.Context()

	cacheKey := "msg:" + idStr
	if val, err := s.cache.Get(ctx, cacheKey); err == nil {
		utils.JSON(w, http.StatusOK, map[string]string{"cached_status": val})
		return
	}

	msg, err := s.messages.GetMessage(ctx, id)
	if err != nil {
		utils.JSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}

	_ = s.cache.Set(ctx, cacheKey, msg.Status, 5*time.Second)

	utils.JSON(w, http.StatusOK, msg)
}

func (s *Server) handleGetStatusViaGRPC(w http.ResponseWriter, r *http.Request) {
	idStr := chi.URLParam(r, "id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		utils.JSON(w, http.StatusBadRequest, map[string]string{"error": "invalid id"})
		return
	}
	ctx := r.Context()

	resp, err := s.grpcClient.GetMessageStatus(ctx, &moderationpb.StatusRequest{
		MessageId: int32(id),
	})
	if err != nil {
		utils.JSON(w, http.StatusInternalServerError, map[string]string{"error": "grpc error"})
		return
	}

	utils.JSON(w, http.StatusOK, map[string]any{
		"message_id": resp.MessageId,
		"status":     resp.Status,
	})
}
