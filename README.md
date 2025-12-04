# Content Moderation Pet Project

- Go, PostgreSQL, Redis, Kafka (franz-go), gRPC, HTTP REST, JWT
- 2 microservices:
  - api-gateway: HTTP REST + gRPC client
  - moderation-service: gRPC server + Kafka consumer + worker pool
- Asynchronous moderation: API пишет события в Kafka, moderation-service читает и обновляет статус сообщений.
- JWT используется для аутентификации пользователей.
