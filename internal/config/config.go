package config

import (
	"fmt"
	"os"
)

type Config struct {
	Postgres PostgresConfig
	Redis    RedisConfig
	Kafka    KafkaConfig
	JWT      JWTConfig
	HTTP     HTTPConfig
	GRPC     GRPCConfig
}

type PostgresConfig struct {
	DSN string
}

type RedisConfig struct {
	Addr string
}

type KafkaConfig struct {
	Brokers []string
}

type JWTConfig struct {
	Secret string
}

type HTTPConfig struct {
	Addr string
}

type GRPCConfig struct {
	ModerationAddr string
}

func Load() (*Config, error) {
	cfg := &Config{
		Postgres: PostgresConfig{
			DSN: os.Getenv("POSTGRES_DSN"),
		},
		Redis: RedisConfig{
			Addr: envOrDefault("REDIS_ADDR", "localhost:6379"),
		},
		Kafka: KafkaConfig{
			Brokers: []string{envOrDefault("KAFKA_BROKER", "localhost:9092")},
		},
		JWT: JWTConfig{
			Secret: os.Getenv("JWT_SECRET"),
		},
		HTTP: HTTPConfig{
			Addr: envOrDefault("HTTP_PORT", ":8080"),
		},
		GRPC: GRPCConfig{
			ModerationAddr: envOrDefault("GRPC_MOD_ADDR", "localhost:50051"),
		},
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

func (c *Config) Validate() error {
	if c.Postgres.DSN == "" {
		return fmt.Errorf("POSTGRES_DSN is required")
	}
	if c.JWT.Secret == "" {
		return fmt.Errorf("JWT_SECRET is required")
	}
	if len(c.Kafka.Brokers) == 0 || c.Kafka.Brokers[0] == "" {
		return fmt.Errorf("KAFKA_BROKER is required")
	}
	return nil
}

func envOrDefault(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}
