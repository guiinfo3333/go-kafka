package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Kafka KafkaConfig
	DB    DBConfig
}

type KafkaConfig struct {
	Brokers  []string
	Topic    string
	GroupID  string
	MinBytes int
	MaxBytes int
}

type DBConfig struct {
	Host     string
	Port     int
	User     string
	Password string
	Name     string
	SSLMode  string
}

func FromEnv() (Config, error) {
	kafkaBrokers := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	if kafkaBrokers == "" {
		kafkaBrokers = "localhost:9092"
	}

	topic := strings.TrimSpace(os.Getenv("KAFKA_TOPIC"))
	if topic == "" {
		topic = "save-message"
	}

	groupID := strings.TrimSpace(os.Getenv("KAFKA_GROUP_ID"))
	if groupID == "" {
		groupID = "go-kafka-consumer"
	}

	minBytes := envInt("KAFKA_MIN_BYTES", 10e3)
	maxBytes := envInt("KAFKA_MAX_BYTES", 10e6)

	dbPort := envInt("DB_PORT", 5433)
	dbSSL := strings.TrimSpace(os.Getenv("DB_SSLMODE"))
	if dbSSL == "" {
		dbSSL = "disable"
	}

	cfg := Config{
		Kafka: KafkaConfig{
			Brokers:  splitCSV(kafkaBrokers),
			Topic:    topic,
			GroupID:  groupID,
			MinBytes: minBytes,
			MaxBytes: maxBytes,
		},
		DB: DBConfig{
			Host:     envString("DB_HOST", "localhost"),
			Port:     dbPort,
			User:     envString("DB_USER", "postgres"),
			Password: envString("DB_PASSWORD", "postgres"),
			Name:     envString("DB_NAME", "app"),
			SSLMode:  dbSSL,
		},
	}

	if len(cfg.Kafka.Brokers) == 0 {
		return Config{}, errors.New("KAFKA_BROKERS is empty")
	}
	if cfg.Kafka.Topic == "" {
		return Config{}, errors.New("KAFKA_TOPIC is empty")
	}
	if cfg.DB.Host == "" || cfg.DB.User == "" || cfg.DB.Name == "" {
		return Config{}, fmt.Errorf("invalid DB config")
	}

	return cfg, nil
}

func envString(key, def string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	return v
}

func envInt(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return i
}

func splitCSV(v string) []string {
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
