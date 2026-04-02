package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go-kafka/internal/app"
	"go-kafka/internal/config"
)

func main() {
	cfg, err := config.FromEnv()
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	logger := log.New(os.Stdout, "", log.LstdFlags)

	application, err := app.New(cfg, logger)
	if err != nil {
		log.Fatalf("app init error: %v", err)
	}
	defer application.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := application.Run(ctx); err != nil {
		logger.Printf("stopped with error: %v", err)
	}

	// Give some time for deferred closes to flush in docker.
	time.Sleep(200 * time.Millisecond)
}
