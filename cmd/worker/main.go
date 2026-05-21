package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ggds12/go-ingestion-worker/config"
	"github.com/ggds12/go-ingestion-worker/internal/circuit"
	"github.com/ggds12/go-ingestion-worker/internal/fetcher"
	"github.com/ggds12/go-ingestion-worker/internal/lock"
	"github.com/ggds12/go-ingestion-worker/internal/worker"
	"github.com/ggds12/go-ingestion-worker/internal/writer"
)

type IngestionJob struct {
	endpoint string
	date     string
	source   string
	part     int
	lock     *lock.RedisLock
	breaker  *circuit.Breaker
	fetcher  *fetcher.HTTPFetcher
	writer   *writer.ParquetWriter
	logger   *slog.Logger
}

func (j *IngestionJob) Run(ctx context.Context) error {
	lockKey := "ingestion:" + j.source + ":" + j.date

	acquired, err := j.lock.Acquire(ctx, lockKey)
	if err != nil {
		return err
	}
	if !acquired {
		j.logger.Info("lock already held, skipping", "source", j.source, "date", j.date)
		return nil
	}
	defer j.lock.Release(ctx, lockKey)

	var records []map[string]any
	err = j.breaker.Execute(func() error {
		var fetchErr error
		records, fetchErr = j.fetcher.FetchAll(ctx, j.endpoint)
		return fetchErr
	})
	if err != nil {
		return err
	}

	path, err := j.writer.Write(ctx, records, j.source, j.date, j.part)
	if err != nil {
		return err
	}

	j.logger.Info("ingestion complete", "source", j.source, "date", j.date, "records", len(records), "path", path)
	return nil
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := config.Load()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})

	pool := worker.New(cfg.WorkerCount)
	breaker := circuit.New(5, 30*time.Second)
	redisLock := lock.New(rdb, 60*time.Second)
	httpFetcher := fetcher.New(cfg.APIBaseURL, 30*time.Second)
	parquetWriter := writer.New(cfg.OutputDir)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	pool.Start(ctx)

	job := &IngestionJob{
		endpoint: "/records",
		date:     time.Now().Format("2006-01-02"),
		source:   cfg.SourceName,
		part:     1,
		lock:     redisLock,
		breaker:  breaker,
		fetcher:  httpFetcher,
		writer:   parquetWriter,
		logger:   logger,
	}

	if err := pool.Submit(ctx, job); err != nil {
		logger.Error("submit job", "err", err)
		os.Exit(1)
	}

	pool.Shutdown()
}
