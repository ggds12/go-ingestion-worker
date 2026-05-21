package config

import (
	"os"
	"strconv"
)

type Config struct {
	WorkerCount int
	APIBaseURL  string
	RedisAddr   string
	OutputDir   string
	SourceName  string
}

func Load() Config {
	workerCount := 4
	if v := os.Getenv("WORKER_COUNT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			workerCount = n
		}
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	outputDir := os.Getenv("OUTPUT_DIR")
	if outputDir == "" {
		outputDir = "./output"
	}

	return Config{
		WorkerCount: workerCount,
		APIBaseURL:  os.Getenv("API_BASE_URL"),
		RedisAddr:   redisAddr,
		OutputDir:   outputDir,
		SourceName:  os.Getenv("SOURCE_NAME"),
	}
}
