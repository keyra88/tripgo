package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	ServiceVersion        string
	HTTPAddr              string
	GRPCAddr              string
	DatabaseURL           string
	LogLevel              string
	ShutdownTimeout       time.Duration
	HTTPReadTimeout       time.Duration
	HTTPReadHeaderTimeout time.Duration
	HTTPWriteTimeout      time.Duration
	HTTPIdleTimeout       time.Duration

	DBMaxConns        int32
	DBMinConns        int32
	DBMaxConnLifetime time.Duration
	DBConnectTimeout  time.Duration
	DBQueryTimeout    time.Duration

	PositionCheckInterval      time.Duration
	PositionStaleAfter         time.Duration
	PositionWorkers            int
	PositionQueueSize          int
	PushGRPCAddr               string
	PushRequestTimeout         time.Duration
	Kafka                      KafkaConfig
	Resilience                 ResilienceConfig
	WatchPositionsBufferSize   int
	WatchPositionsDrainTimeout time.Duration
}

func Load() (*Config, error) {
	_ = godotenv.Load()
	_ = godotenv.Load("../.env")

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}

	httpAddr := getEnv("HTTP_ADDR", ":8080")
	if httpAddr == "" {
		return nil, fmt.Errorf("HTTP_ADDR cannot be empty")
	}

	shutdownTimeout, err := parseEnvDuration("SHUTDOWN_TIMEOUT", "10s")
	if err != nil {
		return nil, err
	}

	httpReadTimeout, err := parseEnvDuration("HTTP_READ_TIMEOUT", "5s")
	if err != nil {
		return nil, err
	}

	httpReadHeaderTimeout, err := parseEnvDuration("HTTP_READ_HEADER_TIMEOUT", "2s")
	if err != nil {
		return nil, err
	}

	httpWriteTimeout, err := parseEnvDuration("HTTP_WRITE_TIMEOUT", "10s")
	if err != nil {
		return nil, err
	}

	httpIdleTimeout, err := parseEnvDuration("HTTP_IDLE_TIMEOUT", "120s")
	if err != nil {
		return nil, err
	}

	maxConns, err := parseEnvInt32("DATABASE_MAX_CONNS", 10)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_MAX_CONNS: %w", err)
	}
	if maxConns <= 0 {
		return nil, fmt.Errorf("DATABASE_MAX_CONNS must be positive, got %d", maxConns)
	}

	minConns, err := parseEnvInt32("DATABASE_MIN_CONNS", 2)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_MIN_CONNS: %w", err)
	}
	if minConns < 0 {
		return nil, fmt.Errorf("DATABASE_MIN_CONNS must be non-negative, got %d", minConns)
	}
	if minConns > maxConns {
		return nil, fmt.Errorf("DATABASE_MIN_CONNS (%d) cannot be greater than DATABASE_MAX_CONNS (%d)", minConns, maxConns)
	}

	maxConnLifetime, err := parseEnvDuration("DATABASE_MAX_CONN_LIFETIME", "30m")
	if err != nil {
		return nil, err
	}

	connTimeout, err := parseEnvDuration("DATABASE_CONNECT_TIMEOUT", "5s")
	if err != nil {
		return nil, err
	}

	queryTimeout, err := parseEnvDuration("DATABASE_QUERY_TIMEOUT", "3s")
	if err != nil {
		return nil, err
	}

	checkInterval, err := parseEnvDuration("POSITION_CHECK_INTERVAL", "30s")
	if err != nil {
		return nil, err
	}
	staleAfter, err := parseEnvDuration("POSITION_STALE_AFTER", "60s")
	if err != nil {
		return nil, err
	}
	workers, err := parsePositiveInt("POSITION_WORKERS", 4)
	if err != nil {
		return nil, err
	}
	queueSize, err := parsePositiveInt("POSITION_QUEUE_SIZE", 100)
	if err != nil {
		return nil, err
	}
	pushTimeout, err := parseEnvDuration("PUSH_REQUEST_TIMEOUT", "1s")
	if err != nil {
		return nil, err
	}

	pushAddr, err := endpoint("PUSH_GRPC_ADDR", os.Getenv("PUSH_GRPC_ADDR"))
	if err != nil {
		return nil, err
	}
	kafka, err := loadKafka()
	if err != nil {
		return nil, err
	}

	resilience, err := loadResilience()
	if err != nil {
		return nil, err
	}

	watchBuffer, err := parsePositiveInt("WATCH_POSITIONS_BUFFER_SIZE", 16)
	if err != nil {
		return nil, err
	}
	watchDrainTimeout, err := parseEnvDuration("WATCH_POSITIONS_DRAIN_TIMEOUT", "1s")
	if err != nil {
		return nil, err
	}

	return &Config{
		ServiceVersion:        getEnv("SERVICE_VERSION", "1.0.0"),
		HTTPAddr:              httpAddr,
		GRPCAddr:              getEnv("GRPC_ADDR", ":9091"),
		DatabaseURL:           dbURL,
		LogLevel:              getEnv("LOG_LEVEL", "info"),
		ShutdownTimeout:       shutdownTimeout,
		HTTPReadTimeout:       httpReadTimeout,
		HTTPReadHeaderTimeout: httpReadHeaderTimeout,
		HTTPWriteTimeout:      httpWriteTimeout,
		HTTPIdleTimeout:       httpIdleTimeout,

		DBMaxConns:        maxConns,
		DBMinConns:        minConns,
		DBMaxConnLifetime: maxConnLifetime,
		DBConnectTimeout:  connTimeout,
		DBQueryTimeout:    queryTimeout,

		PositionCheckInterval:      checkInterval,
		PositionStaleAfter:         staleAfter,
		PositionWorkers:            workers,
		PositionQueueSize:          queueSize,
		PushGRPCAddr:               pushAddr,
		PushRequestTimeout:         pushTimeout,
		Kafka:                      kafka,
		Resilience:                 resilience,
		WatchPositionsBufferSize:   watchBuffer,
		WatchPositionsDrainTimeout: watchDrainTimeout,
	}, nil
}

func getEnv(key, def string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return def
}

func parseEnvDuration(key, def string) (time.Duration, error) {
	val := getEnv(key, def)
	d, err := time.ParseDuration(val)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %v", key, d)
	}
	return d, nil
}

func parseEnvInt32(key string, def int32) (int32, error) {
	val := os.Getenv(key)
	if val == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(val, 10, 32)
	if err != nil {
		return 0, err
	}
	return int32(n), nil
}

func parsePositiveInt(key string, def int32) (int, error) {
	value, err := parseEnvInt32(key, def)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %d", key, value)
	}
	return int(value), nil
}
