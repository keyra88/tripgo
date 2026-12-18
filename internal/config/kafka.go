package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

type KafkaConfig struct {
	Brokers        []string
	RequestTimeout time.Duration
	EventsTopic    string
	CommandsTopic  string
	DLQTopic       string
	ConsumerGroup  string
	Workers        int
}

func loadKafka() (KafkaConfig, error) {
	seeds := strings.Split(os.Getenv("BROKER_BROKERS"), ",")
	for i, seed := range seeds {
		var err error
		seeds[i], err = endpoint("BROKER_BROKERS", strings.TrimSpace(seed))
		if err != nil {
			return KafkaConfig{}, err
		}
	}
	timeout, err := parseEnvDuration("BROKER_REQUEST_TIMEOUT", "2s")
	if err != nil {
		return KafkaConfig{}, err
	}
	workers, err := parsePositiveInt("CONSUMER_WORKERS", 4)
	if err != nil {
		return KafkaConfig{}, err
	}

	cfg := KafkaConfig{
		Brokers: seeds, RequestTimeout: timeout, Workers: workers,
		EventsTopic:   getEnv("TRIP_EVENTS_TOPIC", "trip.events.v1"),
		CommandsTopic: getEnv("TRIP_COMMANDS_TOPIC", "trip.commands.v1"),
		DLQTopic:      getEnv("TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1.dlq"),
		ConsumerGroup: getEnv("CONSUMER_GROUP", "trip-service"),
	}
	if cfg.CommandsTopic == cfg.DLQTopic || cfg.CommandsTopic == cfg.EventsTopic || cfg.EventsTopic == cfg.DLQTopic {
		return KafkaConfig{}, fmt.Errorf("TRIP_EVENTS_TOPIC, TRIP_COMMANDS_TOPIC and TRIP_COMMANDS_DLQ_TOPIC must be different")
	}
	return cfg, nil
}

func endpoint(key, value string) (string, error) {
	if value == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	host, port, err := net.SplitHostPort(value)
	if err != nil || host == "" || strings.ContainsAny(host, "/ \t\r\n") {
		return "", fmt.Errorf("%s must use host:port", key)
	}
	if parsed, err := strconv.ParseUint(port, 10, 16); err != nil || parsed == 0 {
		return "", fmt.Errorf("%s must have a port between 1 and 65535", key)
	}
	return value, nil
}
