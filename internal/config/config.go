// Package config reads settings from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Common settings shared by every service.
type Common struct {
	KafkaBrokers []string
	EventsTopic  string
	DLQTopic     string
	OpsAddr      string
}

// LoadCommon reads the shared settings.
func LoadCommon() Common {
	return Common{
		KafkaBrokers: strings.Split(Str("PULSEWIRE_KAFKA_BROKERS", "localhost:9092"), ","),
		EventsTopic:  Str("PULSEWIRE_EVENTS_TOPIC", "pulsewire.events.v1"),
		DLQTopic:     Str("PULSEWIRE_DLQ_TOPIC", "pulsewire.events.v1.dlq"),
		OpsAddr:      Str("PULSEWIRE_OPS_ADDR", ":9090"),
	}
}

// Str returns the variable or def.
func Str(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

// Required returns the variable or an error naming it.
func Required(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	return v, nil
}

// Int returns the variable as an int or def.
func Int(key string, def int) (int, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

// Float returns the variable as a float64 or def.
func Float(key string, def float64) (float64, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return f, nil
}

// Duration returns the variable as a time.Duration or def.
func Duration(key string, def time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}
