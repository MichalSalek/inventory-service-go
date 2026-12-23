// Package config reads the environment. The names are those of the TypeScript service, so either
// image runs with the same variables.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/MichalSalek/inventory-service-go/internal/messaging"
)

type Config struct {
	Port         int
	DatabaseURL  string
	DatabasePool int32
	Kafka        messaging.Connection
	CreateTopics bool
}

func Load() (Config, error) {
	var problems []error
	number := func(name string, fallback, low, high int) int {
		value := os.Getenv(name)
		if value == "" {
			return fallback
		}
		n, err := strconv.Atoi(value)
		if err != nil || n < low || n > high {
			problems = append(problems, fmt.Errorf("%s must be a number from %d to %d", name, low, high))
		}
		return n
	}
	c := Config{
		Port:        number("PORT", 3002, 0, 65535),
		DatabaseURL: os.Getenv("DATABASE_URL"),
		// The default of node-postgres, which the TypeScript service uses.
		DatabasePool: int32(number("DATABASE_POOL_SIZE", 10, 1, 1000)),
		Kafka: messaging.Connection{
			Brokers:  strings.Split(fallback(os.Getenv("KAFKA_BROKERS"), "localhost:9094"), ","),
			Username: os.Getenv("KAFKA_USERNAME"),
			Password: os.Getenv("KAFKA_PASSWORD"),
		},
	}
	if c.DatabaseURL == "" {
		problems = append(problems, errors.New("DATABASE_URL is missing"))
	}
	if (c.Kafka.Username == "") != (c.Kafka.Password == "") {
		problems = append(problems, errors.New("set both KAFKA_USERNAME and KAFKA_PASSWORD, or neither"))
	}
	switch strings.ToLower(fallback(os.Getenv("KAFKA_CREATE_TOPICS"), "true")) {
	case "true", "1", "yes", "on":
		c.CreateTopics = true
	case "false", "0", "no", "off":
	default:
		problems = append(problems, errors.New("KAFKA_CREATE_TOPICS must be true or false"))
	}
	return c, errors.Join(problems...)
}

func fallback(value, otherwise string) string {
	if value == "" {
		return otherwise
	}
	return value
}
