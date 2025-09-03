package security

import (
	"log"

	"github.com/joho/godotenv"

	"os"
)

type AuthorizationKeys struct {
	RabbitMQ   *RabbitMQ
	ClickHouse *ClickHouse
	TGToken    string
}
type ClickHouse struct {
	Link     string
	Database string
	Password string
	User     string
}
type RabbitMQ struct {
	Lick string
}

func New() *AuthorizationKeys {

	if err := godotenv.Load(".env"); err != nil {
		log.Fatalf("⚠️  No .env file found or failed to load")
	}

	tGToken := getEnv("TG_TOKEN")
	clickHouse := &ClickHouse{
		Link:     getEnv("CLICKHOUSE_LINK"),
		Database: getEnv("CLICKHOUSE_DATABASE"),
		Password: getEnv("CLICKHOUSE_PASSWORD"),
		User:     getEnv("CLICKHOUSE_USER"),
	}
	rabbitMQ := &RabbitMQ{
		Lick: getEnv("RABBITMQ_LINK"),
	}

	return &AuthorizationKeys{
		TGToken:    tGToken,
		RabbitMQ:   rabbitMQ,
		ClickHouse: clickHouse,
	}
}
func getEnv(env string) string {
	val := os.Getenv(env)
	if val == "" {
		log.Fatalf("Environment variable %s is not set", env)
	}
	return val
}
