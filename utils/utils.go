package utils

import (
	"log"
	"log/slog"
)

func failOnError(err error, msg string) {
	if err != nil {
		slog.Error("%s: %s", msg, err)
	}
}
func FatalOnError(err error, msg string) {
	if err != nil {
		log.Fatalf("%s: %s", msg, err)
	}
}
