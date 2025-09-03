package main

import (
	"VladimirMinion/internal"
	"VladimirMinion/security"
	"log"
	"log/slog"
)

type Base struct {
	security *security.AuthorizationKeys
	services *internal.Services
}

func main() {
	slog.Info("DataSink started....")

	sec := security.New()

	service, err := internal.NewServices(sec)
	
	_ = Base{
		security: sec,
		services: service,
	}

	if err != nil {
		log.Fatal("DataSink app error: ", err)
		return
	}
}
