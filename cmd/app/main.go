package main

import (
	"log"
	"order-service/config"

	"order-service/internal/app"

	"github.com/ilyakaznacheev/cleanenv"
)

func main() {
	var cfg config.Config
  err := cleanenv.ReadConfig("config/config.yaml", &cfg)
  if err != nil {
		log.Fatalf("failed to config : %v", err)
  }

	application, err := app.NewApp(cfg)
	if err != nil {
		log.Fatalf("failed to init app: %v", err)
	}

	if err = application.Run(); err != nil {
		log.Fatalf("application error: %v", err)
	}
}