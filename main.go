package main

import (

	// "github.com/go-gofr/pkg/gofr"
	"github.com/halovina/golang-gofr-kafka-consumer/app/config"
	fcmsender "github.com/halovina/golang-gofr-kafka-consumer/app/fcm_sender"
	kafka_consumer "github.com/halovina/golang-gofr-kafka-consumer/app/kafka_consumer"
	tokenstore "github.com/halovina/golang-gofr-kafka-consumer/app/token_store"
	"gofr.dev/pkg/gofr"
)

func main() {
	app := gofr.New()

	conf := config.LoadConfig()

	// Inisialisasi Token Store (Redis)
	tokenStore := tokenstore.New(conf)

	// Inisialisasi FCM Sender
	fcmSender := fcmsender.New(conf)

	// Inisialisasi Kafka Consumer
	consumer := kafka_consumer.New(conf, tokenStore, fcmSender)

	// Mulai Consumer dalam goroutine terpisah
	go func() {
		// StartBlocking akan memblokir, jadi harus dijalankan di goroutine
		consumer.StartBlocking(app)
	}()

	// GoFr run akan melayani endpoint HTTP default (seperti /health)
	// dan memastikan proses tetap berjalan.
	app.Run()
	// if err := app.Run(); err != nil {
	// 	log.Fatalf("GoFr Consumer Service Error: %v", err)
	// }
}
