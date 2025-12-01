package kafkaconsumer

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/halovina/golang-gofr-kafka-consumer/app/config"
	fcmsender "github.com/halovina/golang-gofr-kafka-consumer/app/fcm_sender"
	"github.com/halovina/golang-gofr-kafka-consumer/app/models"
	tokenstore "github.com/halovina/golang-gofr-kafka-consumer/app/token_store"
	"github.com/segmentio/kafka-go"
	"gofr.dev/pkg/gofr"
)

// Consumer bertanggung jawab untuk mengkonsumsi pesan dari Kafka
type Consumer struct {
	reader     *kafka.Reader
	tokenStore *tokenstore.Store
	fcmSender  *fcmsender.Sender
}

func New(conf *config.Config, ts *tokenstore.Store, fs *fcmsender.Sender) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{conf.KafkaBroker},
		Topic:       conf.KafkaTopic,
		GroupID:     "notification-consumer-group", // Consumer Group
		MaxWait:     500 * time.Millisecond,
		ErrorLogger: log.New(os.Stderr, "KAFKA ERROR: ", log.LstdFlags),
	})
	log.Printf("Kafka Consumer untuk topic '%s' siap", conf.KafkaTopic)
	return &Consumer{reader: reader, tokenStore: ts, fcmSender: fs}
}

// StartBlocking memulai proses konsumsi pesan Kafka
func (c *Consumer) StartBlocking(app *gofr.App) {
	// Gunakan context standar untuk background process
	ctx := context.Background()

	app.Logger().Info("Consumer mulai mendengarkan pesan Kafka...")

	for {
		// Menggunakan context standar untuk pembacaan pesan
		m, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			app.Logger().Errorf("Gagal membaca pesan: %v", err)
			continue
		}

		var kafkaMsg models.KafkaMessage
		if err := json.Unmarshal(m.Value, &kafkaMsg); err != nil {
			app.Logger().Errorf("Gagal unmarshal pesan Kafka: %v. Pesan asli: %s", err, string(m.Value))
			continue
		}

		app.Logger().Infof("Pesan diterima: Offset %d, UserID: %s", m.Offset, kafkaMsg.UserID)

		// Panggil Token Store dengan context standar dan logger dari app
		token, err := c.tokenStore.GetFCMToken(ctx, kafkaMsg.UserID)
		if err != nil {
			app.Logger().Errorf("Gagal mengambil token FCM untuk UserID %s: %v", kafkaMsg.UserID, err)
			continue
		}

		if token == "" {
			app.Logger().Warnf("Melewatkan pengiriman. Token FCM tidak ditemukan untuk UserID: %s", kafkaMsg.UserID)
			continue
		}

		// Panggil FCM Sender dengan context standar dan logger dari app
		if err := c.fcmSender.Send(ctx, token, kafkaMsg); err != nil {
			app.Logger().Errorf("Gagal mengirim notifikasi FCM untuk UserID %s: %v", kafkaMsg.UserID, err)
		}
	}
}
