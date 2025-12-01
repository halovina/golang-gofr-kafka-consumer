package fcmsender

import (
	"context"
	"fmt"
	"log"

	firebase "firebase.google.com/go"
	"firebase.google.com/go/messaging"
	"github.com/halovina/golang-gofr-kafka-consumer/app/config"
	"github.com/halovina/golang-gofr-kafka-consumer/app/models"
	"google.golang.org/api/option"
)

// Sender menyediakan antarmuka untuk mengirim notifikasi melalui FCM
type Sender struct {
	client *messaging.Client
}

func New(conf *config.Config) *Sender {
	// Menginisialisasi Firebase Admin SDK dengan kredensial
	opt := option.WithCredentialsFile(conf.FirebaseCredentialsFile)
	fmt.Println(conf.FirebaseCredentialsFile)
	app, err := firebase.NewApp(context.Background(), nil, opt)
	if err != nil {
		log.Fatalf("Gagal menginisialisasi Firebase Admin SDK: %v", err)
	}

	client, err := app.Messaging(context.Background())
	if err != nil {
		log.Fatalf("Gagal mendapatkan klien Firebase Messaging: %v", err)
	}

	log.Printf("Firebase FCM Sender siap")
	return &Sender{client: client}
}

// Send mengirimkan notifikasi push ke perangkat target
func (s *Sender) Send(ctx context.Context, token string, msg models.KafkaMessage) error {
	message := &messaging.Message{
		Notification: &messaging.Notification{
			Title: msg.Title,
			Body:  msg.Body,
		},
		Token: token, // Token perangkat FCM
	}

	// Kirim pesan
	response, err := s.client.Send(ctx, message)
	if err != nil {
		log.Printf("Gagal mengirim notifikasi FCM ke token %s: %v", token, err)
		return err
	}

	log.Printf("Notifikasi berhasil dikirim ke UserID %s. Response FCM: %s", msg.UserID, response)
	return nil
}
