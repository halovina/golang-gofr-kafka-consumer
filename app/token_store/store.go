package tokenstore

import (
	"context"
	"log"

	"github.com/halovina/golang-gofr-kafka-consumer/app/config"
	"github.com/redis/go-redis/v9"
)

// Store menyediakan antarmuka untuk berinteraksi dengan Token Mapping Store (Redis)
type Store struct {
	client *redis.Client
}

func New(conf *config.Config) *Store {
	client := redis.NewClient(&redis.Options{
		Addr: conf.RedisAddress,
	})

	// Pengecekan koneksi
	_, err := client.Ping(context.Background()).Result()
	if err != nil {
		log.Fatalf("Gagal terhubung ke Redis di %s: %v", conf.RedisAddress, err)
	}

	log.Printf("Token Store (Redis) di %s siap", conf.RedisAddress)
	return &Store{client: client}
}

// GetFCMToken mengambil token perangkat dari Redis berdasarkan user_id
func (s *Store) GetFCMToken(ctx context.Context, userID string) (string, error) {
	// Untuk tujuan pengujian, Anda bisa memasukkan data dummy di Redis secara manual:
	// SET user:12345 "token_fcm_dummy_untuk_user_12345"
	token, err := s.client.Get(ctx, "user:"+userID).Result()
	if err == redis.Nil {
		log.Printf("Token FCM tidak ditemukan untuk UserID: %s", userID)
		return "", nil // Token tidak ditemukan
	}
	if err != nil {
		log.Printf("Gagal mengambil token dari Redis: %v", err)
		return "", err
	}

	return token, nil
}
