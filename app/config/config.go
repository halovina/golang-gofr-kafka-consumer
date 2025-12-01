package config

import (
	"log"
	"os"

	"github.com/joho/godotenv"
)

// Config menyimpan konfigurasi aplikasi yang diambil dari variabel lingkungan
type Config struct {
	KafkaBroker             string
	KafkaTopic              string
	RedisAddress            string
	FirebaseCredentialsFile string
}

// LoadConfig membaca environment variables dan mengembalikannya sebagai struct Config
func LoadConfig() *Config {
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("Error loading .env file")
	}
	return &Config{
		// Mengambil nilai dari environment variables yang diset di docker-compose.yml
		KafkaBroker:             getEnv("KAFKA_BROKER_ADDRESS", "localhost:9092"),
		KafkaTopic:              getEnv("KAFKA_TOPIC", "notifications"),
		RedisAddress:            getEnv("REDIS_ADDRESS", "localhost:6379"),
		FirebaseCredentialsFile: getEnv("FIREBASE_CREDENTIALS_FILE", "app/config/serviceAccountKey.json"),
	}
}

// getEnv adalah helper untuk mengambil env var dengan nilai default (fallback)
func getEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return fallback
}
