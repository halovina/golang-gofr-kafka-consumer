package models

// KafkaMessage mewakili payload yang dipublikasikan ke Kafka
type KafkaMessage struct {
	UserID string `json:"user_id"`
	Title  string `json:"title"`
	Body   string `json:"body"`
	// Field tambahan lainnya dapat ditambahkan di sini (misalnya, timestamp)
}
