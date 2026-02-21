package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var ctx = context.Background()
var rdb *redis.Client

const ttlSeconds = 300 // 5 mins

// Lua script: atomic check + set
var luaScript = redis.NewScript(`
local key = KEYS[1]
local value = ARGV[1]
local ttl = tonumber(ARGV[2])

if redis.call("EXISTS", key) == 1 then
	return redis.call("GET", key)
else
	redis.call("SET", key, value, "EX", ttl)
	return nil
end
`)

type CachedResponse struct {
	Status int    `json:"status"`
	Body   string `json:"body"`
}

func main() {
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")

	rdb = redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})

	http.HandleFunc("/process", handler)

	log.Println("🚀 Idempotency Proxy running on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func handler(w http.ResponseWriter, r *http.Request) {
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" {
		http.Error(w, "Missing Idempotency-Key header", http.StatusBadRequest)
		return
	}

	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}

	hash := sha256.Sum256(bodyBytes)
	requestHash := hex.EncodeToString(hash[:])

	redisKey := "idem:" + idemKey + ":" + requestHash

	// Check Redis atomically
	result, err := luaScript.Run(ctx, rdb, []string{redisKey},
		"", ttlSeconds).Result()

	if err != nil && err != redis.Nil {
		http.Error(w, "Redis error", http.StatusInternalServerError)
		return
	}

	// If exists → return cached response
	if result != nil {
		var cached CachedResponse
		json.Unmarshal([]byte(result.(string)), &cached)

		w.WriteHeader(cached.Status)
		w.Write([]byte(cached.Body))
		return
	}

	// Simulate upstream processing
	response := CachedResponse{
		Status: http.StatusOK,
		Body:   "Processed request with ID " + uuid.New().String(),
	}

	responseBytes, _ := json.Marshal(response)

	// Store final value
	rdb.Set(ctx, redisKey, responseBytes, time.Second*ttlSeconds)

	w.WriteHeader(response.Status)
	w.Write([]byte(response.Body))
}

func getEnv(key, fallback string) string {
	val := os.Getenv(key)
	if val == "" {
		return fallback
	}
	return val
}