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
	"github.com/joho/godotenv"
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
	err := godotenv.Load(".env")
	if err != nil {
		log.Println("Error loading .env file:", err)
	}

	log.Println("Loaded REDIS_ADDR:", os.Getenv("REDIS_ADDR"))

	redisAddr := getEnv("REDIS_ADDR", "")
	if redisAddr == "" {
		log.Fatal("REDIS_ADDR environment variable not set")
	}

	// ✅ Parse rediss:// URL (required for Upstash)
	opt, err := redis.ParseURL(redisAddr)
	if err != nil {
		log.Fatalf("Failed to parse Redis URL: %v", err)
	}

	rdb = redis.NewClient(opt)

	// ✅ Test connection
	_, err = rdb.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}

	http.HandleFunc("/process", handler)

	port := getEnv("PORT", "8080")

   log.Println("🚀 Idempotency Proxy running on :" + port)
   log.Fatal(http.ListenAndServe(":"+port, nil))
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

	// Store final value with TTL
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