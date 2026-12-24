package config

import (
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type BaseConfig struct {
	Port               string
	Env                string
	RedisURL           string
	MongoURI           string
	MongoDBName        string
	AWSRegion          string
	AWSAccessKeyID     string
	AWSSecretAccessKey string
	SQSEndpoint        string
}

func LoadBaseConfig() BaseConfig {
	return BaseConfig{
		Port:               GetEnv("PORT"),
		Env:                GetEnv("ENV"),
		RedisURL:           GetEnv("REDIS_URL"),
		MongoURI:           GetEnv("MONGO_URI"),
		MongoDBName:        GetEnv("MONGO_DB_NAME"),
		AWSRegion:          GetEnv("AWS_REGION"),
		AWSAccessKeyID:     GetEnv("AWS_ACCESS_KEY_ID"),
		AWSSecretAccessKey: GetEnv("AWS_SECRET_ACCESS_KEY"),
		SQSEndpoint:        GetEnv("SQS_ENDPOINT"),
	}
}

// GetEnv reads an environment variable, trimming surrounding whitespace.
func GetEnv(key string) string {
	return strings.TrimSpace(os.Getenv(key))
}

// GetEnvInt reads an integer environment variable. Returns 0 if unset,
// empty, or unparseable (non-integer values produce a warning log).
func GetEnvInt(key string) int {
	raw := os.Getenv(key)
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Printf("[config] %s=%q is not a valid integer, defaulting to 0", key, raw)
		return 0
	}
	return n
}

// LoadEnv loads .env files into the process environment. Earlier files take
// precedence; missing files are logged and skipped.
func LoadEnv(files ...string) {
	if len(files) == 0 {
		files = []string{".env"}
	}
	if err := godotenv.Load(files...); err != nil {
		log.Printf("[config] no %v file found, using environment variables", files)
	}
}
