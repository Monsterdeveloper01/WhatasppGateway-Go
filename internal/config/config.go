package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

type Config struct {
	HTTPHost       string
	HTTPPort       int
	APIToken       string
	AllowedOrigins string
	LogLevel       string
	SQLitePath     string
	SendDelayMs    int
	DBHost         string
	DBPort         int
	DBDatabase     string
	DBUsername     string
	DBPassword     string
}

func (c *Config) MySQLDSN() string {
	if c.DBHost == "" || c.DBDatabase == "" {
		return ""
	}
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true&loc=Local",
		c.DBUsername,
		c.DBPassword,
		c.DBHost,
		c.DBPort,
		c.DBDatabase,
	)
}

func Load() *Config {
	_ = godotenv.Load()

	httpHost := getEnv("HTTP_HOST", "127.0.0.1")
	httpPort := getEnvInt("HTTP_PORT", 5001)
	apiToken := os.Getenv("HTTP_API_TOKEN")
	allowedOrigins := getEnv("ALLOWED_ORIGINS", "*")
	logLevel := getEnv("LOG_LEVEL", "info")
	sqlitePath := getEnv("SQLITE_PATH", "./data/wa_session.db")
	sendDelayMs := getEnvInt("WA_SEND_DELAY_MS", 350)

	dbHost := getEnv("DB_HOST", "127.0.0.1")
	dbPort := getEnvInt("DB_PORT", 3306)
	dbDatabase := getEnv("DB_DATABASE", "nd-hotspot-v2")
	dbUsername := getEnv("DB_USERNAME", "root")
	dbPassword := os.Getenv("DB_PASSWORD")

	return &Config{
		HTTPHost:       httpHost,
		HTTPPort:       httpPort,
		APIToken:       apiToken,
		AllowedOrigins: allowedOrigins,
		LogLevel:       logLevel,
		SQLitePath:     sqlitePath,
		SendDelayMs:    sendDelayMs,
		DBHost:         dbHost,
		DBPort:         dbPort,
		DBDatabase:     dbDatabase,
		DBUsername:     dbUsername,
		DBPassword:     dbPassword,
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if val := os.Getenv(key); val != "" {
		if n, err := strconv.Atoi(val); err == nil {
			return n
		}
		slog.Warn("Invalid integer in env, using fallback", "key", key, "fallback", fallback)
	}
	return fallback
}
