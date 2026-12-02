package storage

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

const maxInMemoryLogs = 100

// LogEntry matches the frontend WhatsAppSettings.jsx log schema
type LogEntry struct {
	ID      int64  `json:"id"`
	Time    string `json:"time"`
	Message string `json:"message"`
	Status  string `json:"status"` // info, success, error
	Type    string `json:"type"`   // system, message, bot
}

// LogStore persists gateway activity logs to MySQL (nd-hotspot-v2) and keeps a fast in-memory ring buffer
type LogStore struct {
	db       *sql.DB
	mu       sync.RWMutex
	entries  []LogEntry
	seq      atomic.Int64
	onAppend func(LogEntry)
}

func NewLogStore(mysqlDSN string) *LogStore {
	ls := &LogStore{
		entries: make([]LogEntry, 0, maxInMemoryLogs),
	}

	if mysqlDSN != "" {
		db, err := sql.Open("mysql", mysqlDSN)
		if err == nil {
			db.SetMaxOpenConns(10)
			db.SetMaxIdleConns(5)
			db.SetConnMaxLifetime(5 * time.Minute)

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			if pingErr := db.PingContext(ctx); pingErr == nil {
				ls.db = db
				if err := ls.ensureTable(ctx); err != nil {
					slog.Warn("Failed to ensure wa_gateway_logs table in MySQL", "err", err)
				} else {
					slog.Info("Connected to MySQL nd-hotspot-v2 for WA Gateway logs")
					ls.loadRecentFromMySQL(ctx)
				}
			} else {
				slog.Warn("MySQL unavailable, running WA Gateway logs in memory-only mode", "err", pingErr)
				_ = db.Close()
			}
		}
	}

	return ls
}

func (ls *LogStore) SetOnAppend(fn func(LogEntry)) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	ls.onAppend = fn
}

func (ls *LogStore) Close() error {
	if ls.db != nil {
		return ls.db.Close()
	}
	return nil
}

func (ls *LogStore) MySQLConnected() bool {
	return ls.db != nil
}

func (ls *LogStore) ensureTable(ctx context.Context) error {
	query := `
		CREATE TABLE IF NOT EXISTS wa_gateway_logs (
			id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
			event_type VARCHAR(30) NOT NULL DEFAULT 'system',
			status VARCHAR(20) NOT NULL DEFAULT 'info',
			target_phone VARCHAR(40) NULL,
			message TEXT NOT NULL,
			created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
			INDEX idx_wa_logs_created (created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
	`
	_, err := ls.db.ExecContext(ctx, query)
	return err
}

func (ls *LogStore) loadRecentFromMySQL(ctx context.Context) {
	rows, err := ls.db.QueryContext(ctx, `
		SELECT id, event_type, status, message, created_at
		FROM wa_gateway_logs
		ORDER BY id DESC
		LIMIT ?
	`, maxInMemoryLogs)
	if err != nil {
		return
	}
	defer rows.Close()

	var loaded []LogEntry
	var maxID int64
	for rows.Next() {
		var (
			id        int64
			evType    string
			status    string
			msg       string
			createdAt time.Time
		)
		if err := rows.Scan(&id, &evType, &status, &msg, &createdAt); err == nil {
			if id > maxID {
				maxID = id
			}
			loaded = append(loaded, LogEntry{
				ID:      id,
				Time:    createdAt.Local().Format("03:04:05 PM"),
				Message: msg,
				Status:  status,
				Type:    evType,
			})
		}
	}

	ls.mu.Lock()
	ls.entries = loaded
	if maxID > 0 {
		ls.seq.Store(maxID)
	}
	ls.mu.Unlock()
}

func (ls *LogStore) Add(message, status, eventType, targetPhone string) LogEntry {
	id := ls.seq.Add(1)
	entry := LogEntry{
		ID:      id,
		Time:    time.Now().Local().Format("03:04:05 PM"),
		Message: message,
		Status:  status,
		Type:    eventType,
	}

	ls.mu.Lock()
	// Prepend newest first (matching frontend expectations)
	ls.entries = append([]LogEntry{entry}, ls.entries...)
	if len(ls.entries) > maxInMemoryLogs {
		ls.entries = ls.entries[:maxInMemoryLogs]
	}
	cb := ls.onAppend
	ls.mu.Unlock()

	if cb != nil {
		cb(entry)
	}

	// Persist asynchronously to MySQL
	if ls.db != nil {
		go func(e LogEntry, phone string) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := ls.db.ExecContext(ctx,
				`INSERT INTO wa_gateway_logs (event_type, status, target_phone, message, created_at) VALUES (?, ?, NULLIF(?, ''), ?, NOW())`,
				e.Type, e.Status, phone, e.Message,
			)
			if err != nil {
				slog.Debug("Failed to persist WA log to MySQL", "err", err)
			}
		}(entry, targetPhone)
	}

	return entry
}

func (ls *LogStore) List() []LogEntry {
	ls.mu.RLock()
	defer ls.mu.RUnlock()

	out := make([]LogEntry, len(ls.entries))
	copy(out, ls.entries)
	return out
}

// LogSummary returns DB stats for health/diagnostics
func (ls *LogStore) HealthStats() string {
	if ls.db == nil {
		return "memory-only"
	}
	return fmt.Sprintf("mysql (%d recent)", len(ls.List()))
}
