package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"wa-go/internal/config"
	"wa-go/internal/storage"
	"wa-go/internal/wa"
	"wa-go/internal/ws"
)

func main() {
	cfg := config.Load()

	var level slog.Level
	switch cfg.LogLevel {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})))

	printBanner(cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Initialize MySQL-backed LogStore (connects to Laravel's nd-hotspot-v2 DB)
	logStore := storage.NewLogStore(cfg.MySQLDSN())
	defer logStore.Close()

	// 2. Initialize WebSocket Hub & link real-time log broadcasting
	hub := ws.NewHub()
	logStore.SetOnAppend(func(entry storage.LogEntry) {
		hub.Broadcast("log", entry)
	})

	// 3. Initialize WhatsApp Manager (whatsmeow + SQLite WAL + paced worker queue)
	waMgr, err := wa.NewManager(cfg, logStore, hub)
	if err != nil {
		slog.Error("Failed to initialize WhatsApp Manager", "err", err)
		os.Exit(1)
	}
	defer waMgr.Stop()

	logStore.Add(fmt.Sprintf("WA_GO Engine siap pada %s:%d (Storage: %s)", cfg.HTTPHost, cfg.HTTPPort, logStore.HealthStats()), "info", "system", "")
	waMgr.Start(ctx)

	// 4. Start HTTP & WebSocket Server
	startHTTPServer(ctx, cfg, waMgr, logStore, hub)

	<-ctx.Done()
	slog.Info("WA_GO Engine stopped cleanly. Goodbye!")
}

func startHTTPServer(ctx context.Context, cfg *config.Config, waMgr *wa.Manager, logStore *storage.LogStore, hub *ws.Hub) {
	mux := http.NewServeMux()
	startedAt := time.Now()

	withCORS := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			origin := cfg.AllowedOrigins
			if origin == "" {
				origin = "*"
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next(w, r)
		}
	}

	requireAuth := func(next http.HandlerFunc) http.HandlerFunc {
		return withCORS(func(w http.ResponseWriter, r *http.Request) {
			if cfg.APIToken != "" {
				authHeader := r.Header.Get("Authorization")
				apiKey := r.Header.Get("X-API-Key")
				provided := ""
				if strings.HasPrefix(authHeader, "Bearer ") {
					provided = strings.TrimPrefix(authHeader, "Bearer ")
				} else if apiKey != "" {
					provided = apiKey
				}

				if subtle.ConstantTimeCompare([]byte(provided), []byte(cfg.APIToken)) != 1 {
					writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized: invalid API token"})
					return
				}
			}
			next(w, r)
		})
	}

	// 1. Health Check
	mux.HandleFunc("/health", withCORS(func(w http.ResponseWriter, r *http.Request) {
		status, _ := waMgr.Status()
		writeJSON(w, http.StatusOK, map[string]any{
			"status":          "ok",
			"engine":          "WA_GO",
			"wa_status":       status,
			"mysql_connected": logStore.MySQLConnected(),
			"ws_clients":      hub.ClientCount(),
			"uptime":          startedAt.Format(time.RFC3339),
		})
	}))

	// 2. Gateway Status (drop-in replacement for Node.js /status)
	mux.HandleFunc("/status", requireAuth(func(w http.ResponseWriter, r *http.Request) {
		status, qr := waMgr.Status()
		var qrOut any
		if qr != "" {
			qrOut = qr
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status": status,
			"qr":     qrOut,
			"logs":   logStore.List(),
			"engine": "WA_GO",
		})
	}))

	// 3. Internal Restart (Clean reconnect without killing process)
	mux.HandleFunc("/restart", requireAuth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed, use POST"})
			return
		}
		go func() {
			if err := waMgr.Restart(ctx); err != nil {
				slog.Warn("WA reconnect error", "err", err)
			}
		}()
		writeJSON(w, http.StatusOK, map[string]any{
			"success": true,
			"message": "Reconnecting WhatsApp session cleanly inside WA_GO...",
		})
	}))

	// 4. Reset Session (Logout device & force fresh QR)
	mux.HandleFunc("/reset-session", requireAuth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed, use POST"})
			return
		}
		go func() {
			if err := waMgr.ResetSession(ctx); err != nil {
				slog.Warn("WA reset-session error", "err", err)
			}
		}()
		writeJSON(w, http.StatusOK, map[string]any{
			"success": true,
			"message": "Session cleared, generating new QR Code...",
		})
	}))

	// 5. Send Text Message (drop-in replacement for Laravel WhatsAppService /send-message)
	mux.HandleFunc("/send-message", requireAuth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed, use POST"})
			return
		}

		var req struct {
			Number  string `json:"number"`
			Message string `json:"message"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON payload"})
			return
		}
		if strings.TrimSpace(req.Number) == "" || strings.TrimSpace(req.Message) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "number and message are required"})
			return
		}

		if err := waMgr.SendText(r.Context(), req.Number, req.Message); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": err.Error()})
			return
		}

		writeJSON(w, http.StatusOK, map[string]any{"success": true})
	}))

	// 6. Voucher Checkout Notification (drop-in replacement for /wa-notify)
	mux.HandleFunc("/wa-notify", requireAuth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed, use POST"})
			return
		}

		var req struct {
			Phone       string `json:"phone"`
			VoucherCode string `json:"voucher_code"`
			PlanName    string `json:"plan_name"`
			Amount      any    `json:"amount"`
			ExternalID  string `json:"external_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON payload"})
			return
		}

		logStore.Add(fmt.Sprintf("WA-Notify received: %s -> %s", req.ExternalID, req.Phone), "info", "bot", req.Phone)

		msg := fmt.Sprintf(
			"✅ *PEMBELIAN VOUCHER BERHASIL!*\n\n"+
				"Halo Pelanggan,\n"+
				"Terima kasih telah melakukan pembelian voucher internet di ND-Hotspot.\n\n"+
				"🎫 *Kode Voucher:* *%s*\n"+
				"📦 *Paket:* %s\n"+
				"💰 *Total:* Rp %v\n\n"+
				"*Cara Login:*\n"+
				"• Hubungkan perangkat ke WiFi *ND-Hotspot*\n"+
				"• Masukkan kode voucher di atas pada halaman login hotspot\n\n"+
				"Terima kasih telah berbelanja! 🙏",
			req.VoucherCode, req.PlanName, req.Amount,
		)

		if err := waMgr.SendText(r.Context(), req.Phone, msg); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": err.Error()})
			return
		}

		writeJSON(w, http.StatusOK, map[string]any{"success": true})
	}))

	// 7. Broadcast Loyalty Analytics (drop-in replacement for /broadcast-analytics)
	mux.HandleFunc("/broadcast-analytics", requireAuth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed, use POST"})
			return
		}
		var payload map[string]any
		_ = json.NewDecoder(r.Body).Decode(&payload)
		hub.Broadcast("analytics_updated", payload)
		writeJSON(w, http.StatusOK, map[string]any{"success": true, "broadcasted": true})
	}))

	// 8. Native WebSocket Stream (/ws)
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		hub.HandleWS(w, r, func() []ws.Message {
			status, qr := waMgr.Status()
			var qrOut any
			if qr != "" {
				qrOut = qr
			}
			return []ws.Message{
				{Event: "status", Data: status},
				{Event: "qr", Data: qrOut},
				{Event: "logs", Data: logStore.List()},
			}
		})
	})

	addr := fmt.Sprintf("%s:%d", cfg.HTTPHost, cfg.HTTPPort)
	srv := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	go func() {
		slog.Info("WA_GO HTTP & WebSocket server listening", "addr", "http://"+addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server error", "err", err)
		}
	}()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
}

func writeJSON(w http.ResponseWriter, statusCode int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(data)
}

func printBanner(cfg *config.Config) {
	fmt.Println(`
  ██╗    ██╗ █████╗      ██████╗  ██████╗ 
  ██║    ██║██╔══██╗    ██╔════╝ ██╔═══██╗
  ██║ █╗ ██║███████║    ██║  ███╗██║   ██║
  ██║███╗██║██╔══██║    ██║   ██║██║   ██║
  ╚███╔███╔╝██║  ██║██╗ ╚██████╔╝╚██████╔╝
   ╚══╝╚══╝ ╚═╝  ╚═╝╚═╝  ╚═════╝  ╚═════╝ 
         HIGH PERFORMANCE WHATSAPP ENGINE
	`)
	slog.Info("Configuration loaded",
		"http_addr", fmt.Sprintf("%s:%d", cfg.HTTPHost, cfg.HTTPPort),
		"db_name", cfg.DBDatabase,
		"sqlite_path", cfg.SQLitePath,
		"send_delay_ms", cfg.SendDelayMs,
	)
}
