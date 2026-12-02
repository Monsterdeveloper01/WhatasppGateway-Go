package wa

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"

	"wa-go/internal/config"
	"wa-go/internal/storage"
	"wa-go/internal/ws"

	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"
)

type sendJob struct {
	to      types.JID
	phone   string
	text    string
	ctx     context.Context
	replyCh chan error
}

// Manager wraps whatsmeow.Client, SQLite session store, and a paced send queue
type Manager struct {
	cfg       *config.Config
	logs      *storage.LogStore
	hub       *ws.Hub
	sqliteDB  *sql.DB
	container *sqlstore.Container

	mu        sync.RWMutex
	client    *whatsmeow.Client
	status    string // "disconnected", "connected", "connecting"
	qrDataURL string
	queue     chan sendJob
	stopCh    chan struct{}
}

func NewManager(cfg *config.Config, logStore *storage.LogStore, hub *ws.Hub) (*Manager, error) {
	if err := os.MkdirAll(filepath.Dir(cfg.SQLitePath), 0755); err != nil {
		return nil, fmt.Errorf("failed to create sqlite data dir: %w", err)
	}

	dsn := fmt.Sprintf("file:%s?_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)", cfg.SQLitePath)
	sqliteDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open sqlite: %w", err)
	}

	// Single writer connection keeps SQLite WAL lock-free under concurrency
	sqliteDB.SetMaxOpenConns(1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	container := sqlstore.NewWithDB(sqliteDB, "sqlite", waLog.Noop)
	if err := container.Upgrade(ctx); err != nil {
		_ = sqliteDB.Close()
		return nil, fmt.Errorf("failed to upgrade whatsmeow sqlite schema: %w", err)
	}

	// Customize Linked Device label shown in WhatsApp Mobile app
	store.DeviceProps.Os = proto.String("ND-Hotspot Go")

	m := &Manager{
		cfg:       cfg,
		logs:      logStore,
		hub:       hub,
		sqliteDB:  sqliteDB,
		container: container,
		status:    "disconnected",
		queue:     make(chan sendJob, 1000),
		stopCh:    make(chan struct{}),
	}

	return m, nil
}

func (m *Manager) Start(ctx context.Context) {
	go m.sendWorker(ctx)
	go func() {
		if err := m.connectInternal(ctx); err != nil {
			slog.Warn("Initial WhatsApp connect warning", "err", err)
		}
	}()
}

func (m *Manager) Stop() {
	close(m.stopCh)
	m.mu.Lock()
	cli := m.client
	m.mu.Unlock()
	if cli != nil {
		cli.Disconnect()
	}
	if m.sqliteDB != nil {
		_ = m.sqliteDB.Close()
	}
}

func (m *Manager) Status() (string, string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.status, m.qrDataURL
}

func (m *Manager) setStatus(status, qr string) {
	m.mu.Lock()
	m.status = status
	m.qrDataURL = qr
	m.mu.Unlock()

	if m.hub != nil {
		m.hub.Broadcast("status", status)
		m.hub.Broadcast("qr", qr)
	}
}

func (m *Manager) connectInternal(ctx context.Context) error {
	m.mu.Lock()
	if m.client != nil {
		m.client.Disconnect()
		m.client = nil
	}
	m.status = "connecting"
	m.mu.Unlock()

	deviceStore, err := m.container.GetFirstDevice(ctx)
	if err != nil {
		m.setStatus("disconnected", "")
		m.logs.Add(fmt.Sprintf("Gagal membaca device store: %v", err), "error", "system", "")
		return err
	}

	client := whatsmeow.NewClient(deviceStore, waLog.Noop)
	client.AddEventHandler(func(evt any) {
		m.handleEvent(ctx, evt)
	})

	m.mu.Lock()
	m.client = client
	m.mu.Unlock()

	if client.Store.ID == nil {
		// Not logged in yet -> stream QR codes
		qrChan, err := client.GetQRChannel(ctx)
		if err != nil {
			m.setStatus("disconnected", "")
			m.logs.Add(fmt.Sprintf("Gagal inisialisasi QR channel: %v", err), "error", "system", "")
			return err
		}

		if err := client.Connect(); err != nil {
			m.setStatus("disconnected", "")
			m.logs.Add(fmt.Sprintf("Gagal menghubungkan ke WhatsApp: %v", err), "error", "system", "")
			return err
		}

		go func() {
			for item := range qrChan {
				switch item.Event {
				case "code":
					png, encErr := qrcode.Encode(item.Code, qrcode.Medium, 256)
					if encErr != nil {
						m.logs.Add(fmt.Sprintf("Gagal encode QR PNG: %v", encErr), "error", "system", "")
						continue
					}
					dataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
					m.setStatus("disconnected", dataURL)
					m.logs.Add("QR Code baru dihasilkan, silakan scan melalui Admin Panel.", "info", "system", "")
				case "timeout":
					m.setStatus("disconnected", "")
					m.logs.Add("QR Code kedaluwarsa, silakan klik Restart Gateway untuk membuat QR baru.", "error", "system", "")
				case "success":
					m.logs.Add("Pairing QR berhasil! Menyinkronkan sesi...", "success", "system", "")
				}
			}
		}()
	} else {
		m.logs.Add("Menghubungkan kembali dengan sesi WhatsApp tersimpan...", "info", "system", "")
		if err := client.Connect(); err != nil {
			m.setStatus("disconnected", "")
			m.logs.Add(fmt.Sprintf("Gagal menyambung ulang ke WhatsApp: %v", err), "error", "system", "")
			return err
		}
	}

	return nil
}

func (m *Manager) handleEvent(ctx context.Context, evt any) {
	switch v := evt.(type) {
	case *events.Connected:
		m.setStatus("connected", "")
		m.logs.Add("WhatsApp Berhasil Terhubung! (Engine: WA_GO)", "success", "system", "")
	case *events.Disconnected:
		m.setStatus("disconnected", "")
		m.logs.Add("Koneksi terputus dari server WhatsApp. Whatsmeow auto-reconnect aktif...", "error", "system", "")
	case *events.StreamReplaced:
		m.setStatus("disconnected", "")
		m.logs.Add("Sesi WhatsApp digantikan di tempat lain (Stream Replaced).", "error", "system", "")
	case *events.LoggedOut:
		m.setStatus("disconnected", "")
		reason := v.PermanentDisconnectDescription()
		m.logs.Add(fmt.Sprintf("Perangkat di-logout dari HP (%s). Mereset sesi untuk QR baru...", reason), "error", "system", "")

		go func() {
			m.mu.RLock()
			cli := m.client
			m.mu.RUnlock()
			if cli != nil && cli.Store != nil {
				delCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = cli.Store.Delete(delCtx)
				cancel()
			}
			time.Sleep(1500 * time.Millisecond)
			_ = m.connectInternal(ctx)
		}()
	}
}

func (m *Manager) Restart(ctx context.Context) error {
	m.logs.Add("Memulai ulang koneksi WhatsApp secara internal...", "info", "system", "")
	m.setStatus("disconnected", "")
	return m.connectInternal(ctx)
}

func (m *Manager) ResetSession(ctx context.Context) error {
	m.logs.Add("Menghapus sesi WhatsApp lama untuk scan QR ulang...", "info", "system", "")
	m.mu.RLock()
	cli := m.client
	m.mu.RUnlock()

	if cli != nil {
		if cli.IsLoggedIn() {
			_ = cli.Logout(ctx)
		} else {
			cli.Disconnect()
		}
		if cli.Store != nil {
			_ = cli.Store.Delete(ctx)
		}
	}
	return m.connectInternal(ctx)
}

// NormalizePhone converts Indonesian numbers ("08...", "8...") to international "628..."
func NormalizePhone(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, "@") {
		return trimmed
	}

	var b strings.Builder
	for _, r := range trimmed {
		if unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	digits := b.String()
	if digits == "" {
		return ""
	}
	if strings.HasPrefix(digits, "0") {
		digits = "62" + digits[1:]
	} else if !strings.HasPrefix(digits, "62") {
		digits = "62" + digits
	}
	return digits
}

// ParseTargetJID builds a valid WhatsApp JID from normalized phone or JID string
func ParseTargetJID(raw string) (types.JID, string, error) {
	norm := NormalizePhone(raw)
	if norm == "" {
		return types.JID{}, "", errors.New("nomor tujuan tidak valid")
	}
	if strings.Contains(norm, "@") {
		jid, err := types.ParseJID(norm)
		return jid, norm, err
	}
	return types.NewJID(norm, types.DefaultUserServer), norm, nil
}

// SendText queues a message and waits for delivery acknowledgment (up to ctx deadline)
func (m *Manager) SendText(ctx context.Context, rawPhone, text string) error {
	m.mu.RLock()
	st := m.status
	m.mu.RUnlock()

	if st != "connected" {
		return errors.New("WhatsApp not connected")
	}

	jid, cleanPhone, err := ParseTargetJID(rawPhone)
	if err != nil {
		return err
	}

	replyCh := make(chan error, 1)
	job := sendJob{
		to:      jid,
		phone:   cleanPhone,
		text:    text,
		ctx:     ctx,
		replyCh: replyCh,
	}

	select {
	case m.queue <- job:
	case <-ctx.Done():
		return ctx.Err()
	default:
		return errors.New("antrean pengiriman WA penuh")
	}

	select {
	case err := <-replyCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) sendWorker(ctx context.Context) {
	delay := time.Duration(m.cfg.SendDelayMs) * time.Millisecond
	if delay < 100*time.Millisecond {
		delay = 350 * time.Millisecond
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case job := <-m.queue:
			err := m.executeSend(job)
			job.replyCh <- err

			// Pacing between messages prevents cron burst congestion
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			case <-m.stopCh:
				return
			}
		}
	}
}

func (m *Manager) executeSend(job sendJob) error {
	m.mu.RLock()
	cli := m.client
	st := m.status
	m.mu.RUnlock()

	if cli == nil || st != "connected" || !cli.IsConnected() {
		return errors.New("WhatsApp not connected")
	}

	sendCtx, cancel := context.WithTimeout(job.ctx, 20*time.Second)
	defer cancel()

	_, err := cli.SendMessage(sendCtx, job.to, &waE2E.Message{
		Conversation: proto.String(job.text),
	})
	if err != nil {
		m.logs.Add(fmt.Sprintf("Gagal mengirim pesan ke %s: %v", job.phone, err), "error", "message", job.phone)
		return err
	}

	m.logs.Add(fmt.Sprintf("Pesan berhasil dikirim ke %s", job.phone), "success", "message", job.phone)
	return nil
}
