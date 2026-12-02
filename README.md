# WA_GO (High-Performance WhatsApp Gateway in Golang)

Gateway WhatsApp Multi-Device berbasis **Golang** (`go.mau.fi/whatsmeow`) yang dirancang khusus sebagai pengganti tahan banting untuk `whatsapp-gateway` (Node.js Baileys) di ekosistem **ND-Hotspot**.

---

## Arsitektur & Cara Kerja

1. **Hybrid Storage (Anti-Corrupt):**
   - **SQLite WAL (`data/wa_session.db` via Pure-Go `modernc.org/sqlite`):** Menyimpan state perangkat & kunci enkripsi Signal milik `whatsmeow` secara transaksional (*atomic*, tanpa folder ribuan file JSON yang gampang rusak).
   - **MySQL (`nd-hotspot-v2`):** Menyimpan riwayat aktivitas & log pengiriman pesan secara permanen ke tabel `wa_gateway_logs` (otomatis dibuat jika belum ada).
2. **Paced Worker Queue (`internal/wa/client.go`):**
   - Semua pesan keluar masuk ke antrean channel terurut (*buffered queue* 1000 slot) dengan jeda aman (`WA_SEND_DELAY_MS=350`) dan timeout 20 detik per pesan.
   - Cron billing jam 07.00 pagi tidak akan lagi membuat koneksi macet serentak atau `cURL error 28`.
3. **Zero-Downtime Internal Restart:**
   - Endpoint `POST /restart` memutus & menyambungkan ulang sesi WhatsApp di dalam proses yang sama tanpa mematikan HTTP/WebSocket server (`tidak ada EADDRINUSE / 502`).
4. **Native WebSocket Hub (`GET /ws`):**
   - Mengirim `status`, `qr` (Base64 PNG), `log`, `logs`, dan `analytics_updated` secara real-time tanpa HTTP polling berulang yang memicu error `429 Too Many Requests`.

---

## Endpoint HTTP (Drop-In API)

| Method | Path | Deskripsi |
|---|---|---|
| `GET` | `/health` | Cek status engine, status WA, dan koneksi MySQL |
| `GET` | `/status` | Status koneksi, QR Code Base64, dan 100 log terakhir |
| `POST` | `/restart` | Reconnect ulang sesi WhatsApp tanpa mematikan server |
| `POST` | `/reset-session` | Hapus sesi lama & hasilkan QR Code baru |
| `POST` | `/send-message` | Kirim pesan teks (`{ "number": "08...", "message": "..." }`) |
| `POST` | `/wa-notify` | Notifikasi voucher berhasil dibeli dari Laravel checkout |
| `POST` | `/broadcast-analytics` | Broadcast event `analytics_updated` ke WebSocket |
| `GET` | `/ws` | Koneksi WebSocket real-time |
