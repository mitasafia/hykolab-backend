// main.go
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/joho/godotenv"
	"github.com/rs/cors"

	// Gemini (legacy SDK; kalau mau, bisa migrasi ke googleapis/go-genai)
	"github.com/google/generative-ai-go/genai"
	"google.golang.org/api/option"
)

const (
	// MQTT broker (HiveMQ Cloud)
	host     = "e33091ffcac1497c816463edcb1a1759.s1.eu.hivemq.cloud"
	tlsPort  = 8883
	wsPort   = 8884
	username = "hykolab"
	password = "Hykolab01"

	clientID = "go-client-example-"
	topicSub = "hykolab/tank/01"
	topicPub = "hykolab/tank/01"
	qos      = 1
)

var (
	db           *sql.DB
	geminiClient *genai.Client
)

// ====================== Helpers ======================

// mask kredensial di log
func maskURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	user := u.User.Username()
	pass, _ := u.User.Password()
	if user != "" {
		user = "****"
	}
	if pass != "" {
		pass = "****"
	}
	u.User = url.UserPassword(user, pass)
	return u.String()
}

// Normalisasi DSN untuk pgx:
// - Pastikan scheme "postgres"
// - Pastikan sslmode=require
// - Tambahkan connect_timeout=60 jika belum ada
func normalizeDSN(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("env DATABASE_URL belum diset")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("format DATABASE_URL tidak valid: %w", err)
	}
	if u.Scheme == "postgresql" {
		u.Scheme = "postgres"
	}
	q := u.Query()
	if q.Get("sslmode") == "" {
		q.Set("sslmode", "require")
	}
	if q.Get("connect_timeout") == "" {
		q.Set("connect_timeout", "60")
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// ====================== PostgreSQL ======================

func initDB() (*sql.DB, error) {
	raw := os.Getenv("DATABASE_URL")
	dsn, err := normalizeDSN(raw)
	if err != nil {
		return nil, err
	}

	// Log tujuan koneksi (masked)
	if u, e := url.Parse(dsn); e == nil {
		log.Printf("PG → host: %s, db: %s, sslmode: %s", u.Host, strings.TrimPrefix(u.Path, "/"), u.Query().Get("sslmode"))
	} else {
		log.Printf("PG DSN: %s", maskURL(dsn))
	}

	dbc, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}

	// Pool tuning
	dbc.SetMaxOpenConns(10)
	dbc.SetMaxIdleConns(5)
	dbc.SetConnMaxLifetime(45 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Ping dengan retry kecil (Neon kadang cold start)
	var lastErr error
	for i := 1; i <= 3; i++ {
		if err := dbc.PingContext(ctx); err == nil {
			lastErr = nil
			break
		} else {
			lastErr = err
			time.Sleep(time.Duration(i) * time.Second)
		}
	}
	if lastErr != nil {
		return nil, fmt.Errorf("gagal konek ke PostgreSQL: %w", lastErr)
	}

	// Buat tabel + kolom recommendation_text jika belum ada
	_, err = dbc.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS tank_readings (
			id                  BIGSERIAL PRIMARY KEY,
			ts                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			topic               TEXT NOT NULL,
			volume_l            DOUBLE PRECISION,
			ph                  DOUBLE PRECISION,
			turbidity_ntu       DOUBLE PRECISION,
			recommendation_text TEXT,
			raw                 JSONB NOT NULL
		);
		ALTER TABLE tank_readings
		ADD COLUMN IF NOT EXISTS recommendation_text TEXT;
	`)
	if err != nil {
		return nil, fmt.Errorf("gagal membuat/migrasi tabel: %w", err)
	}

	return dbc, nil
}

// ====================== MQTT TLS/WS ======================

func buildTLSConfig() (*tls.Config, error) {
	rootCAs, err := x509.SystemCertPool()
	if err != nil {
		rootCAs = x509.NewCertPool()
	}
	return &tls.Config{RootCAs: rootCAs, InsecureSkipVerify: false}, nil
}

func connectTLS() (mqtt.Client, error) {
	broker := fmt.Sprintf("tls://%s:%d", host, tlsPort)
	opts := mqtt.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID(fmt.Sprintf("%s%d", clientID, time.Now().Unix()))
	opts.SetUsername(username)
	opts.SetPassword(password)
	opts.SetCleanSession(true)
	opts.SetKeepAlive(60 * time.Second)
	opts.SetPingTimeout(10 * time.Second)
	opts.SetAutoReconnect(true)
	opts.SetConnectTimeout(10 * time.Second)

	tlsCfg, err := buildTLSConfig()
	if err != nil {
		return nil, err
	}
	opts.SetTLSConfig(tlsCfg)

	opts.OnConnect = func(c mqtt.Client) { log.Println("Connected to broker (TLS).") }
	opts.OnConnectionLost = func(c mqtt.Client, err error) { log.Println("Connection lost:", err) }

	client := mqtt.NewClient(opts)
	token := client.Connect()
	if token.Wait() && token.Error() != nil {
		return nil, token.Error()
	}
	return client, nil
}

func connectWS() (mqtt.Client, error) {
	broker := fmt.Sprintf("wss://%s:%d/mqtt", host, wsPort)
	opts := mqtt.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID(fmt.Sprintf("%sws%d", clientID, time.Now().Unix()))
	opts.SetUsername(username)
	opts.SetPassword(password)
	opts.SetCleanSession(true)
	opts.SetKeepAlive(60 * time.Second)
	opts.SetPingTimeout(10 * time.Second)
	opts.SetAutoReconnect(true)
	opts.SetConnectTimeout(10 * time.Second)

	tlsCfg, err := buildTLSConfig()
	if err != nil {
		return nil, err
	}
	opts.SetTLSConfig(tlsCfg)

	opts.OnConnect = func(c mqtt.Client) { log.Println("Connected to broker (WebSocket TLS).") }
	opts.OnConnectionLost = func(c mqtt.Client, err error) { log.Println("Connection lost:", err) }

	client := mqtt.NewClient(opts)
	token := client.Connect()
	if token.Wait() && token.Error() != nil {
		return nil, token.Error()
	}
	return client, nil
}

// ====================== Payload ======================

type TankPayload struct {
	VolumeL      float64 `json:"volume_L"`
	PH           float64 `json:"ph"`
	TurbidityNTU float64 `json:"turbidity_ntu"`
}

// ====================== Gemini ======================

func initGemini() (*genai.Client, error) {
	key := os.Getenv("GOOGLE_API_KEY")
	if key == "" {
		return nil, errors.New("GOOGLE_API_KEY belum diset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c, err := genai.NewClient(ctx, option.WithAPIKey(key))
	if err != nil {
		return nil, err
	}
	return c, nil
}

func ruleBasedRecommendation(ph, ntu float64) string {
	// Threshold sederhana & aman (bukan penilaian untuk air minum).
	var kualitas, saran string

	switch {
	case ph >= 6.5 && ph <= 8.5 && ntu < 5:
		kualitas = "Kualitas air tergolong jernih (kekeruhan rendah) dan pH berada di kisaran netral–sedikit basa."
		saran = "Cocok untuk cuci tangan dan mencuci peralatan; untuk konsumsi tetap perlu disinfeksi/penyaringan tambahan sesuai standar setempat."
	case ntu < 10:
		kualitas = "Air cukup jernih dengan pH yang masih dapat diterima untuk penggunaan non-konsumsi."
		saran = "Sesuai untuk cuci tangan cepat, pel lantai, dan siram tanaman; tidak direkomendasikan untuk diminum."
	case ntu < 50:
		kualitas = "Kekeruhan sedang sehingga partikel tersuspensi masih terlihat, pH perlu dipantau."
		saran = "Lebih aman untuk siram tanaman/taman dan flushing toilet; hindari kontak langsung ke makanan atau luka."
	default:
		kualitas = "Kekeruhan tinggi sehingga air terlihat keruh; pH di luar rentang ideal dapat memperburuk korosi/iritasi."
		saran = "Batasi untuk keperluan non-kontak seperti cuci alat luar ruang atau praproses filtrasi; tidak cocok untuk higiene."
	}

	return kualitas + " " + saran
}

func generateRecommendation(ctx context.Context, ph, ntu float64) string {
	// Jika Gemini tidak tersedia → fallback.
	if geminiClient == nil {
		return ruleBasedRecommendation(ph, ntu)
	}

	model := geminiClient.GenerativeModel("gemini-flash-latest")
	prompt := fmt.Sprintf(
		`Anda adalah asisten kualitas air. Berdasarkan data: pH=%.2f dan kekeruhan=%.2f NTU.
Tulis TEPAT DUA kalimat berbahasa Indonesia:
1) ringkas penilaian kualitas air (hindari klaim "aman diminum");
2) saran penggunaan yang sesuai (misalnya cuci tangan, mencuci peralatan, siram tanaman, flushing toilet, dll).
Prioritaskan keselamatan; untuk konsumsi, sebutkan perlunya pengolahan sesuai standar jika relevan. Jangan tambah poin atau bullet.`, ph, ntu)

	resp, err := model.GenerateContent(ctx, genai.Text(prompt))
	if err != nil || len(resp.Candidates) == 0 || resp.Candidates[0].Content == nil {
		log.Printf("Gemini error: %v (pakai fallback)", err)
		return ruleBasedRecommendation(ph, ntu)
	}

	var b strings.Builder
	for _, p := range resp.Candidates[0].Content.Parts {
		if t, ok := p.(genai.Text); ok {
			b.WriteString(string(t))
		}
	}
	out := strings.TrimSpace(b.String())
	if out == "" || strings.Count(out, ".") == 0 {
		return ruleBasedRecommendation(ph, ntu)
	}
	return out
}

// ====================== SSE & HTTP API ======================

type sseClient chan string

var (
	sseClientsMu sync.Mutex
	sseClients   = map[sseClient]struct{}{}
)

func broadcastSSE(msg string) {
	sseClientsMu.Lock()
	defer sseClientsMu.Unlock()
	for ch := range sseClients {
		select {
		case ch <- msg:
		default:
		}
	}
}

func nullNumber(n sql.NullFloat64) string {
	if n.Valid {
		return fmt.Sprintf("%.3f", n.Float64)
	}
	return "null"
}
func nullString(s sql.NullString) string {
	if s.Valid {
		return s.String
	}
	return ""
}

func handleReadings(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}

	rows, err := db.QueryContext(ctx, `
        SELECT ts, topic, volume_l, ph, turbidity_ntu, recommendation_text
        FROM tank_readings
        ORDER BY ts DESC
        LIMIT $1`, limit)
	if err != nil {
		http.Error(w, "db error", http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte("["))
	first := true
	for rows.Next() {
		var ts time.Time
		var topic string
		var vol, ph, ntu sql.NullFloat64
		var reco sql.NullString
		if err := rows.Scan(&ts, &topic, &vol, &ph, &ntu, &reco); err != nil {
			continue
		}
		if !first {
			w.Write([]byte(","))
		} else {
			first = false
		}
		fmt.Fprintf(w, `{"ts":"%s","topic":%q,"volume_L":%s,"ph":%s,"turbidity_ntu":%s,"recommendation":%q}`,
			ts.Format(time.RFC3339), topic, nullNumber(vol), nullNumber(ph), nullNumber(ntu), nullString(reco))
	}
	w.Write([]byte("]"))
}

func handleLatest(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	var ts time.Time
	var topic string
	var vol, ph, ntu sql.NullFloat64
	var reco sql.NullString

	err := db.QueryRowContext(ctx, `
        SELECT ts, topic, volume_l, ph, turbidity_ntu, recommendation_text
        FROM tank_readings
        ORDER BY ts DESC
        LIMIT 1`).
		Scan(&ts, &topic, &vol, &ph, &ntu, &reco)
	if err != nil {
		http.Error(w, "no data", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"ts":"%s","topic":%q,"volume_L":%s,"ph":%s,"turbidity_ntu":%s,"recommendation":%q}`,
		ts.Format(time.RFC3339), topic, nullNumber(vol), nullNumber(ph), nullNumber(ntu), nullString(reco))
}

func handleStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(sseClient, 16)
	sseClientsMu.Lock()
	sseClients[ch] = struct{}{}
	sseClientsMu.Unlock()

	defer func() {
		sseClientsMu.Lock()
		delete(sseClients, ch)
		sseClientsMu.Unlock()
		close(ch)
	}()

	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()

	notify := r.Context().Done()
	for {
		select {
		case <-notify:
			return
		case msg := <-ch:
			fmt.Fprintf(w, "data: %s\n\n", msg)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		case <-ticker.C:
			// heartbeat
			fmt.Fprintf(w, ": ping\n\n")
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
	}
}

// ====================== Subscribe & Publish ======================

func subscribeAndPublish(client mqtt.Client) {
	msgHandler := func(c mqtt.Client, m mqtt.Message) {
		log.Printf("Received on %s: %s\n", m.Topic(), string(m.Payload()))

		var p TankPayload
		if err := json.Unmarshal(m.Payload(), &p); err != nil {
			log.Printf("⚠️ payload bukan JSON yang sesuai, dilewati: %v", err)
			return
		}

		// 1) Buat rekomendasi 2 kalimat (Gemini → fallback)
		ctxLLM, cancelLLM := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancelLLM()
		reco := generateRecommendation(ctxLLM, p.PH, p.TurbidityNTU)
		log.Println("📝 Rekomendasi:", reco)

		// 2) Simpan ke DB
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()

		_, err := db.ExecContext(ctx,
			`INSERT INTO tank_readings (ts, topic, volume_l, ph, turbidity_ntu, recommendation_text, raw)
             VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			time.Now().UTC(), m.Topic(), p.VolumeL, p.PH, p.TurbidityNTU, reco, string(m.Payload()),
		)
		if err != nil {
			log.Printf("❌ insert error: %v", err)
			return
		}
		log.Println("✅ data + rekomendasi tersimpan ke PostgreSQL")

		// 3) Publish rekomendasi ke topik khusus
		recoTopic := topicSub + "/recommendation" // "hykolab/tank/01/recommendation"
		tokenPub := c.Publish(recoTopic, qos, false, reco)
		tokenPub.Wait()
		if tokenPub.Error() != nil {
			log.Printf("Publish recommendation error: %v", tokenPub.Error())
		} else {
			log.Printf("Published recommendation to %s", recoTopic)
		}

		// 4) Broadcast ke SSE frontend
		evt := fmt.Sprintf(`{"topic":%q,"ph":%.3f,"turbidity_ntu":%.3f,"recommendation":%q,"ts":"%s"}`,
			m.Topic(), p.PH, p.TurbidityNTU, reco, time.Now().UTC().Format(time.RFC3339))
		broadcastSSE(evt)
	}

	if token := client.Subscribe(topicSub, qos, msgHandler); token.Wait() && token.Error() != nil {
		log.Println("Subscribe error:", token.Error())
		return
	}
	log.Println("Subscribed to", topicSub)

	// Optional: kirim pesan uji saat start
	if os.Getenv("PUBLISH_TEST") == "1" {
		testMsg := `{"volume_L":0.00, "ph":7.25, "turbidity_ntu":1.23}`
		token := client.Publish(topicPub, qos, false, testMsg)
		token.Wait()
		if token.Error() != nil {
			log.Println("Publish error:", token.Error())
		} else {
			log.Println("Published test JSON:", testMsg)
		}
	}
}

// ====================== main ======================

func getenvDefault(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	// 0) load .env (pakai Overload agar .env menimpa env Windows yang lama)
	if err := godotenv.Overload(); err != nil {
		log.Println("⚠️ Tidak menemukan file .env, pakai environment system kalau ada")
	}

	// Opsi paksa IPv4 kalau jaringan kamu bermasalah dengan IPv6:
	// set FORCED IPv4 via env: FORCE_IPV4=1
	if os.Getenv("FORCE_IPV4") == "1" {
		_ = os.Setenv("GODEBUG", "netdns=go,ipv6=0")
		log.Println("Networking: FORCE IPv4 enabled (GODEBUG=netdns=go,ipv6=0)")
	}

	// 1) init DB
	var err error
	db, err = initDB()
	if err != nil {
		log.Println("Failed to init DB:", err)
		return
	}
	defer db.Close()
	log.Println("PostgreSQL ready.")

	// 2) init Gemini (opsional)
	geminiClient, err = initGemini()
	if err != nil {
		log.Printf("⚠️  Gemini tidak aktif: %v (akan pakai fallback)", err)
	} else {
		log.Println("Gemini client ready.")
	}

	// 3) pilih mode MQTT
	mode := "tls"
	if len(os.Args) > 1 {
		mode = strings.ToLower(os.Args[1]) // "tls" atau "ws"
	}

	// 4) koneksi MQTT
	var client mqtt.Client
	if mode == "ws" {
		log.Println("Connecting using WebSocket TLS (wss)...")
		client, err = connectWS()
	} else {
		log.Println("Connecting using TLS TCP...")
		client, err = connectTLS()
	}
	if err != nil {
		log.Println("Failed to connect MQTT:", err)
		return
	}
	defer client.Disconnect(250)

	// 5) subscribe + pipeline
	subscribeAndPublish(client)

	// 6) HTTP API + CORS
	c := cors.New(cors.Options{
		AllowedOrigins:   []string{"http://localhost:3000"}, // ganti ke domain FE produksi kamu
		AllowedMethods:   []string{"GET", "OPTIONS"},
		AllowedHeaders:   []string{"*"},
		AllowCredentials: true,
	})
	mux := http.NewServeMux()
	mux.HandleFunc("/api/readings", handleReadings)
	mux.HandleFunc("/api/readings/latest", handleLatest)
	mux.HandleFunc("/api/stream", handleStream)

	srv := &http.Server{
		Addr:              ":" + getenvDefault("PORT", "8080"),
		Handler:           c.Handler(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// 7) start HTTP server
	go func() {
		log.Printf("HTTP API listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http error: %v", err)
		}
	}()

	// 8) graceful shutdown (CTRL+C)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Println("Waiting for messages & HTTP (CTRL+C to quit)...")
	<-ctx.Done()
	log.Println("Shutting down...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
