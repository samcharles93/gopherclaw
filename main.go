package main

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed web/*
var webFS embed.FS

const (
	maxContextChars = 4000
	systemPrompt    = "You are a helpful, concise AI assistant. Use the provided conversation history to maintain context."
)

// --- Types & API Contracts ---

type ConversationMessage struct {
	ID        int64     `json:"id"`
	Role      string    `json:"role"`
	Content   string    `json:"content"`
	Timestamp time.Time `json:"timestamp"`
}

type Task struct {
	ID          int64         `json:"id"`
	ProjectID   sql.NullInt64 `json:"project_id"`
	Title       string        `json:"title"`
	Description string        `json:"description"`
	Status      string        `json:"status"`
	CreatedAt   time.Time     `json:"created_at"`
	UpdatedAt   time.Time     `json:"updated_at"`
}

type Project struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

type messageRequest struct {
	Text string `json:"text"`
}

type messageResponse struct {
	Response string `json:"response"`
}

type taskInput struct {
	Title       *string `json:"title"`
	Description *string `json:"description"`
	ProjectID   *int64  `json:"project_id"`
	Status      *string `json:"status"`
}

type projectInput struct {
	Name        string  `json:"name"`
	Description *string `json:"description"`
}

type providerConfig struct {
	Name    string   `json:"name"`
	Command string   `json:"command"`
	Model   string   `json:"model"`
	Args    []string `json:"args"`
	Reset   bool     `json:"reset,omitempty"`
}

// --- Database ---

type Database struct {
	db *sql.DB
}

func NewDatabase(filename string) (*Database, error) {
	if dir := path.Dir(filename); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("mkdir: %w", err)
		}
	}

	db, err := sql.Open("sqlite", filename)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA foreign_keys=ON;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			return nil, fmt.Errorf("pragma: %w", err)
		}
	}

	schema := []string{
		`CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY AUTOINCREMENT, role TEXT, content TEXT, timestamp DATETIME);`,
		`CREATE TABLE IF NOT EXISTS projects (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, description TEXT);`,
		`CREATE TABLE IF NOT EXISTS tasks (id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER, title TEXT, description TEXT, status TEXT, created_at DATETIME, updated_at DATETIME, FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE SET NULL);`,
	}
	for _, s := range schema {
		if _, err := db.Exec(s); err != nil {
			return nil, fmt.Errorf("schema: %w", err)
		}
	}

	return &Database{db: db}, nil
}

func (d *Database) Close() error { return d.db.Close() }

func (d *Database) AddMessage(ctx context.Context, role, content string) error {
	_, err := d.db.ExecContext(ctx, `INSERT INTO messages (role, content, timestamp) VALUES (?, ?, ?)`, role, content, time.Now().UTC())
	return err
}

func (d *Database) GetLastMessages(ctx context.Context, limit int) ([]ConversationMessage, error) {
	rows, err := d.db.QueryContext(ctx, `SELECT id, role, content, timestamp FROM messages ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	msgs := []ConversationMessage{}
	for rows.Next() {
		var m ConversationMessage
		if err := rows.Scan(&m.ID, &m.Role, &m.Content, &m.Timestamp); err != nil {
			return nil, err
		}
		msgs = append(msgs, m)
	}
	for i, j := 0, len(msgs)-1; i < j; i, j = i+1, j-1 {
		msgs[i], msgs[j] = msgs[j], msgs[i]
	}
	return msgs, rows.Err()
}

func (d *Database) GetMessages(ctx context.Context) ([]ConversationMessage, error) {
	rows, err := d.db.QueryContext(ctx, `SELECT id, role, content, timestamp FROM messages ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	msgs := []ConversationMessage{}
	for rows.Next() {
		var m ConversationMessage
		if err := rows.Scan(&m.ID, &m.Role, &m.Content, &m.Timestamp); err != nil {
			return nil, err
		}
		msgs = append(msgs, m)
	}
	return msgs, rows.Err()
}

func (d *Database) ClearMessages(ctx context.Context) error {
	_, err := d.db.ExecContext(ctx, `DELETE FROM messages`)
	return err
}

func (d *Database) ListTasks(ctx context.Context, pid *int64) ([]Task, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if pid != nil {
		rows, err = d.db.QueryContext(ctx, `SELECT id, project_id, title, description, status, created_at, updated_at FROM tasks WHERE project_id = ? ORDER BY id`, *pid)
	} else {
		rows, err = d.db.QueryContext(ctx, `SELECT id, project_id, title, description, status, created_at, updated_at FROM tasks ORDER BY id`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []Task
	for rows.Next() {
		var t Task
		if err := rows.Scan(&t.ID, &t.ProjectID, &t.Title, &t.Description, &t.Status, &t.CreatedAt, &t.UpdatedAt); err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

func (d *Database) CreateTask(ctx context.Context, title, desc string, pid *int64) (Task, error) {
	now := time.Now().UTC()
	res, err := d.db.ExecContext(ctx, `INSERT INTO tasks (project_id, title, description, status, created_at, updated_at) VALUES (?, ?, ?, 'pending', ?, ?)`, pid, title, desc, now, now)
	if err != nil {
		return Task{}, err
	}
	id, _ := res.LastInsertId()
	return Task{ID: id, Title: title, Description: desc, ProjectID: sql.NullInt64{Int64: getOrZero(pid), Valid: pid != nil}, Status: "pending", CreatedAt: now, UpdatedAt: now}, nil
}

func (d *Database) UpdateTask(ctx context.Context, id int64, title, desc, status *string) (Task, error) {
	set := make([]string, 0, 4)
	args := make([]any, 0, 5)
	if title != nil {
		set = append(set, "title = ?")
		args = append(args, *title)
	}
	if desc != nil {
		set = append(set, "description = ?")
		args = append(args, *desc)
	}
	if status != nil {
		set = append(set, "status = ?")
		args = append(args, *status)
	}
	if len(set) == 0 {
		return Task{}, errors.New("no fields to update")
	}

	set = append(set, "updated_at = ?")
	args = append(args, time.Now().UTC(), id)
	q := fmt.Sprintf("UPDATE tasks SET %s WHERE id = ?", strings.Join(set, ", "))
	if _, err := d.db.ExecContext(ctx, q, args...); err != nil {
		return Task{}, err
	}

	var t Task
	row := d.db.QueryRowContext(ctx, `SELECT id, project_id, title, description, status, created_at, updated_at FROM tasks WHERE id = ?`, id)
	err := row.Scan(&t.ID, &t.ProjectID, &t.Title, &t.Description, &t.Status, &t.CreatedAt, &t.UpdatedAt)
	return t, err
}

func (d *Database) DeleteTask(ctx context.Context, id int64) error {
	_, err := d.db.ExecContext(ctx, `DELETE FROM tasks WHERE id = ?`, id)
	return err
}

func (d *Database) GetTask(ctx context.Context, id int64) (Task, error) {
	var t Task
	row := d.db.QueryRowContext(ctx, `SELECT id, project_id, title, description, status, created_at, updated_at FROM tasks WHERE id = ?`, id)
	err := row.Scan(&t.ID, &t.ProjectID, &t.Title, &t.Description, &t.Status, &t.CreatedAt, &t.UpdatedAt)
	return t, err
}

func (d *Database) CreateProject(ctx context.Context, name, desc string) (Project, error) {
	res, err := d.db.ExecContext(ctx, `INSERT INTO projects (name, description) VALUES (?, ?)`, name, desc)
	if err != nil {
		return Project{}, err
	}
	id, _ := res.LastInsertId()
	return Project{ID: id, Name: name, Description: desc}, nil
}

func (d *Database) ListProjects(ctx context.Context) ([]Project, error) {
	rows, err := d.db.QueryContext(ctx, `SELECT id, name, description FROM projects ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var projs []Project
	for rows.Next() {
		var p Project
		if err := rows.Scan(&p.ID, &p.Name, &p.Description); err != nil {
			return nil, err
		}
		projs = append(projs, p)
	}
	return projs, rows.Err()
}

func getOrZero(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}

// --- Providers ---

type Provider interface {
	Ask(ctx context.Context, prompt string) (string, error)
	Config() providerConfig
}

type CLIProvider struct {
	cfg providerConfig
}

func (p *CLIProvider) Ask(ctx context.Context, prompt string) (string, error) {
	args := append([]string{}, p.cfg.Args...)
	if p.cfg.Model != "" {
		args = append(args, "--model", p.cfg.Model)
	}

	cmd := exec.CommandContext(ctx, p.cfg.Command, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return "", fmt.Errorf("stdin pipe: %w", err)
	}

	go func() {
		defer stdin.Close()
		fmt.Fprint(stdin, prompt)
	}()

	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s failed: %w (out: %s)", p.cfg.Name, err, string(out))
	}

	return p.cleanResponse(string(out)), nil
}

func (p *CLIProvider) Config() providerConfig { return p.cfg }

func (p *CLIProvider) cleanResponse(raw string) string {
	lines := strings.Split(raw, "\n")
	var actualResponse []string
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "mcp:") ||
			strings.Contains(trimmed, "---") ||
			strings.Contains(trimmed, "tokens used") ||
			strings.Contains(trimmed, "Reading prompt from stdin") {
			continue
		}
		if trimmed == "codex" || trimmed == "user" {
			continue
		}
		actualResponse = append(actualResponse, line)
	}
	return strings.TrimSpace(strings.Join(actualResponse, "\n"))
}

// --- Processor ---

type Query struct {
	Prompt string
	Reply  chan<- string
}

func startProcessor(ctx context.Context, db *Database, getProv func() Provider, queue <-chan Query) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case q, ok := <-queue:
				if !ok {
					return
				}

				if err := db.AddMessage(ctx, "user", q.Prompt); err != nil {
					slog.ErrorContext(ctx, "failed to save user message", "error", err)
				}

				history, _ := db.GetLastMessages(ctx, 10)
				var b strings.Builder
				fmt.Fprintf(&b, "System: %s\n\n", systemPrompt)

				var lines []string
				curChars := 0
				for i := len(history) - 1; i >= 0; i-- {
					m := history[i]
					role := "Assistant"
					if m.Role == "user" {
						role = "User"
					}
					line := fmt.Sprintf("%s: %s\n", role, m.Content)
					if curChars+len(line) > maxContextChars {
						break
					}
					lines = append(lines, line)
					curChars += len(line)
				}
				for i := len(lines) - 1; i >= 0; i-- {
					b.WriteString(lines[i])
				}
				fmt.Fprintf(&b, "User: %s", q.Prompt)

				p := getProv()
				cctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
				resp, err := p.Ask(cctx, b.String())
				cancel()

				if err != nil {
					slog.Error("provider failed", "error", err)
					resp = "I encountered an error processing your request."
				}
				_ = db.AddMessage(ctx, "assistant", resp)

				select {
				case q.Reply <- resp:
				default:
				}
			}
		}
	}()
}

// --- Rate Limiter ---

type RateLimiter struct {
	requestLimit int
	windowLength time.Duration
	latestWindow time.Time
	counters     map[uint64]int
	prevCounters map[uint64]int
	mu           sync.Mutex
}

func NewRateLimiter(limit int, window time.Duration) *RateLimiter {
	return &RateLimiter{
		requestLimit: limit,
		windowLength: window,
		counters:     make(map[uint64]int),
		prevCounters: make(map[uint64]int),
		latestWindow: time.Now().UTC().Truncate(window),
	}
}

func (rl *RateLimiter) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}

		host, _, _ := net.SplitHostPort(r.RemoteAddr)
		key := hashKey(canonicalizeIP(host))
		now := time.Now().UTC()
		currWin := now.Truncate(rl.windowLength)

		rl.mu.Lock()
		if currWin.After(rl.latestWindow) {
			rl.prevCounters = rl.counters
			rl.counters = make(map[uint64]int)
			rl.latestWindow = currWin
		}
		rl.counters[key]++
		currCount := rl.counters[key]
		prevCount := rl.prevCounters[key]
		rl.mu.Unlock()

		weight := float64(rl.windowLength-now.Sub(currWin)) / float64(rl.windowLength)
		if int(float64(currCount)+float64(prevCount)*weight) > rl.requestLimit {
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func canonicalizeIP(ip string) string {
	parsed := net.ParseIP(ip)
	if parsed == nil { return ip }
	if v4 := parsed.To4(); v4 != nil { return v4.String() }
	return parsed.Mask(net.CIDRMask(64, 128)).String()
}

func hashKey(key string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i]); h *= 1099511628211
	}
	return h
}

// --- Main ---

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	db, err := NewDatabase(getenv("DB_PATH", "gopherclaw.db"))
	if err != nil { log.Fatal(err) }

	var (
		mu sync.RWMutex
		p  Provider = &CLIProvider{cfg: providerConfig{
			Name:    getenv("PROVIDER", "anthropic"),
			Command: getenv("PROVIDER_CMD", "claude"),
			Model:   getenv("MODEL", ""),
			Args:    strings.Fields(getenv("PROVIDER_ARGS", "")),
		}}
	)

	getProv := func() Provider { mu.RLock(); defer mu.RUnlock(); return p }
	queue := make(chan Query, 32)
	ctx, cancel := context.WithCancel(context.Background())
	startProcessor(ctx, db, getProv, queue)

	mux := http.NewServeMux()

	// API Handlers
	mux.HandleFunc("POST /api/message", func(w http.ResponseWriter, r *http.Request) {
		var in messageRequest
		if err := decodeJSON(r, &in); err != nil || in.Text == "" {
			http.Error(w, "bad request", 400); return
		}
		reply := make(chan string, 1)
		queue <- Query{Prompt: in.Text, Reply: reply}
		writeJSON(w, 200, messageResponse{Response: <-reply})
	})

	mux.HandleFunc("GET /api/messages", func(w http.ResponseWriter, r *http.Request) {
		ms, _ := db.GetMessages(r.Context()); writeJSON(w, 200, ms)
	})

	mux.HandleFunc("DELETE /api/messages", func(w http.ResponseWriter, r *http.Request) {
		_ = db.ClearMessages(r.Context()); writeJSON(w, 200, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("GET /api/tasks", func(w http.ResponseWriter, r *http.Request) {
		var pid *int64
		if raw := r.URL.Query().Get("project_id"); raw != "" {
			if id, err := strconv.ParseInt(raw, 10, 64); err == nil { pid = &id }
		}
		ts, _ := db.ListTasks(r.Context(), pid); writeJSON(w, 200, ts)
	})

	mux.HandleFunc("POST /api/tasks", func(w http.ResponseWriter, r *http.Request) {
		var in taskInput
		_ = decodeJSON(r, &in)
		t, _ := db.CreateTask(r.Context(), getString(in.Title), getString(in.Description), in.ProjectID)
		writeJSON(w, 200, t)
	})

	mux.HandleFunc("PATCH /api/tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.ParseInt(r.PathValue("id"), 10, 64)
		var in taskInput
		_ = decodeJSON(r, &in)
		t, _ := db.UpdateTask(r.Context(), id, in.Title, in.Description, in.Status)
		writeJSON(w, 200, t)
	})

	mux.HandleFunc("DELETE /api/tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.ParseInt(r.PathValue("id"), 10, 64)
		_ = db.DeleteTask(r.Context(), id); writeJSON(w, 200, map[string]string{"status": "deleted"})
	})

	mux.HandleFunc("GET /api/projects", func(w http.ResponseWriter, r *http.Request) {
		ps, _ := db.ListProjects(r.Context()); writeJSON(w, 200, ps)
	})

	mux.HandleFunc("POST /api/projects", func(w http.ResponseWriter, r *http.Request) {
		var in projectInput
		_ = decodeJSON(r, &in)
		p, _ := db.CreateProject(r.Context(), in.Name, getString(in.Description))
		writeJSON(w, 200, p)
	})

	// Static & Middleware
	webRoot, _ := fs.Sub(webFS, "web")
	limiter := NewRateLimiter(100, 1*time.Minute)
	srv := &http.Server{
		Addr:    ":" + getenv("SERVICE_PORT", "8080"),
		Handler: limiter.Handler(serveWeb(webRoot, mux)),
	}

	go func() {
		slog.Info("listening", "addr", srv.Addr)
		_ = srv.ListenAndServe()
	}()

	sig := make(chan os.Signal, 1); signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM); <-sig
	cancel(); _ = srv.Shutdown(context.Background()); _ = db.Close()
}

// --- Helpers ---

func decodeJSON(r *http.Request, v any) error {
	defer r.Body.Close(); return json.NewDecoder(r.Body).Decode(v)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json"); w.WriteHeader(status); _ = json.NewEncoder(w).Encode(v)
}

func serveWeb(root fs.FS, mux *http.ServeMux) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") { mux.ServeHTTP(w, r); return }
		if r.URL.Path == "/" || !strings.ContainsRune(path.Base(r.URL.Path), '.') {
			http.ServeFileFS(w, r, root, "index.html"); return
		}
		http.FileServer(http.FS(root)).ServeHTTP(w, r)
	}
}

func getenv(k, d string) string {
	if v, ok := os.LookupEnv(k); ok { return v }; return d
}

func getString(p *string) string {
	if p == nil { return "" }; return *p
}