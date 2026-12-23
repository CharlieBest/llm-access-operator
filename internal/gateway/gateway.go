// Package gateway enforces who may call which model, how fast, and for how much.
package gateway

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/CharlieBest/llm-access-operator/internal/contract"
)

const maxBody = 32 << 20

type tenant struct {
	contract.Tenant
	models map[string]bool
}

type access struct {
	tenant  *tenant
	expires *time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

type Gateway struct {
	Client   *http.Client
	Now      func() time.Time
	instance string

	mu       sync.Mutex
	models   map[string]contract.Model
	keys     map[string]access // key hash → who
	period   string
	spent    map[string]int64 // this process, this period
	reserved map[string]int64 // requests in flight
	buckets  map[string]*bucket
	requests map[string]int64 // outcome → count, for metrics
}

func New() *Gateway {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return &Gateway{Client: &http.Client{Timeout: 10 * time.Minute}, Now: time.Now, instance: hex.EncodeToString(b),
		spent: map[string]int64{}, reserved: map[string]int64{}, buckets: map[string]*bucket{}, requests: map[string]int64{}}
}

// Load swaps in a new config. Counters are kept.
func (g *Gateway) Load(raw []byte) error {
	var c contract.Config
	if err := json.Unmarshal(raw, &c); err != nil {
		return err
	}
	keys := map[string]access{}
	for _, t := range c.Tenants {
		x := &tenant{Tenant: t, models: map[string]bool{}}
		for _, m := range t.Models {
			x.models[m] = true
		}
		for _, k := range t.Keys {
			keys[k.Hash] = access{x, k.Expires}
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.models, g.keys = c.Models, keys
	return nil
}

// Watch reloads the file when it changes. A bad file is reported and the last good
// config stays, so a mistake cannot cut everyone off.
func (g *Gateway) Watch(ctx context.Context, path string, every time.Duration) {
	var last []byte
	for {
		raw, err := os.ReadFile(path)
		if err != nil {
			log.Printf("config: %v", err)
		} else if !bytes.Equal(raw, last) {
			if err := g.Load(raw); err != nil {
				log.Printf("config not loaded, keeping the previous one: %v", err)
			} else {
				log.Print("config loaded")
			}
			last = raw
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

type apiError struct {
	status     int
	code, text string
	retryAfter string
}

func (g *Gateway) fail(w http.ResponseWriter, e apiError) {
	g.count(e.code)
	w.Header().Set("Content-Type", "application/json")
	if e.retryAfter != "" {
		w.Header().Set("Retry-After", e.retryAfter)
	}
	w.WriteHeader(e.status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": e.code, "message": e.text}})
}

func (g *Gateway) count(outcome string) {
	g.mu.Lock()
	g.requests[outcome]++
	g.mu.Unlock()
}

// roll starts a new month. Callers hold mu.
func (g *Gateway) roll() {
	if p := contract.Period(g.Now()); p != g.period {
		g.period, g.spent = p, map[string]int64{}
	}
}

// total is everything the tenant spent this month, whichever process served it. Callers hold mu.
func (g *Gateway) total(t *tenant) int64 {
	n := g.spent[t.ID]
	if t.Spent.Period == g.period {
		n += t.Spent.BaseMicro
		if t.Spent.Instance != g.instance {
			n += t.Spent.InstanceMicro
		}
	}
	return n
}

func (g *Gateway) who(r *http.Request) (*tenant, *apiError) {
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	a, known := g.keys[contract.Hash(key)]
	if !ok || !known || (a.expires != nil && !g.Now().Before(*a.expires)) {
		return nil, &apiError{status: 401, code: "invalid_key", text: "unknown or expired key"}
	}
	return a.tenant, nil
}

// admit does every check and reserves the most the request could cost, all under one
// lock, so parallel requests cannot slip past the budget together.
func (g *Gateway) admit(r *http.Request, req *request) (*tenant, contract.Model, int64, *apiError) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.roll()
	t, e := g.who(r)
	if e != nil {
		return nil, contract.Model{}, 0, e
	}
	m, ok := g.models[req.model]
	if !ok || !t.models[req.model] {
		return nil, m, 0, &apiError{status: 403, code: "model_not_granted",
			text: fmt.Sprintf("%s has no access to model %q", t.ID, req.model)}
	}
	hold := m.Cost(req.estIn, req.maxOut(m))
	left := t.BudgetMicro - g.total(t) - g.reserved[t.ID]
	if hold > left {
		// 402, because SDKs retry 429 and would hammer a budget that will not come back.
		return nil, m, 0, &apiError{status: 402, code: "budget_exceeded", text: fmt.Sprintf(
			"request could cost $%s, $%s of this month's budget is left. Lower max_tokens or ask for more budget",
			USD(hold), USD(max(left, 0)))}
	}
	now, b := g.Now(), g.buckets[t.ID]
	rate := float64(t.RPM) / 60
	if b == nil {
		b = &bucket{float64(t.RPM), now}
		g.buckets[t.ID] = b
	}
	b.tokens = min(float64(t.RPM), b.tokens+now.Sub(b.last).Seconds()*rate)
	b.last = now
	if b.tokens < 1 {
		return nil, m, 0, &apiError{status: 429, code: "rate_limited", text: fmt.Sprintf("limit is %d requests a minute", t.RPM),
			retryAfter: fmt.Sprint(int((1-b.tokens)/rate) + 1)}
	}
	b.tokens--
	g.reserved[t.ID] += hold
	return t, m, hold, nil
}

func (g *Gateway) settle(t *tenant, hold, cost int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.roll()
	g.reserved[t.ID] -= hold
	if g.reserved[t.ID] <= 0 {
		delete(g.reserved, t.ID)
	}
	g.spent[t.ID] += cost
}

type request struct {
	fields    map[string]json.RawMessage
	model     string
	stream    bool
	wantUsage bool // the caller asked for the usage chunk itself
	estIn     int64
	limit, n  int64
}

func (r *request) maxOut(m contract.Model) int64 {
	out := r.limit
	if out <= 0 {
		out = m.MaxOutputTokens
	}
	return out * max(r.n, 1)
}

func parse(raw []byte) (*request, error) {
	var h struct {
		Model   string `json:"model"`
		Stream  bool   `json:"stream"`
		Max     int64  `json:"max_tokens"`
		MaxNew  int64  `json:"max_completion_tokens"`
		N       int64  `json:"n"`
		Options struct {
			Usage bool `json:"include_usage"`
		} `json:"stream_options"`
	}
	r := &request{}
	if err := json.Unmarshal(raw, &r.fields); err != nil || r.fields == nil {
		return nil, errors.New("body must be a JSON object")
	}
	if err := json.Unmarshal(raw, &h); err != nil {
		return nil, fmt.Errorf("bad request: %w", err)
	}
	const huge = 10_000_000 // keeps the cost arithmetic far from overflow
	if h.Max < 0 || h.MaxNew < 0 || h.N < 0 || h.Max > huge || h.MaxNew > huge || h.N > 128 {
		return nil, errors.New("max_tokens or n is out of range")
	}
	r.model, r.stream, r.wantUsage, r.n = h.Model, h.Stream, h.Options.Usage, h.N
	r.limit = max(h.Max, h.MaxNew)
	r.estIn = int64(len(raw)/3) + 1 // on the high side for English, which is the safe side
	return r, nil
}

func (r *request) upstream(m contract.Model) []byte {
	out := make(map[string]json.RawMessage, len(r.fields)+1)
	for k, v := range r.fields {
		out[k] = v
	}
	out["model"], _ = json.Marshal(m.UpstreamModel)
	if r.stream { // without this a stream does not say what it cost
		out["stream_options"] = json.RawMessage(`{"include_usage":true}`)
	}
	b, _ := json.Marshal(out)
	return b
}

func (g *Gateway) chat(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		g.fail(w, apiError{status: 413, code: "bad_request", text: "body is too large or was cut off"})
		return
	}
	req, err := parse(raw)
	if err != nil {
		g.fail(w, apiError{status: 400, code: "bad_request", text: err.Error()})
		return
	}
	t, m, hold, e := g.admit(r, req)
	if e != nil {
		g.fail(w, *e)
		return
	}
	var cost int64
	defer func() { g.settle(t, hold, cost) }()

	up, err := http.NewRequestWithContext(r.Context(), http.MethodPost, strings.TrimSuffix(m.BaseURL, "/")+"/chat/completions",
		bytes.NewReader(req.upstream(m)))
	if err != nil {
		g.fail(w, apiError{status: 502, code: "upstream_error", text: "bad upstream address"})
		return
	}
	// The caller's own headers, and so its key, stop here.
	up.Header.Set("Content-Type", "application/json")
	if m.APIKey != "" {
		up.Header.Set("Authorization", "Bearer "+m.APIKey)
	}
	resp, err := g.Client.Do(up)
	if err != nil {
		g.fail(w, apiError{status: 502, code: "upstream_error", text: "the model provider could not be reached"})
		return
	}
	defer resp.Body.Close()
	for _, h := range []string{"Content-Type", "Retry-After"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if resp.StatusCode >= 400 {
		_, _ = io.Copy(w, resp.Body)
		g.count("upstream_error")
		return // providers do not charge for errors
	}
	var u *tokens
	var seen int64
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		u, seen = relayStream(w, resp.Body, req.wantUsage)
	} else {
		body, _ := io.ReadAll(resp.Body)
		_, _ = w.Write(body)
		var v struct {
			Usage *tokens `json:"usage"`
		}
		_ = json.Unmarshal(body, &v)
		u, seen = v.Usage, int64(len(body)/3)
	}
	if u != nil {
		cost = m.Cost(u.In, u.Out)
	} else { // cut off, or a provider that does not report: charge an estimate, not nothing
		cost = min(hold, m.Cost(req.estIn, seen))
	}
	g.count("ok")
}

type tokens struct {
	In  int64 `json:"prompt_tokens"`
	Out int64 `json:"completion_tokens"`
}

// relayStream passes events on as they arrive. It returns the usage and a rough output
// token count (providers send about one token per event). The usage-only event is hidden
// from callers who did not ask for it, as some break on an empty choices list.
func relayStream(w http.ResponseWriter, src io.Reader, wantUsage bool) (*tokens, int64) {
	rc := http.NewResponseController(w)
	r := bufio.NewReaderSize(src, 64<<10)
	var usage *tokens
	var events int64
	skipBlank := false
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			show := true
			if data, ok := bytes.CutPrefix(line, []byte("data:")); ok {
				var v struct {
					Choices []json.RawMessage `json:"choices"`
					Usage   *tokens           `json:"usage"`
				}
				if json.Unmarshal(bytes.TrimSpace(data), &v) == nil {
					if v.Usage != nil {
						usage = v.Usage
						show = wantUsage || len(v.Choices) > 0
					}
					events++
				}
				skipBlank = !show
			} else if skipBlank && len(bytes.TrimSpace(line)) == 0 {
				show, skipBlank = false, false
			}
			if show {
				if _, werr := w.Write(line); werr != nil {
					return usage, events
				}
				if len(bytes.TrimSpace(line)) == 0 {
					_ = rc.Flush()
				}
			}
		}
		if err != nil {
			_ = rc.Flush()
			return usage, events
		}
	}
}

func (g *Gateway) list(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	t, e := g.who(r)
	data := []map[string]string{}
	if e == nil {
		for _, m := range t.Models {
			if _, ok := g.models[m]; ok {
				data = append(data, map[string]string{"id": m, "object": "model"})
			}
		}
	}
	g.mu.Unlock()
	if e != nil {
		g.fail(w, *e)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

// Handler is the public API.
func (g *Gateway) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /v1/chat/completions", g.chat)
	m.HandleFunc("GET /v1/models", g.list)
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	return m
}

// Admin belongs on a separate port that only the operator and Prometheus can reach.
func (g *Gateway) Admin() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /usage", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(g.Report())
	})
	m.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		rep := g.Report()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintln(w, "# TYPE llm_gateway_requests_total counter")
		g.mu.Lock()
		for _, k := range sorted(g.requests) {
			fmt.Fprintf(w, "llm_gateway_requests_total{outcome=%q} %d\n", k, g.requests[k])
		}
		g.mu.Unlock()
		fmt.Fprintln(w, "# TYPE llm_gateway_spend_usd gauge")
		for _, k := range sorted(rep.Micro) {
			fmt.Fprintf(w, "llm_gateway_spend_usd{tenant=%q} %s\n", k, USD(rep.Micro[k]))
		}
	})
	return m
}

func (g *Gateway) Report() contract.Report {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.roll()
	r := contract.Report{Instance: g.instance, Period: g.period, Micro: map[string]int64{}}
	for k, v := range g.spent {
		r.Micro[k] = v
	}
	return r
}

func sorted(m map[string]int64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// USD prints millionths of a dollar exactly, e.g. 1500000 → 1.50.
func USD(micro int64) string {
	s := fmt.Sprintf("%d.%06d", micro/1_000_000, micro%1_000_000)
	for strings.HasSuffix(s, "0") && len(s)-strings.Index(s, ".") > 3 {
		s = s[:len(s)-1]
	}
	return s
}
