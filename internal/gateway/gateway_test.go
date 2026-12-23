package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CharlieBest/llm-access-operator/internal/contract"
)

type rig struct {
	*Gateway
	url  string
	last map[string]any // what the provider received
	auth string
	now  time.Time
}

func setup(t *testing.T, budget int64, rpm int, spent contract.Spent, answer http.HandlerFunc) *rig {
	t.Helper()
	r := &rig{Gateway: New(), now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	r.Now = func() time.Time { return r.now }
	var mu sync.Mutex
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		b, _ := io.ReadAll(q.Body)
		mu.Lock()
		r.last = nil
		_ = json.Unmarshal(b, &r.last)
		r.auth = q.Header.Get("Authorization")
		mu.Unlock()
		answer(w, q)
	}))
	t.Cleanup(up.Close)
	old := r.now.Add(time.Hour)
	// $1 per million tokens both ways: one token costs one micro-dollar.
	m := contract.Model{BaseURL: up.URL + "/v1", UpstreamModel: "real-name", APIKey: "provider-key",
		InMicroPerMTok: 1_000_000, OutMicroPerMTok: 1_000_000, MaxOutputTokens: 1000}
	raw, _ := json.Marshal(contract.Config{Models: map[string]contract.Model{"small": m, "large": m},
		Tenants: []contract.Tenant{{ID: "a/b", Models: []string{"small"}, BudgetMicro: budget, RPM: rpm, Spent: spent,
			Keys: []contract.Key{{Hash: contract.Hash("k")}, {Hash: contract.Hash("old"), Expires: &old}}}}})
	if err := r.Load(raw); err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(r.Handler())
	t.Cleanup(s.Close)
	r.url = s.URL
	return r
}

func (r *rig) ask(t *testing.T, key, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest("POST", r.url+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func used(in, out int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"usage":{"prompt_tokens":%d,"completion_tokens":%d}}`, in, out)
	}
}

const small = `{"model":"small","max_tokens":100,"messages":[]}`

func TestKeysAndModels(t *testing.T) {
	r := setup(t, 1e6, 100, contract.Spent{}, used(10, 5))
	for _, x := range []struct {
		key, body string
		want      int
	}{
		{"k", small, 200}, {"old", small, 200}, {"nope", small, 401}, {"", small, 401},
		{"k", `{"model":"large"}`, 403}, {"k", `{"model":"unknown"}`, 403},
		{"k", `[]`, 400}, {"k", `{"model":"small","max_tokens":-5}`, 400}, {"k", `{"model":"small","n":100000}`, 400},
	} {
		if got, b := r.ask(t, x.key, x.body); got != x.want {
			t.Errorf("%s %s: got %d %s", x.key, x.body, got, b)
		}
	}
	if r.auth != "Bearer provider-key" || r.last["model"] != "real-name" {
		t.Errorf("provider saw %q %v", r.auth, r.last["model"])
	}
	if got := r.Report().Micro["a/b"]; got != 30 {
		t.Errorf("two answers of 15 tokens should cost 30, got %d", got)
	}
	r.now = r.now.Add(time.Hour)
	if got, _ := r.ask(t, "old", small); got != 401 {
		t.Error("the old key must stop working when its grace period ends")
	}
}

func TestBudgetCannotBeOverrunInParallel(t *testing.T) {
	var served atomic.Int32
	release := make(chan struct{})
	r := setup(t, 1000, 1000, contract.Spent{}, func(w http.ResponseWriter, q *http.Request) {
		served.Add(1)
		<-release // hold every request open, so none has been charged yet
		used(16, 100)(w, q)
	})
	codes := make(chan int, 50)
	for i := 0; i < 50; i++ {
		go func() { c, _ := r.ask(t, "k", small); codes <- c }()
	}
	count := map[int]int{}
	for i := 0; i < 50; i++ {
		if i == 42 { // 1000 / (16 estimated in + 100 out) = 8 fit, the other 42 are refused at once
			close(release)
		}
		count[<-codes]++
	}
	if count[200] != 8 || count[402] != 42 || served.Load() != 8 {
		t.Errorf("%v, provider served %d", count, served.Load())
	}
	if got := r.Report().Micro["a/b"]; got > 1000 {
		t.Errorf("spent %d of 1000", got)
	}
}

func TestReservationIsGivenBack(t *testing.T) {
	fail := true
	r := setup(t, 200, 100, contract.Spent{}, func(w http.ResponseWriter, q *http.Request) {
		if fail {
			w.WriteHeader(500)
			return
		}
		used(1, 1)(w, q)
	})
	for i := 0; i < 5; i++ {
		if c, _ := r.ask(t, "k", small); c != 500 {
			t.Fatalf("got %d", c)
		}
	}
	fail = false
	if c, _ := r.ask(t, "k", small); c != 200 || r.Report().Micro["a/b"] != 2 {
		t.Errorf("failed requests must not use up budget: %d %v", c, r.Report())
	}
}

func TestEarlierSpendCountsOnceAndResetsMonthly(t *testing.T) {
	r := setup(t, 1000, 100, contract.Spent{Period: "2026-12", Instance: "earlier", InstanceMicro: 300, BaseMicro: 650}, used(1, 1))
	if c, b := r.ask(t, "k", small); c != 402 || !strings.Contains(b, "$0.00005 of") {
		t.Errorf("950 of 1000 is already spent, a 116 request must be refused: %d %s", c, b)
	}
	r.now = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	if c, _ := r.ask(t, "k", small); c != 200 {
		t.Error("a new month starts a new budget")
	}
	if rep := r.Report(); rep.Period != "2027-01" || rep.Micro["a/b"] != 2 {
		t.Errorf("%+v", rep)
	}
	// Our own numbers coming back through the config must not be added again.
	r.mu.Lock()
	defer r.mu.Unlock()
	me := &tenant{Tenant: contract.Tenant{ID: "a/b", Spent: contract.Spent{Period: "2027-01", Instance: r.instance, InstanceMicro: 2, BaseMicro: 7}}}
	if got := r.total(me); got != 9 {
		t.Errorf("got %d want 9", got)
	}
}

func TestRateLimit(t *testing.T) {
	r := setup(t, 1e9, 3, contract.Spent{}, used(1, 1))
	got := ""
	for i := 0; i < 4; i++ {
		c, _ := r.ask(t, "k", small)
		got += fmt.Sprint(c, " ")
	}
	r.now = r.now.Add(20 * time.Second) // one more at 3 a minute
	for i := 0; i < 2; i++ {
		c, _ := r.ask(t, "k", small)
		got += fmt.Sprint(c, " ")
	}
	if got != "200 200 200 429 200 429 " {
		t.Error(got)
	}
}

func TestStreaming(t *testing.T) {
	const a, b = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}],\"usage\":null}\n\n", "data: [DONE]\n\n"
	const usage = "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3}}\n\n"
	withUsage := true
	r := setup(t, 1e6, 100, contract.Spent{}, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, a)
		if withUsage {
			_, _ = io.WriteString(w, usage)
		}
		_, _ = io.WriteString(w, b)
	})
	const ask = `{"model":"small","stream":true,"max_tokens":50}`
	if _, got := r.ask(t, "k", ask); got != a+b {
		t.Errorf("the extra usage event must be hidden, got %q", got)
	}
	if o, _ := r.last["stream_options"].(map[string]any); o["include_usage"] != true {
		t.Error("usage was not requested")
	}
	if _, got := r.ask(t, "k", `{"model":"small","stream":true,"stream_options":{"include_usage":true}}`); got != a+usage+b {
		t.Errorf("got %q", got)
	}
	if n := r.Report().Micro["a/b"]; n != 20 {
		t.Errorf("charged %d, want 20", n)
	}
	withUsage = false
	_, _ = r.ask(t, "k", ask)
	if n := r.Report().Micro["a/b"]; n <= 20 {
		t.Error("a stream without usage must still cost something")
	}
}

func TestBadConfigKeepsTheLastGoodOne(t *testing.T) {
	r := setup(t, 1e6, 100, contract.Spent{}, used(1, 1))
	if r.Load([]byte("{broken")) == nil {
		t.Fatal("accepted")
	}
	if c, _ := r.ask(t, "k", small); c != 200 {
		t.Errorf("got %d", c)
	}
}

func TestUSD(t *testing.T) {
	for n, want := range map[int64]string{0: "0.00", 1: "0.000001", 1_500_000: "1.50", 12_345_678: "12.345678"} {
		if got := USD(n); got != want {
			t.Errorf("%d: %s", n, got)
		}
	}
}
