package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/CharlieBest/llm-access-operator/api/v1alpha1"
	"github.com/CharlieBest/llm-access-operator/internal/contract"
	"github.com/CharlieBest/llm-access-operator/internal/gateway"
)

// These tests use a real Kubernetes API server, the real manifests, and the operator running
// as its own service account, so a missing permission fails here and not in a cluster.

type world struct {
	client.Client
	t       *testing.T
	kubectl func(stdin string, args ...string) (string, error)
	clock   *clock
	gw      *gateway.Gateway
	api     string // gateway address
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func start(t *testing.T) *world {
	t.Helper()
	bin := os.Getenv("KUBEBUILDER_ASSETS")
	if bin == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set, see the README")
	}
	ctrl.SetLogger(zap.New(zap.UseDevMode(true), zap.WriteTo(os.Stderr)))
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	admin, err := env.AddUser(envtest.User{Name: "admin", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kc, err := admin.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	kcPath := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kcPath, kc, 0o600); err != nil {
		t.Fatal(err)
	}
	w := &world{t: t, clock: &clock{t: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}}
	w.kubectl = func(stdin string, args ...string) (string, error) {
		c := exec.Command(filepath.Join(bin, "kubectl"), append([]string{"--kubeconfig", kcPath}, args...)...)
		c.Stdin = strings.NewReader(stdin)
		out, err := c.CombinedOutput()
		return string(out), err
	}
	w.must(w.kubectl("", "apply", "-k", "../../config"))
	w.must(w.kubectl("", "wait", "--for=condition=Established", "crd", "--all", "--timeout=30s"))
	scheme, err := Scheme()
	if err != nil {
		t.Fatal(err)
	}
	if w.Client, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		t.Fatal(err)
	}

	// Provider: every answer costs 10 + 10 tokens.
	provider := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer real-provider-key" {
			rw.WriteHeader(401)
			return
		}
		rw.Header().Set("Content-Type", "application/json")
		fmt.Fprint(rw, `{"choices":[{"message":{"content":"hello"}}],"usage":{"prompt_tokens":10,"completion_tokens":10}}`)
	}))
	t.Cleanup(provider.Close)

	// Gateway: configured only by the Secret the operator writes, as the kubelet would mount it.
	w.gw = gateway.New()
	w.gw.Now = w.clock.now
	var gwMu sync.Mutex
	current := func() *gateway.Gateway { gwMu.Lock(); defer gwMu.Unlock(); return w.gw }
	api := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { current().Handler().ServeHTTP(rw, r) }))
	adm := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { current().Admin().ServeHTTP(rw, r) }))
	t.Cleanup(api.Close)
	t.Cleanup(adm.Close)
	w.api = api.URL

	as := rest.CopyConfig(cfg)
	as.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:llm-system:llm-access-operator",
		Groups: []string{"system:serviceaccounts", "system:serviceaccounts:llm-system", "system:authenticated"}}
	mgr, err := New(as, Options{Namespace: "llm-system", GatewayURL: api.URL + "/v1", UsageURL: adm.URL + "/usage",
		PollEvery: 100 * time.Millisecond, Now: w.clock.now,
		Manager: ctrl.Options{Controller: config.Controller{SkipNameValidation: ptr.To(true)}, // so -count works
			Metrics: server.Options{BindAddress: "0"}, LeaderElection: true,
			LeaderElectionID: "test", LeaderElectionNamespace: "llm-system"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := mgr.Start(ctx); err != nil {
			t.Errorf("manager: %v", err)
		}
	}()
	go func() {
		for ctx.Err() == nil {
			var s corev1.Secret
			if w.Get(ctx, client.ObjectKey{Namespace: "llm-system", Name: ConfigSecret}, &s) == nil {
				_ = current().Load(s.Data["config.json"])
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	t.Cleanup(func() { cancel(); <-done })

	w.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "llm-system", Name: "provider"},
		StringData: map[string]string{"api-key": "real-provider-key"}})
	dollar := v1alpha1.Pricing{InputPerMTok: resource.MustParse("1"), OutputPerMTok: resource.MustParse("1")}
	ref := &v1alpha1.SecretKey{Name: "provider", Key: "api-key"}
	w.create(&v1alpha1.Model{ObjectMeta: metav1.ObjectMeta{Name: "small"},
		Spec: v1alpha1.ModelSpec{BaseURL: provider.URL + "/v1", Pricing: dollar, APIKeySecret: ref}})
	w.create(&v1alpha1.Model{ObjectMeta: metav1.ObjectMeta{Name: "large"},
		Spec: v1alpha1.ModelSpec{BaseURL: provider.URL + "/v1", Pricing: dollar, APIKeySecret: ref,
			AllowedNamespaces: &metav1.LabelSelector{MatchLabels: map[string]string{"llm-tier": "premium"}}}})
	w.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team"}})
	return w
}

func (w *world) must(out string, err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatalf("%v: %s", err, out)
	}
}

func (w *world) create(o client.Object) {
	w.t.Helper()
	if err := w.Create(context.Background(), o); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) eventually(what string, ok func() bool) {
	w.t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if ok() {
			return
		}
	}
	w.t.Fatalf("never happened: %s", what)
}

func (w *world) access(name, budget string, models ...string) *v1alpha1.ModelAccess {
	w.t.Helper()
	a := &v1alpha1.ModelAccess{ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: name},
		Spec: v1alpha1.ModelAccessSpec{Models: models, MonthlyBudgetUSD: resource.MustParse(budget), RequestsPerMinute: 1000}}
	w.create(a)
	return a
}

func (w *world) get(name string) *v1alpha1.ModelAccess {
	w.t.Helper()
	var a v1alpha1.ModelAccess
	if err := w.Get(context.Background(), client.ObjectKey{Namespace: "team", Name: name}, &a); err != nil {
		w.t.Fatal(err)
	}
	return &a
}

func (w *world) is(name, cond string, want metav1.ConditionStatus) func() bool {
	return func() bool {
		return meta.IsStatusConditionPresentAndEqual(w.get(name).Status.Conditions, cond, want)
	}
}

func (w *world) secret(name string) *corev1.Secret {
	var s corev1.Secret
	_ = w.Get(context.Background(), client.ObjectKey{Namespace: "team", Name: name + "-llm-key"}, &s)
	return &s
}

func (w *world) key(name string) string { return string(w.secret(name).Data["OPENAI_API_KEY"]) }

func (w *world) ask(key, model string) int {
	req, _ := http.NewRequest("POST", w.api+"/v1/chat/completions",
		strings.NewReader(fmt.Sprintf(`{"model":%q,"max_tokens":10,"messages":[]}`, model)))
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		w.t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func TestInARealCluster(t *testing.T) {
	w := start(t)
	ctx := context.Background()

	// Subtests share the cluster and use different objects.
	t.Run("a team gets a working key", func(t *testing.T) {
		w.access("app", "1", "small")
		w.eventually("key works", func() bool { return w.ask(w.key("app"), "small") == 200 })
		s := w.secret("app")
		if string(s.Data["OPENAI_BASE_URL"]) != w.api+"/v1" || !metav1.IsControlledBy(s, w.get("app")) {
			t.Errorf("%+v", s)
		}
		if got := w.get("app").Status.KeyHash; got != contract.Hash(w.key("app")) {
			t.Error("status must hold the hash of the key")
		}
		out, _ := w.kubectl("", "get", "modelaccess", "app", "-n", "team", "-o", "yaml")
		if strings.Contains(out, w.key("app")) {
			t.Error("the key itself must never be in status")
		}
	})

	t.Run("model restrictions follow the namespace label", func(t *testing.T) {
		w.access("tier", "1", "large", "small", "missing")
		w.eventually("partly granted", w.is("tier", "ModelsGranted", metav1.ConditionFalse))
		w.eventually("small works", func() bool { return w.ask(w.key("tier"), "small") == 200 })
		if c := w.ask(w.key("tier"), "large"); c != 403 {
			t.Errorf("large: got %d", c)
		}
		msg := meta.FindStatusCondition(w.get("tier").Status.Conditions, "ModelsGranted").Message
		if !strings.Contains(msg, "large: not offered") || !strings.Contains(msg, "missing: no such model") {
			t.Error(msg)
		}
		w.must(w.kubectl("", "label", "namespace", "team", "llm-tier=premium"))
		w.eventually("large works once labelled", func() bool { return w.ask(w.key("tier"), "large") == 200 })
		w.must(w.kubectl("", "label", "namespace", "team", "llm-tier-"))
		w.eventually("and stops when the label goes", func() bool { return w.ask(w.key("tier"), "large") == 403 })
	})

	t.Run("the budget stops spending and shows in kubectl", func(t *testing.T) {
		w.access("poor", "0.0001", "small") // 100 micro-dollars; an answer costs 20
		w.eventually("key works", func() bool { return w.ask(w.key("poor"), "small") == 200 })
		w.eventually("refused", func() bool { return w.ask(w.key("poor"), "small") == 402 })
		w.eventually("spend is recorded", func() bool { u := w.get("poor").Status.Usage; return u != nil && total(u) > 0 })
		if n := total(w.get("poor").Status.Usage); n > 100 {
			t.Errorf("overspent: %d", n)
		}
		out, err := w.kubectl("", "get", "ma", "-n", "team")
		t.Logf("kubectl get ma:\n%s", out)
		if err != nil || !strings.Contains(out, "SPENT") {
			t.Error(out, err)
		}
	})

	t.Run("deleting the Secret ends the old key", func(t *testing.T) {
		w.access("leak", "1", "small")
		w.eventually("key works", func() bool { return w.ask(w.key("leak"), "small") == 200 })
		old := w.key("leak")
		if err := w.Delete(ctx, w.secret("leak")); err != nil {
			t.Fatal(err)
		}
		w.eventually("new key works", func() bool { k := w.key("leak"); return k != "" && k != old && w.ask(k, "small") == 200 })
		if c := w.ask(old, "small"); c != 401 {
			t.Errorf("old key: got %d", c)
		}
	})

	t.Run("a team cannot choose its own key", func(t *testing.T) {
		w.access("sneaky", "1", "small")
		w.eventually("key works", func() bool { return w.ask(w.key("sneaky"), "small") == 200 })
		s := w.secret("sneaky")
		s.Data["OPENAI_API_KEY"] = []byte("password")
		if err := w.Update(ctx, s); err != nil {
			t.Fatal(err)
		}
		w.eventually("replaced", func() bool { k := w.key("sneaky"); return k != "password" && w.ask(k, "small") == 200 })
		if c := w.ask("password", "small"); c != 401 {
			t.Errorf("chosen key: got %d", c)
		}
	})

	t.Run("an existing Secret is never overwritten", func(t *testing.T) {
		w.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "theirs-llm-key"}, StringData: map[string]string{"x": "y"}})
		w.access("theirs", "1", "small")
		w.eventually("not ready", w.is("theirs", "Ready", metav1.ConditionFalse))
		if s := w.secret("theirs"); string(s.Data["x"]) != "y" || len(s.Data) != 1 {
			t.Errorf("%v", s.Data)
		}
	})

	t.Run("rotation keeps the old key for an hour", func(t *testing.T) {
		a := w.access("rotate", "1", "small")
		w.eventually("key works", func() bool { return w.ask(w.key("rotate"), "small") == 200 })
		old := w.key("rotate")
		w.clock.add(25 * time.Hour)
		p := client.MergeFrom(w.get("rotate"))
		a = w.get("rotate")
		a.Spec.RotateEvery = &metav1.Duration{Duration: 24 * time.Hour}
		if err := w.Patch(ctx, a, p); err != nil {
			t.Fatal(err)
		}
		w.eventually("new key works", func() bool { k := w.key("rotate"); return k != old && w.ask(k, "small") == 200 })
		if c := w.ask(old, "small"); c != 200 {
			t.Errorf("old key during grace: got %d", c)
		}
		w.clock.add(61 * time.Minute)
		if c := w.ask(old, "small"); c != 401 {
			t.Errorf("old key after grace: got %d", c)
		}
	})

	t.Run("deleting access revokes it", func(t *testing.T) {
		a := w.access("bye", "1", "small")
		w.eventually("key works", func() bool { return w.ask(w.key("bye"), "small") == 200 })
		k := w.key("bye")
		if err := w.Delete(ctx, a); err != nil {
			t.Fatal(err)
		}
		w.eventually("revoked", func() bool { return w.ask(k, "small") == 401 })
	})

	t.Run("a missing provider credential shows on the Model", func(t *testing.T) {
		w.create(&v1alpha1.Model{ObjectMeta: metav1.ObjectMeta{Name: "broken"}, Spec: v1alpha1.ModelSpec{BaseURL: "http://x/v1",
			Pricing:      v1alpha1.Pricing{InputPerMTok: resource.MustParse("1"), OutputPerMTok: resource.MustParse("1")},
			APIKeySecret: &v1alpha1.SecretKey{Name: "nope", Key: "k"}}})
		w.eventually("condition", func() bool {
			var m v1alpha1.Model
			_ = w.Get(ctx, client.ObjectKey{Name: "broken"}, &m)
			return meta.IsStatusConditionFalse(m.Status.Conditions, "Ready")
		})
	})

	t.Run("the API server rejects nonsense", func(t *testing.T) {
		for why, spec := range map[string]string{
			"zero budget":     `{"models":["small"],"monthlyBudgetUSD":"0"}`,
			"negative budget": `{"models":["small"],"monthlyBudgetUSD":"-5"}`,
			"no models":       `{"models":[],"monthlyBudgetUSD":"5"}`,
			"no budget":       `{"models":["small"]}`,
			"fast rotation":   `{"models":["small"],"monthlyBudgetUSD":"5","rotateEvery":"1m"}`,
		} {
			y := `{"apiVersion":"ai.nousia.uk/v1alpha1","kind":"ModelAccess","metadata":{"name":"bad","namespace":"team"},"spec":` + spec + `}`
			if out, err := w.kubectl(y, "apply", "-f", "-"); err == nil {
				t.Errorf("%s was accepted: %s", why, out)
			}
		}
	})

	t.Run("the examples apply", func(t *testing.T) {
		w.must(w.kubectl("", "apply", "-f", "../../examples"))
	})
}

func TestMergeUsage(t *testing.T) {
	rep := func(inst, period string, n int64) contract.Report {
		return contract.Report{Instance: inst, Period: period, Micro: map[string]int64{"a/b": n}}
	}
	var u *v1alpha1.Usage
	for i, x := range []struct {
		r    contract.Report
		now  string
		want int64
	}{
		{contract.Report{}, "2026-12", 0},
		{rep("g1", "2026-12", 100), "2026-12", 100},
		{rep("g1", "2026-12", 100), "2026-12", 100}, // the same report twice
		{rep("g1", "2026-12", 150), "2026-12", 150},
		{contract.Report{}, "2026-12", 150},        // operator restarted, nothing polled yet
		{rep("g2", "2026-12", 30), "2026-12", 180}, // gateway restarted and counts from zero
		{rep("g2", "2026-12", 40), "2026-12", 190},
		{rep("g2", "2026-12", 40), "2027-01", 0}, // new month, old report
		{rep("g2", "2027-01", 5), "2027-01", 5},
	} {
		// Status is stored as JSON between reconciles.
		if u != nil {
			b, _ := json.Marshal(u)
			u = &v1alpha1.Usage{}
			_ = json.Unmarshal(b, u)
		}
		u = mergeUsage(u, x.r, "a/b", x.now)
		if total(u) != x.want {
			t.Errorf("step %d: got %d want %d (%+v)", i, total(u), x.want, u)
		}
	}
}
