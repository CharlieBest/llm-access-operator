package controller

import (
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/CharlieBest/llm-access-operator/api/v1alpha1"
)

type Options struct {
	Namespace  string // where the operator, the gateway and provider credentials live
	GatewayURL string
	UsageURL   string
	PollEvery  time.Duration
	Now        func() time.Time
	Manager    ctrl.Options
}

func Scheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		return nil, err
	}
	return s, v1alpha1.AddToScheme(s)
}

// New builds the manager with everything wired up.
func New(cfg *rest.Config, o Options) (ctrl.Manager, error) {
	scheme, err := Scheme()
	if err != nil {
		return nil, err
	}
	o.Manager.Scheme = scheme
	// Hold only the Secrets this operator made in memory, never the whole cluster's.
	o.Manager.Cache.ByObject = map[client.Object]cache.ByObject{
		&corev1.Secret{}: {Label: labels.SelectorFromSet(labels.Set{ManagedBy: Operator})},
	}
	mgr, err := ctrl.NewManager(cfg, o.Manager)
	if err != nil {
		return nil, err
	}
	p := &Poller{URL: o.UsageURL, Every: o.PollEvery, Client: http.DefaultClient,
		Events: make(chan event.TypedGenericEvent[*v1alpha1.ModelAccess])}
	if err := mgr.Add(p); err != nil {
		return nil, err
	}
	a := &AccessReconciler{Client: mgr.GetClient(), Live: mgr.GetAPIReader(), GatewayURL: o.GatewayURL, Usage: p, Now: o.Now}
	if err := a.SetupWithManager(mgr); err != nil {
		return nil, err
	}
	c := &ConfigReconciler{Client: mgr.GetClient(), Live: mgr.GetAPIReader(), Namespace: o.Namespace}
	return mgr, c.SetupWithManager(mgr)
}
