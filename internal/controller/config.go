package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/CharlieBest/llm-access-operator/api/v1alpha1"
	"github.com/CharlieBest/llm-access-operator/internal/contract"
)

// ConfigSecret is mounted by the gateway.
const ConfigSecret = "llm-gateway-config"

// ConfigReconciler rebuilds the whole gateway config from the cluster whenever anything
// changes. Deleting a ModelAccess needs no cleanup code: it is simply not in the next one.
type ConfigReconciler struct {
	client.Client
	Live      client.Reader
	Namespace string
}

func (r *ConfigReconciler) SetupWithManager(mgr ctrl.Manager) error {
	one := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: r.Namespace, Name: ConfigSecret}}}
	})
	return ctrl.NewControllerManagedBy(mgr).Named("gateway-config").
		Watches(&v1alpha1.ModelAccess{}, one).
		Watches(&v1alpha1.Model{}, one).
		Complete(r)
}

func (r *ConfigReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var models v1alpha1.ModelList
	var accesses v1alpha1.ModelAccessList
	if err := r.List(ctx, &models); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.List(ctx, &accesses); err != nil {
		return ctrl.Result{}, err
	}
	cfg := contract.Config{Models: map[string]contract.Model{}, Tenants: []contract.Tenant{}}
	for i := range models.Items {
		m := &models.Items[i]
		key, problem, err := r.providerKey(ctx, m)
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := r.setModelStatus(ctx, m, problem); err != nil {
			return ctrl.Result{}, err
		}
		if problem != "" {
			continue
		}
		up := m.Spec.UpstreamModel
		if up == "" {
			up = m.Name
		}
		cfg.Models[m.Name] = contract.Model{BaseURL: m.Spec.BaseURL, UpstreamModel: up, APIKey: key,
			InMicroPerMTok: micro(m.Spec.Pricing.InputPerMTok), OutMicroPerMTok: micro(m.Spec.Pricing.OutputPerMTok),
			MaxOutputTokens: m.Spec.MaxOutputTokens}
	}
	for i := range accesses.Items {
		a := &accesses.Items[i]
		if a.Status.KeyHash == "" || !a.DeletionTimestamp.IsZero() || !meta.IsStatusConditionTrue(a.Status.Conditions, "Ready") {
			continue
		}
		t := contract.Tenant{ID: a.Namespace + "/" + a.Name, Models: a.Status.GrantedModels,
			BudgetMicro: micro(a.Spec.MonthlyBudgetUSD), RPM: int(a.Spec.RequestsPerMinute),
			Keys: []contract.Key{{Hash: a.Status.KeyHash}}}
		if a.Status.PreviousKeyHash != "" && a.Status.PreviousKeyExpires != nil {
			e := a.Status.PreviousKeyExpires.UTC()
			t.Keys = append(t.Keys, contract.Key{Hash: a.Status.PreviousKeyHash, Expires: &e})
		}
		if u := a.Status.Usage; u != nil {
			t.Spent = contract.Spent{Period: u.Period, Instance: u.Instance, InstanceMicro: u.InstanceMicroUSD, BaseMicro: u.BaseMicroUSD}
		}
		cfg.Tenants = append(cfg.Tenants, t)
	}
	sort.Slice(cfg.Tenants, func(i, j int) bool { return cfg.Tenants[i].ID < cfg.Tenants[j].ID })
	raw, err := json.Marshal(cfg)
	if err != nil {
		return ctrl.Result{}, err
	}
	// Provider Secrets are not watched, so look again now and then to pick up a changed one.
	return ctrl.Result{RequeueAfter: 5 * time.Minute}, r.write(ctx, req.NamespacedName, raw)
}

func (r *ConfigReconciler) write(ctx context.Context, name types.NamespacedName, raw []byte) error {
	var s corev1.Secret
	err := r.Live.Get(ctx, name, &s)
	if apierrors.IsNotFound(err) {
		s = corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: name.Namespace, Name: name.Name,
			Labels: map[string]string{ManagedBy: Operator}}, Data: map[string][]byte{"config.json": raw}}
		return r.Create(ctx, &s)
	}
	if err != nil || bytes.Equal(s.Data["config.json"], raw) {
		return err
	}
	s.Data = map[string][]byte{"config.json": raw}
	return r.Update(ctx, &s)
}

// providerKey returns the credential, or a problem to show on the Model.
func (r *ConfigReconciler) providerKey(ctx context.Context, m *v1alpha1.Model) (key, problem string, err error) {
	ref := m.Spec.APIKeySecret
	if ref == nil {
		return "", "", nil
	}
	var s corev1.Secret
	err = r.Live.Get(ctx, types.NamespacedName{Namespace: r.Namespace, Name: ref.Name}, &s)
	if apierrors.IsNotFound(err) {
		return "", fmt.Sprintf("Secret %s/%s does not exist", r.Namespace, ref.Name), nil
	}
	if err != nil {
		return "", "", err
	}
	if len(s.Data[ref.Key]) == 0 {
		return "", fmt.Sprintf("Secret %s/%s has no entry %q", r.Namespace, ref.Name, ref.Key), nil
	}
	return string(bytes.TrimSpace(s.Data[ref.Key])), "", nil
}

func (r *ConfigReconciler) setModelStatus(ctx context.Context, m *v1alpha1.Model, problem string) error {
	before := m.Status.DeepCopy()
	c := metav1.Condition{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Available", ObservedGeneration: m.Generation}
	if problem != "" {
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, "CredentialMissing", problem
	}
	meta.SetStatusCondition(&m.Status.Conditions, c)
	if equality.Semantic.DeepEqual(before, &m.Status) {
		return nil
	}
	return r.Status().Update(ctx, m)
}
