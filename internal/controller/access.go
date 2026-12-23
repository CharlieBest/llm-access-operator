// Package controller turns ModelAccess objects into keys, and all of them together into
// the gateway's config.
package controller

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/CharlieBest/llm-access-operator/api/v1alpha1"
	"github.com/CharlieBest/llm-access-operator/internal/contract"
)

const (
	ManagedBy = "app.kubernetes.io/managed-by"
	Operator  = "llm-access-operator"
	grace     = time.Hour // how long a rotated key keeps working
)

type AccessReconciler struct {
	client.Client
	Live       client.Reader // straight to the API server, not the cache
	GatewayURL string        // what applications get as OPENAI_BASE_URL
	Usage      *Poller
	Now        func() time.Time
}

func (r *AccessReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ModelAccess{}).
		Owns(&corev1.Secret{}).
		Watches(&v1alpha1.Model{}, handler.EnqueueRequestsFromMapFunc(r.all)).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.inNamespace)).
		WatchesRawSource(source.Channel(r.Usage.Events, &handler.TypedEnqueueRequestForObject[*v1alpha1.ModelAccess]{})).
		Complete(r)
}

func (r *AccessReconciler) list(ctx context.Context, opts ...client.ListOption) []reconcile.Request {
	var l v1alpha1.ModelAccessList
	if err := r.List(ctx, &l, opts...); err != nil {
		return nil
	}
	out := make([]reconcile.Request, len(l.Items))
	for i := range l.Items {
		out[i].NamespacedName = client.ObjectKeyFromObject(&l.Items[i])
	}
	return out
}

func (r *AccessReconciler) all(ctx context.Context, _ client.Object) []reconcile.Request {
	return r.list(ctx)
}

func (r *AccessReconciler) inNamespace(ctx context.Context, ns client.Object) []reconcile.Request {
	return r.list(ctx, client.InNamespace(ns.GetName()))
}

func (r *AccessReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// Read live: judging a key by a stale cached Secret would replace a good key.
	var a v1alpha1.ModelAccess
	if err := r.Live.Get(ctx, req.NamespacedName, &a); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !a.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	before := a.Status.DeepCopy()
	now := r.Now()

	granted, refused, err := grant(ctx, r.Client, &a)
	if err != nil {
		return ctrl.Result{}, err
	}
	a.Status.GrantedModels = granted
	set := func(kind string, ok bool, yes, no, msg string) {
		c := metav1.Condition{Type: kind, Status: metav1.ConditionTrue, Reason: yes, Message: msg, ObservedGeneration: a.Generation}
		if !ok {
			c.Status, c.Reason = metav1.ConditionFalse, no
		}
		meta.SetStatusCondition(&a.Status.Conditions, c)
	}
	set("ModelsGranted", len(refused) == 0, "AllGranted", "SomeRefused", strings.Join(refused, "; "))

	keyErr := r.ensureKey(ctx, &a, now)
	var taken *nameTaken
	if keyErr != nil && !errors.As(keyErr, &taken) {
		return ctrl.Result{}, keyErr
	}
	switch {
	case taken != nil:
		set("Ready", false, "", "SecretNameTaken", taken.Error())
	case len(granted) == 0:
		set("Ready", false, "", "NoModels", "none of the requested models can be used")
	default:
		set("Ready", true, "KeyIssued", "", "")
	}

	a.Status.Usage = mergeUsage(a.Status.Usage, r.Usage.Latest(), req.String(), contract.Period(now))
	inBudget := total(a.Status.Usage) < micro(a.Spec.MonthlyBudgetUSD)
	set("WithinBudget", inBudget, "WithinBudget", "BudgetUsed", "")

	if !equality.Semantic.DeepEqual(before, &a.Status) {
		if err := r.Status().Update(ctx, &a); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: r.nextCheck(&a, now)}, nil
}

// nextCheck is when something changes by itself: a rotation, an old key expiring, a new month.
func (r *AccessReconciler) nextCheck(a *v1alpha1.ModelAccess, now time.Time) time.Duration {
	u := now.UTC()
	next := time.Date(u.Year(), u.Month()+1, 1, 0, 0, 1, 0, time.UTC)
	if a.Spec.RotateEvery != nil && a.Status.KeyIssuedAt != nil {
		if t := a.Status.KeyIssuedAt.Add(a.Spec.RotateEvery.Duration); t.Before(next) {
			next = t
		}
	}
	if e := a.Status.PreviousKeyExpires; e != nil && e.Time.Before(next) {
		next = e.Time
	}
	return max(next.Sub(now), time.Second)
}

type nameTaken struct{ name string }

func (e *nameTaken) Error() string {
	return fmt.Sprintf("a Secret named %s already exists and was not made by this operator", e.name)
}

// ensureKey makes sure the Secret holds the key whose hash is in status. Status decides:
// anyone in the namespace can edit the Secret, and must not be able to choose their own key.
func (r *AccessReconciler) ensureKey(ctx context.Context, a *v1alpha1.ModelAccess, now time.Time) error {
	st := &a.Status
	if st.PreviousKeyExpires != nil && !now.Before(st.PreviousKeyExpires.Time) {
		st.PreviousKeyHash, st.PreviousKeyExpires = "", nil
	}
	st.SecretName = a.Name + "-llm-key"

	var s corev1.Secret
	err := r.Live.Get(ctx, types.NamespacedName{Namespace: a.Namespace, Name: st.SecretName}, &s)
	exists := err == nil
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if exists && !metav1.IsControlledBy(&s, a) {
		return &nameTaken{st.SecretName}
	}
	intact := exists && st.KeyHash != "" && contract.Hash(string(s.Data["OPENAI_API_KEY"])) == st.KeyHash
	due := a.Spec.RotateEvery != nil && st.KeyIssuedAt != nil && !now.Before(st.KeyIssuedAt.Add(a.Spec.RotateEvery.Duration))
	if intact && !due && string(s.Data["OPENAI_BASE_URL"]) == r.GatewayURL {
		return nil
	}

	key := string(s.Data["OPENAI_API_KEY"])
	if !intact || due {
		b := make([]byte, 32)
		if _, err := rand.Read(b); err != nil {
			return err
		}
		key = "llm-" + base64.RawURLEncoding.EncodeToString(b)
		if intact { // planned rotation: give applications time to pick up the new key
			e := metav1.NewTime(now.Add(grace))
			st.PreviousKeyHash, st.PreviousKeyExpires = st.KeyHash, &e
		} else { // missing or edited: treat the old key as lost, and end it now
			st.PreviousKeyHash, st.PreviousKeyExpires = "", nil
		}
		t := metav1.NewTime(now)
		st.KeyHash, st.KeyIssuedAt = contract.Hash(key), &t
	}
	s.Namespace, s.Name = a.Namespace, st.SecretName
	if s.Labels == nil {
		s.Labels = map[string]string{}
	}
	s.Labels[ManagedBy] = Operator
	s.Data = map[string][]byte{"OPENAI_API_KEY": []byte(key), "OPENAI_BASE_URL": []byte(r.GatewayURL)}
	if exists {
		return r.Update(ctx, &s)
	}
	if err := ctrl.SetControllerReference(a, &s, r.Scheme()); err != nil {
		return err
	}
	return r.Create(ctx, &s)
}

// grant splits the requested models into usable ones and reasons for refusing the rest. One
// refused model does not take the others away.
func grant(ctx context.Context, c client.Reader, a *v1alpha1.ModelAccess) (granted, refused []string, err error) {
	var ns corev1.Namespace
	if err := c.Get(ctx, types.NamespacedName{Name: a.Namespace}, &ns); err != nil {
		return nil, nil, err
	}
	for _, name := range a.Spec.Models {
		var m v1alpha1.Model
		if err := c.Get(ctx, types.NamespacedName{Name: name}, &m); apierrors.IsNotFound(err) {
			refused = append(refused, name+": no such model")
			continue
		} else if err != nil {
			return nil, nil, err
		}
		if m.Spec.AllowedNamespaces != nil {
			sel, err := metav1.LabelSelectorAsSelector(m.Spec.AllowedNamespaces)
			if err != nil || !sel.Matches(labels.Set(ns.Labels)) {
				refused = append(refused, name+": not offered to this namespace")
				continue
			}
		}
		granted = append(granted, name)
	}
	slices.Sort(granted)
	return granted, refused, nil
}

// micro converts dollars to millionths, rounding up.
func micro(q resource.Quantity) int64 { return q.ScaledValue(resource.Micro) }
