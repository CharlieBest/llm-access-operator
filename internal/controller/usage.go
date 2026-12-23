package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/CharlieBest/llm-access-operator/api/v1alpha1"
	"github.com/CharlieBest/llm-access-operator/internal/contract"
	"github.com/CharlieBest/llm-access-operator/internal/gateway"
)

// Poller fetches spend from the gateway and wakes the reconciler for tenants whose number
// moved. Only the reconciler writes status, so there is one writer and no conflicts.
type Poller struct {
	URL    string
	Every  time.Duration
	Client *http.Client
	Events chan event.TypedGenericEvent[*v1alpha1.ModelAccess]

	mu     sync.Mutex
	latest contract.Report
}

func (p *Poller) Latest() contract.Report {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.latest
}

func (p *Poller) Start(ctx context.Context) error {
	t := time.NewTicker(p.Every)
	defer t.Stop()
	for {
		if err := p.poll(ctx); err != nil && ctx.Err() == nil {
			log.FromContext(ctx).Error(err, "could not read usage from the gateway, keeping the last figures")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func (p *Poller) poll(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.URL, nil)
	if err != nil {
		return err
	}
	resp, err := p.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("gateway returned %s", resp.Status)
	}
	var next contract.Report
	if err := json.NewDecoder(resp.Body).Decode(&next); err != nil {
		return err
	}
	p.mu.Lock()
	prev := p.latest
	p.latest = next
	p.mu.Unlock()
	for id, micro := range next.Micro {
		if prev.Instance == next.Instance && prev.Period == next.Period && prev.Micro[id] == micro {
			continue
		}
		ns, name, _ := strings.Cut(id, "/")
		e := event.TypedGenericEvent[*v1alpha1.ModelAccess]{Object: &v1alpha1.ModelAccess{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}}
		select {
		case p.Events <- e:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// mergeUsage folds a gateway's report into what is on record. Reports can be repeated or
// arrive after a gateway restart without anything being lost or counted twice.
func mergeUsage(old *v1alpha1.Usage, rep contract.Report, id string, period string) *v1alpha1.Usage {
	u := v1alpha1.Usage{Period: period}
	if old != nil && old.Period == period {
		u = *old
	}
	if micro, ok := rep.Micro[id]; ok && rep.Period == period {
		if u.Instance == rep.Instance {
			u.InstanceMicroUSD = max(u.InstanceMicroUSD, micro)
		} else {
			u.BaseMicroUSD += u.InstanceMicroUSD
			u.Instance, u.InstanceMicroUSD = rep.Instance, micro
		}
	}
	u.SpentUSD = gateway.USD(total(&u))
	return &u
}

func total(u *v1alpha1.Usage) int64 { return u.BaseMicroUSD + u.InstanceMicroUSD }
