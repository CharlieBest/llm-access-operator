// Package contract is everything the operator and the gateway agree on. The operator writes
// a Config into a Secret, the gateway mounts it, and the gateway answers with a Report.
// The gateway therefore needs no access to the Kubernetes API.
package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
)

// Money is in millionths of a dollar, so budgets are never off by a floating-point error.
type Model struct {
	BaseURL         string `json:"base_url"`
	UpstreamModel   string `json:"upstream_model"`
	APIKey          string `json:"api_key,omitempty"`
	InMicroPerMTok  int64  `json:"in_micro_per_mtok"`
	OutMicroPerMTok int64  `json:"out_micro_per_mtok"`
	MaxOutputTokens int64  `json:"max_output_tokens"`
}

// Cost rounds up, so tiny requests are not free.
func (m Model) Cost(in, out int64) int64 {
	return (in*m.InMicroPerMTok + out*m.OutMicroPerMTok + 999_999) / 1_000_000
}

type Key struct {
	Hash    string     `json:"hash"`
	Expires *time.Time `json:"expires,omitempty"`
}

type Tenant struct {
	ID          string   `json:"id"` // namespace/name
	Keys        []Key    `json:"keys"`
	Models      []string `json:"models"`
	BudgetMicro int64    `json:"budget_micro"`
	RPM         int      `json:"rpm"`
	Spent       Spent    `json:"spent"`
}

// Spent is what the operator has on record, including earlier gateway processes.
type Spent struct {
	Period        string `json:"period"`
	Instance      string `json:"instance"`
	InstanceMicro int64  `json:"instance_micro"`
	BaseMicro     int64  `json:"base_micro"`
}

type Config struct {
	Models  map[string]Model `json:"models"`
	Tenants []Tenant         `json:"tenants"`
}

// Report is what one gateway process has counted since it started.
type Report struct {
	Instance string           `json:"instance"`
	Period   string           `json:"period"`
	Micro    map[string]int64 `json:"micro"` // tenant ID → spend this period
}

func Period(t time.Time) string { return t.UTC().Format("2006-01") }

// Hash is plain SHA-256: keys are 256 random bits, so there is nothing to guess.
func Hash(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}
