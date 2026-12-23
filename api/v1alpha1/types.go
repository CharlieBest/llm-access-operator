// Package v1alpha1 holds the Model and ModelAccess resources.
// +kubebuilder:object:generate=true
// +groupName=ai.nousia.uk
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var GroupVersion = schema.GroupVersion{Group: "ai.nousia.uk", Version: "v1alpha1"}

func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &Model{}, &ModelList{}, &ModelAccess{}, &ModelAccessList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}

// SecretKey points at one entry of a Secret in the operator's namespace.
type SecretKey struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:default=api-key
	Key string `json:"key,omitempty"`
}

type Pricing struct {
	// USD per million input tokens, e.g. "0.50".
	InputPerMTok resource.Quantity `json:"inputPerMTok"`
	// USD per million output tokens.
	OutputPerMTok resource.Quantity `json:"outputPerMTok"`
}

// ModelSpec is what the platform team decides about a model.
// +kubebuilder:validation:XValidation:rule="quantity(string(self.pricing.inputPerMTok)).compareTo(quantity('0')) >= 0 && quantity(string(self.pricing.outputPerMTok)).compareTo(quantity('0')) >= 0",message="prices cannot be negative"
type ModelSpec struct {
	// OpenAI-compatible base URL, including /v1.
	// +kubebuilder:validation:Pattern=`^https?://[^\s]+$`
	BaseURL string `json:"baseURL"`
	// Name the provider uses. Defaults to this object's name.
	UpstreamModel string `json:"upstreamModel,omitempty"`
	// Provider credential. Applications never see it.
	APIKeySecret *SecretKey `json:"apiKeySecret,omitempty"`
	Pricing      Pricing    `json:"pricing"`
	// Used to reserve budget when a request does not set max_tokens.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=4096
	MaxOutputTokens int64 `json:"maxOutputTokens,omitempty"`
	// Namespaces that may use this model. Leave out to allow all.
	AllowedNamespaces *metav1.LabelSelector `json:"allowedNamespaces,omitempty"`
}

type ModelStatus struct {
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Model is a model the platform offers.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="In $/M",type=string,JSONPath=`.spec.pricing.inputPerMTok`
// +kubebuilder:printcolumn:name="Out $/M",type=string,JSONPath=`.spec.pricing.outputPerMTok`
type Model struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ModelSpec   `json:"spec"`
	Status            ModelStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type ModelList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Model `json:"items"`
}

// ModelAccessSpec is what a team asks for.
// +kubebuilder:validation:XValidation:rule="quantity(string(self.monthlyBudgetUSD)).compareTo(quantity('0')) > 0",message="monthlyBudgetUSD must be more than 0"
// +kubebuilder:validation:XValidation:rule="!has(self.rotateEvery) || duration(self.rotateEvery) >= duration('1h')",message="rotateEvery must be at least 1h"
type ModelAccessSpec struct {
	// Names of Model objects.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	// +listType=set
	Models []string `json:"models"`
	// Hard limit per calendar month (UTC).
	MonthlyBudgetUSD resource.Quantity `json:"monthlyBudgetUSD"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=60
	RequestsPerMinute int32 `json:"requestsPerMinute,omitempty"`
	// Replace the key this often, e.g. "720h". The old key keeps working for one hour.
	RotateEvery *metav1.Duration `json:"rotateEvery,omitempty"`
}

// Usage survives gateway restarts: each gateway process counts from zero under its own
// instance name, and finished instances are added to baseMicroUSD.
type Usage struct {
	// Month, as 2026-12.
	Period           string `json:"period"`
	Instance         string `json:"instance,omitempty"`
	InstanceMicroUSD int64  `json:"instanceMicroUSD,omitempty"`
	BaseMicroUSD     int64  `json:"baseMicroUSD,omitempty"`
	// For people to read.
	SpentUSD string `json:"spentUSD"`
}

type ModelAccessStatus struct {
	// Secret holding OPENAI_API_KEY and OPENAI_BASE_URL.
	SecretName string `json:"secretName,omitempty"`
	// SHA-256 of the current key. This, not the Secret, decides which key is real.
	KeyHash            string       `json:"keyHash,omitempty"`
	KeyIssuedAt        *metav1.Time `json:"keyIssuedAt,omitempty"`
	PreviousKeyHash    string       `json:"previousKeyHash,omitempty"`
	PreviousKeyExpires *metav1.Time `json:"previousKeyExpires,omitempty"`
	GrantedModels      []string     `json:"grantedModels,omitempty"`
	Usage              *Usage       `json:"usage,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// ModelAccess gives a namespace a key, a list of models and a budget.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=ma
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 200",message="name is too long"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Models",type=string,JSONPath=`.status.grantedModels`
// +kubebuilder:printcolumn:name="Spent",type=string,JSONPath=`.status.usage.spentUSD`
// +kubebuilder:printcolumn:name="Budget",type=string,JSONPath=`.spec.monthlyBudgetUSD`
// +kubebuilder:printcolumn:name="In budget",type=string,JSONPath=`.status.conditions[?(@.type=="WithinBudget")].status`
type ModelAccess struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ModelAccessSpec   `json:"spec"`
	Status            ModelAccessStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type ModelAccessList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ModelAccess `json:"items"`
}
