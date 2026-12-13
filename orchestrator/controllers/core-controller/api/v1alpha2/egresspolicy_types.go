/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha2

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EgressAuth is a header the egress proxy sets on requests to a destination,
// so the pod never holds the credential (ADR 0065 §5). Exactly one of
// secretKeyRef or identityProvider.
// +kubebuilder:validation:XValidation:rule="has(self.secretKeyRef) != has(self.identityProvider)",message="exactly one of secretKeyRef or identityProvider must be set"
type EgressAuth struct {
	// header to set, e.g. "Authorization".
	// +required
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9-]+$`
	Header string `json:"header"`

	// prefix goes before the credential, e.g. "Bearer ".
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// secretKeyRef is a Secret key in the policy's namespace.
	// +optional
	SecretKeyRef *SecretKeySelector `json:"secretKeyRef,omitempty"`

	// identityProvider names an IdentityProvider whose credential for the
	// run's actor is used (ADR 0022, 0030).
	// +optional
	// +kubebuilder:validation:MinLength=1
	IdentityProvider string `json:"identityProvider,omitempty"`
}

// EgressDestination is one origin agent pods may reach.
type EgressDestination struct {
	// origin is `scheme://host[:port]`, scheme http or https, lowercase. The
	// host may start with one `*.` wildcard label (any one or more labels).
	// No path.
	// +required
	// +kubebuilder:validation:MaxLength=270
	// +kubebuilder:validation:Pattern=`^https?://(\*\.)?[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*(:[0-9]{1,5})?$`
	Origin string `json:"origin"`

	// auth makes the proxy terminate TLS for this origin and set a header.
	// +optional
	Auth *EgressAuth `json:"auth,omitempty"`
}

// EgressPolicySpec lists origins agent pods may reach beyond those their
// revision implies (model endpoint, MCP servers, skill sources). Referenced
// by Agents and AgentRuntimes. Enforcement (the egress proxy and per-run
// NetworkPolicy) is phase 4 of ADR 0065; until then this is declarative.
type EgressPolicySpec struct {
	// +required
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=origin
	Destinations []EgressDestination `json:"destinations"`
}

// +kubebuilder:object:root=true
// +kubebuilder:storageversion

// EgressPolicy is a set of origins agent pods may reach (ADR 0065 §5).
type EgressPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec EgressPolicySpec `json:"spec"`
}

// +kubebuilder:object:root=true

// EgressPolicyList contains a list of EgressPolicy.
type EgressPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []EgressPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&EgressPolicy{}, &EgressPolicyList{})
}
