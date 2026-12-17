// SPDX-License-Identifier: MIT

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// AlertRoutingSpec says where one cluster's alerts are delivered.
// +kubebuilder:validation:XValidation:rule="has(self.clusterRef) == has(oldSelf.clusterRef) && (!has(self.clusterRef) || self.clusterRef == oldSelf.clusterRef)",message="clusterRef is immutable"
type AlertRoutingSpec struct {
	// ClusterRef names the KubernetesCluster whose alerts this routes. The cluster is reached
	// through the admin kubeconfig Secret that KubernetesCluster writes. Empty means this cluster.
	// +optional
	ClusterRef string `json:"clusterRef,omitempty"`

	// ClusterName titles every notification ("[<clusterName>] FIRING KubePodCrashLooping"), because
	// Prometheus' labels are the same on every cluster. Defaults to clusterRef, or "local".
	// +optional
	// +kubebuilder:validation:MaxLength=63
	ClusterName string `json:"clusterName,omitempty"`

	// Receivers get every alert of their severities.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	// +listType=map
	// +listMapKey=name
	Receivers []AlertReceiver `json:"receivers"`
}

// SecretKeyReference names one key of a Secret on the cluster where the resource that names it
// lives.
type SecretKeyReference struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// AlertReceiver is where an alert is delivered. Exactly one of slack, webhook and heartbeat is set.
// +kubebuilder:validation:XValidation:rule="(has(self.slack) ? 1 : 0) + (has(self.webhook) ? 1 : 0) + (has(self.heartbeat) ? 1 : 0) == 1",message="a receiver is exactly one of slack, webhook and heartbeat"
// +kubebuilder:validation:XValidation:rule="!has(self.heartbeat) || !has(self.severities)",message="a heartbeat receiver takes no severities"
type AlertReceiver struct {
	// Name is the receiver's name in Alertmanager. Its URL is copied to the target cluster as
	// Secret monitoring/alert-<name>.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=40
	Name string `json:"name"`

	// Severities are the alert severities delivered here. Empty means critical and warning. A
	// heartbeat receiver takes none: it gets the Watchdog alert alone.
	// +optional
	// +kubebuilder:validation:items:Enum=critical;warning;info
	Severities []string `json:"severities,omitempty"`

	// Slack posts to an incoming webhook.
	// +optional
	Slack *SlackAlertReceiver `json:"slack,omitempty"`

	// Webhook posts Alertmanager's JSON to a URL, for a pager or an on-prem system.
	// +optional
	Webhook *WebhookAlertReceiver `json:"webhook,omitempty"`

	// Heartbeat posts the always-firing Watchdog alert to a URL every interval, so a service
	// outside the cluster can tell when the cluster's alerting has stopped (a dead man's switch).
	// +optional
	Heartbeat *HeartbeatAlertReceiver `json:"heartbeat,omitempty"`
}

// SlackAlertReceiver is a Slack incoming webhook.
type SlackAlertReceiver struct {
	// URLSecretRef holds the incoming webhook URL. It is copied to the cluster whose alerts are
	// routed; to a managed cluster under the production-credential rules (docs/crd-reference.md).
	URLSecretRef SecretKeyReference `json:"urlSecretRef"`
	// Channel overrides the webhook's default channel.
	// +optional
	// +kubebuilder:validation:MaxLength=80
	Channel string `json:"channel,omitempty"`
}

// WebhookAlertReceiver posts to a URL held in a Secret.
type WebhookAlertReceiver struct {
	// URLSecretRef holds the URL, copied like a Slack receiver's.
	URLSecretRef SecretKeyReference `json:"urlSecretRef"`
}

// HeartbeatAlertReceiver posts Watchdog to a URL held in a Secret.
type HeartbeatAlertReceiver struct {
	// URLSecretRef holds the URL, copied like a Slack receiver's.
	URLSecretRef SecretKeyReference `json:"urlSecretRef"`
	// Interval is how often Watchdog is posted. The receiving service should treat a gap of
	// several intervals as lost.
	// +optional
	// +kubebuilder:default="1m"
	// +kubebuilder:validation:Pattern=`^([1-9][0-9]?s|[1-9][0-9]?m)$`
	Interval string `json:"interval,omitempty"`
}

// AlertRoutingStatus is what was written to the cluster whose alerts are routed.
type AlertRoutingStatus struct {
	// Phase is Ready (the routing and every receiver's Secret are on the cluster), Pending (the
	// cluster or its monitoring CRDs are not there yet) or Failed.
	// +optional
	Phase string `json:"phase,omitempty"`
	// Message says why the routing is not Ready.
	// +optional
	Message string `json:"message,omitempty"`
	// Receivers is how many receivers are written to the cluster.
	// +optional
	Receivers int32 `json:"receivers,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Conditions: Delivered, which names the receivers written.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status
//+kubebuilder:resource:scope=Cluster,shortName=alertroute
//+kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.clusterRef`
//+kubebuilder:printcolumn:name="Receivers",type=integer,JSONPath=`.status.receivers`
//+kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
//+kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`

// AlertRouting delivers one cluster's alerts to Slack or webhook receivers, and its Watchdog
// alert to a heartbeat receiver. It writes the cluster's AlertmanagerConfig
// monitoring/orama-alert-routing, which the platform Alertmanager selects by the
// orama.cloud/alerting label, and one Secret per receiver beside it.
type AlertRouting struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   AlertRoutingSpec   `json:"spec,omitempty"`
	Status AlertRoutingStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// AlertRoutingList is a list of AlertRouting.
type AlertRoutingList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AlertRouting `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AlertRouting{}, &AlertRoutingList{})
}
