// SPDX-License-Identifier: MIT

package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	oramav1alpha1 "github.com/oramasearch/orama-operator/api/v1alpha1"
)

// Alert delivery (orama-operator#1216). Every cluster's Alertmanager comes from the platform layer
// (kube-prometheus-stack, the same release and values everywhere) and selects AlertmanagerConfigs
// by the orama.cloud/alerting label in any namespace, applying them to every namespace's alerts.
// An AlertRouting writes that one AlertmanagerConfig, monitoring/orama-alert-routing, on the
// cluster it names (this one, or a managed cluster through its KubernetesCluster), with one Secret
// per receiver beside it and a PrometheusRule that notices when Alertmanager has not loaded it.
// Without an AlertRouting every alert goes to the chart's `null` receiver.

var alertmanagerConfigGVK = schema.GroupVersionKind{Group: "monitoring.coreos.com", Version: "v1alpha1", Kind: "AlertmanagerConfig"}

const (
	alertRoutingFinalizer = "orama.cloud/alert-routing"
	// alertingLabel is what the platform Alertmanager selects AlertmanagerConfigs by.
	alertingLabel = "orama.cloud/alerting"
	// alertRoutingLabel names the AlertRouting that wrote an object. On a managed cluster an owner
	// reference cannot point across clusters, so this label is how ownership is told everywhere.
	alertRoutingLabel = "orama.cloud/alert-routing"

	alertRoutingConfigName = "orama-alert-routing"
	alertRoutingRulesName  = "orama-alert-routing-rules"
	// alertRouteSecretKey is the key of the URL in each copied receiver Secret.
	alertRouteSecretKey = "url"

	alertRoutingPhaseReady   = "Ready"
	alertRoutingPhasePending = "Pending"
	alertRoutingPhaseFailed  = "Failed"
	alertRoutingDelivered    = "Delivered"

	// alertRoutingResync puts back a target object deleted or edited by hand.
	alertRoutingResync = 10 * time.Minute
	// alertRoutingPoll looks again for a cluster or monitoring CRDs that are not there yet.
	alertRoutingPoll = time.Minute

	// watchdogAlert is kube-prometheus-stack's always-firing alert, which a heartbeat receiver gets.
	watchdogAlert = "Watchdog"
	// heartbeatDefaultInterval is a heartbeat receiver's interval when it names none (the CRD's
	// default too).
	heartbeatDefaultInterval = "1m"
)

// AlertRoutingReconciler writes each AlertRouting's alert routing onto its cluster.
type AlertRoutingReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// Clusters reaches a managed cluster from its kubeconfig. Nil means leafClients; tests inject
	// a fake.
	Clusters func(kubeconfig []byte) (client.Client, error)
}

//+kubebuilder:rbac:groups=orama.cloud,resources=alertroutings,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=orama.cloud,resources=alertroutings/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=orama.cloud,resources=alertroutings/finalizers,verbs=update
//+kubebuilder:rbac:groups=orama.cloud,resources=kubernetesclusters,verbs=get;list;watch
//+kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=monitoring.coreos.com,resources=alertmanagerconfigs,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=monitoring.coreos.com,resources=prometheusrules,verbs=get;list;watch;create;update;patch;delete

func (r *AlertRoutingReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var routing oramav1alpha1.AlertRouting
	if err := r.Get(ctx, req.NamespacedName, &routing); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	observed := routing.Status.DeepCopy()

	if !routing.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, &routing, observed)
	}
	// Registered before anything is written to the cluster.
	if !controllerutil.ContainsFinalizer(&routing, alertRoutingFinalizer) {
		controllerutil.AddFinalizer(&routing, alertRoutingFinalizer)
		if err := r.Update(ctx, &routing); err != nil {
			return settle(ctrl.Result{}, err)
		}
	}

	if other, err := r.routedBy(ctx, &routing); err != nil {
		return r.fail(ctx, &routing, observed, err)
	} else if other != "" {
		return r.fail(ctx, &routing, observed, &setError{"AlreadyRouted",
			fmt.Sprintf("cluster %s already routed by %s", clusterLabel(routing.Spec.ClusterRef), other)})
	}

	target, local, waiting, err := r.target(ctx, routing.Spec.ClusterRef)
	if err != nil {
		return r.fail(ctx, &routing, observed, err)
	}
	if waiting != "" {
		return r.pending(ctx, &routing, observed, "WaitingForCluster", waiting)
	}
	if !kindsInstalled(target, alertmanagerConfigGVK, prometheusRuleGVK) {
		return r.pending(ctx, &routing, observed, "MonitoringCRDsMissing", errMonitoringCRDsMissing.Error())
	}

	// Refused before anything is written, so a routing that is not ours gets no Secrets beside it.
	if err := claimable(ctx, target, alertmanagerConfigGVK, platformMonitoringNamespace, alertRoutingConfigName, routing.Name); err != nil {
		return r.fail(ctx, &routing, observed, err)
	}
	secrets, err := r.receiverSecrets(ctx, &routing)
	if err != nil {
		return r.fail(ctx, &routing, observed, err)
	}
	objects := append(secrets,
		alertmanagerConfigObject(platformMonitoringNamespace, alertRoutingClusterName(&routing.Spec), routing.Spec.Receivers),
		alertRoutingRulesObject(platformMonitoringNamespace))
	for _, object := range objects {
		if err := r.apply(ctx, target, local, &routing, object); err != nil {
			return r.fail(ctx, &routing, observed, err)
		}
	}
	if err := r.removeStaleSecrets(ctx, target, &routing, secrets); err != nil {
		return r.fail(ctx, &routing, observed, err)
	}

	names := make([]string, 0, len(routing.Spec.Receivers))
	for _, receiver := range routing.Spec.Receivers {
		names = append(names, receiver.Name)
	}
	sort.Strings(names)
	routing.Status.Receivers = int32(len(names))
	r.setStatus(&routing, alertRoutingPhaseReady, metav1.ConditionTrue, "Written",
		"receivers written: "+strings.Join(names, ", "))
	routing.Status.Message = ""
	return settle(ctrl.Result{RequeueAfter: alertRoutingResync}, r.writeStatus(ctx, &routing, observed))
}

// clusterLabel is how a clusterRef reads in a message.
func clusterLabel(clusterRef string) string {
	return firstNonEmpty(clusterRef, "local")
}

// alertRoutingClusterName titles the cluster's notifications.
func alertRoutingClusterName(spec *oramav1alpha1.AlertRoutingSpec) string {
	return firstNonEmpty(spec.ClusterName, spec.ClusterRef, "local")
}

// routedBy names the older AlertRouting for the same cluster, if there is one: only one routing
// per cluster is written, and the oldest wins (by name when two were created in the same second).
func (r *AlertRoutingReconciler) routedBy(ctx context.Context, routing *oramav1alpha1.AlertRouting) (string, error) {
	var routings oramav1alpha1.AlertRoutingList
	if err := r.List(ctx, &routings); err != nil {
		return "", err
	}
	for _, other := range routings.Items {
		if other.Name == routing.Name || other.Spec.ClusterRef != routing.Spec.ClusterRef || !other.DeletionTimestamp.IsZero() {
			continue
		}
		older := other.CreationTimestamp.Before(&routing.CreationTimestamp) ||
			(other.CreationTimestamp.Equal(&routing.CreationTimestamp) && other.Name < routing.Name)
		if older {
			return other.Name, nil
		}
	}
	return "", nil
}

// target is the client of the cluster whose alerts are routed and whether it is this cluster.
// When a managed cluster cannot be reached yet it returns a sentence saying what is awaited.
func (r *AlertRoutingReconciler) target(ctx context.Context, clusterRef string) (client.Client, bool, string, error) {
	if clusterRef == "" {
		return r.Client, true, "", nil
	}
	kubeconfig, waiting, err := managedClusterKubeconfig(ctx, r.Client, clusterRef)
	if err != nil || waiting != "" {
		return nil, false, waiting, err
	}
	if r.Clusters != nil {
		c, err := r.Clusters(kubeconfig)
		return c, false, "", err
	}
	_, c, err := leafClients(kubeconfig, platformMonitoringNamespace)
	if err != nil {
		return nil, false, "", err
	}
	return c, false, "", nil
}

// receiverURL is the Secret key holding a receiver's URL.
func receiverURL(receiver oramav1alpha1.AlertReceiver) oramav1alpha1.SecretKeyReference {
	if receiver.Slack != nil {
		return receiver.Slack.URLSecretRef
	}
	if receiver.Webhook != nil {
		return receiver.Webhook.URLSecretRef
	}
	if receiver.Heartbeat != nil {
		return receiver.Heartbeat.URLSecretRef
	}
	return oramav1alpha1.SecretKeyReference{}
}

// alertReceiverSecretName is the Secret a receiver's URL is copied to on the target cluster.
func alertReceiverSecretName(receiver string) string { return "alert-" + receiver }

// receiverSecrets reads every receiver's URL on this cluster and returns the Secrets that carry it
// to the target. A URL is never put in an error or a log.
func (r *AlertRoutingReconciler) receiverSecrets(ctx context.Context, routing *oramav1alpha1.AlertRouting) ([]*unstructured.Unstructured, error) {
	var scope *secretScope
	if routing.Spec.ClusterRef != "" {
		// A copy to another cluster keeps the production-credential boundary
		// (managedset_secret_scope.go).
		s, err := operatorSecretScope(ctx, r.Client, routing.Spec.ClusterRef)
		if err != nil {
			return nil, err
		}
		s.remedy = "give this cluster's AlertRouting its own Secret"
		scope = &s
	}
	objects := make([]*unstructured.Unstructured, 0, len(routing.Spec.Receivers))
	for _, receiver := range routing.Spec.Receivers {
		ref := receiverURL(receiver)
		var source corev1.Secret
		if err := r.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, &source); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, &setError{"SecretMissing", fmt.Sprintf("receiver %s: Secret %s/%s does not exist", receiver.Name, ref.Namespace, ref.Name)}
			}
			return nil, err
		}
		value := source.Data[ref.Key]
		if len(value) == 0 {
			return nil, &setError{"SecretMissing", fmt.Sprintf("receiver %s: Secret %s/%s has no key %s", receiver.Name, ref.Namespace, ref.Name, ref.Key)}
		}
		name := alertReceiverSecretName(receiver.Name)
		if scope != nil {
			if err := scope.refuse(oramav1alpha1.SetSecret{Namespace: ref.Namespace, Name: ref.Name}, name, &source); err != nil {
				return nil, err
			}
		}
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: platformMonitoringNamespace},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{alertRouteSecretKey: value},
		}
		data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(secret)
		if err != nil {
			return nil, err
		}
		object := &unstructured.Unstructured{Object: data}
		object.SetAPIVersion("v1")
		object.SetKind("Secret")
		unstructured.RemoveNestedField(object.Object, "metadata", "creationTimestamp")
		objects = append(objects, object)
	}
	return objects, nil
}

// alertmanagerConfigObject routes every alert of the cluster whose severity a receiver takes to
// that receiver, titled with the cluster's name (Prometheus' labels are the same on every cluster).
// A heartbeat receiver gets the always-firing Watchdog alert alone, re-sent every interval; its
// routes come first, so no other route can keep Watchdog from it. Each receiver's URL is the `url`
// key of its Secret alert-<name> in the same namespace.
func alertmanagerConfigObject(namespace, clusterName string, receivers []oramav1alpha1.AlertReceiver) *unstructured.Unstructured {
	sorted := append([]oramav1alpha1.AlertReceiver(nil), receivers...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	configs := []any{map[string]any{"name": "none"}}
	heartbeats := make([]any, 0, len(sorted))
	children := make([]any, 0, len(sorted))
	title := fmt.Sprintf(`[%s] {{ .Status | toUpper }} {{ .CommonLabels.alertname }}`, clusterName)
	for _, receiver := range sorted {
		config := map[string]any{"name": receiver.Name}
		url := map[string]any{"name": alertReceiverSecretName(receiver.Name), "key": alertRouteSecretKey}
		switch {
		case receiver.Slack != nil:
			slack := map[string]any{"apiURL": url, "sendResolved": true, "title": title,
				"text": `{{ range .Alerts }}{{ .Annotations.summary }} ({{ .Labels.namespace }}){{ "\n" }}{{ end }}`}
			if receiver.Slack.Channel != "" {
				slack["channel"] = receiver.Slack.Channel
			}
			config["slackConfigs"] = []any{slack}
		case receiver.Webhook != nil:
			config["webhookConfigs"] = []any{map[string]any{"urlSecret": url, "sendResolved": true}}
		case receiver.Heartbeat != nil:
			// Watchdog never resolves while alerting works, so only firing is sent.
			config["webhookConfigs"] = []any{map[string]any{"urlSecret": url, "sendResolved": false}}
			configs = append(configs, config)
			interval := firstNonEmpty(receiver.Heartbeat.Interval, heartbeatDefaultInterval)
			heartbeats = append(heartbeats, map[string]any{
				"receiver":       receiver.Name,
				"matchers":       []any{map[string]any{"name": "alertname", "matchType": "=", "value": watchdogAlert}},
				"groupWait":      "0s",
				"groupInterval":  interval,
				"repeatInterval": interval,
				"continue":       true,
			})
			continue
		}
		configs = append(configs, config)
		severities := receiver.Severities
		if len(severities) == 0 {
			severities = []string{"critical", "warning"}
		}
		children = append(children, map[string]any{
			"receiver": receiver.Name,
			"matchers": []any{map[string]any{"name": "severity", "matchType": "=~", "value": strings.Join(severities, "|")}},
			"continue": true,
		})
	}
	object := &unstructured.Unstructured{}
	object.SetGroupVersionKind(alertmanagerConfigGVK)
	object.SetNamespace(namespace)
	object.SetName(alertRoutingConfigName)
	object.Object["spec"] = map[string]any{
		"route": map[string]any{
			"receiver":       "none",
			"groupBy":        []any{"alertname", "namespace"},
			"groupWait":      "30s",
			"groupInterval":  "5m",
			"repeatInterval": "4h",
			"routes":         append(heartbeats, children...),
		},
		"receivers": configs,
	}
	return object
}

// alertRoutingRulesObject notices a routing Alertmanager has not loaded: no Alertmanager scraped,
// or one routing to its `null` receiver alone. alertmanager_receivers counts the receivers a route
// uses (Alertmanager v0.34 app/reloader.go), which is 1 with the chart's default configuration and
// at least 3 with this routing (its `none` and one per receiver).
func alertRoutingRulesObject(namespace string) *unstructured.Unstructured {
	return prometheusRuleObject(namespace, alertRoutingRulesName, nil, "orama.alert-routing", []alertRule{{
		Alert: "AlertRoutingMissing",
		Expr: fmt.Sprintf(`absent(alertmanager_config_hash{namespace=%q}) or (max(alertmanager_receivers{namespace=%q}) <= 1)`,
			namespace, namespace),
		For:      "30m",
		Severity: "warning",
		Summary:  "Alertmanager has not loaded this cluster's alert routing, so alerts reach no receiver (kubectl get alertroute; kubectl -n monitoring get alertmanagerconfig orama-alert-routing).",
	}})
}

// apply creates or updates one object on the target, writing only when it differs. An object of
// the same name that this AlertRouting did not write is refused and left as it is. On this cluster
// the AlertRouting is also the object's controller, so it is collected with it.
func (r *AlertRoutingReconciler) apply(ctx context.Context, target client.Client, local bool, routing *oramav1alpha1.AlertRouting, desired *unstructured.Unstructured) error {
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(desired.GroupVersionKind())
	live.SetNamespace(desired.GetNamespace())
	live.SetName(desired.GetName())
	_, err := controllerutil.CreateOrUpdate(ctx, target, live, func() error {
		if live.GetResourceVersion() != "" && live.GetLabels()[alertRoutingLabel] != routing.Name {
			return &setError{"NotManaged", fmt.Sprintf("%s %s/%s exists and is not managed by this AlertRouting",
				desired.GetKind(), desired.GetNamespace(), desired.GetName())}
		}
		labels := live.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[alertingLabel] = "true"
		labels[alertRoutingLabel] = routing.Name
		labels["app.kubernetes.io/managed-by"] = "orama-operator"
		live.SetLabels(labels)
		for key, value := range desired.Object {
			if key != "apiVersion" && key != "kind" && key != "metadata" && key != "status" {
				live.Object[key] = runtime.DeepCopyJSONValue(value)
			}
		}
		if local {
			return controllerutil.SetControllerReference(routing, live, r.Scheme)
		}
		return nil
	})
	if err == nil {
		return nil
	}
	if apimeta.IsNoMatchError(err) {
		return errMonitoringCRDsMissing
	}
	var refused *setError
	if errors.As(err, &refused) {
		return refused
	}
	return fmt.Errorf("write %s %s/%s: %w", desired.GetKind(), desired.GetNamespace(), desired.GetName(), err)
}

// claimable refuses an object of the name that another AlertRouting, or no AlertRouting, wrote.
func claimable(ctx context.Context, target client.Client, gvk schema.GroupVersionKind, namespace, name, owner string) error {
	object := &unstructured.Unstructured{}
	object.SetGroupVersionKind(gvk)
	if err := target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, object); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		if apimeta.IsNoMatchError(err) {
			return errMonitoringCRDsMissing
		}
		return err
	}
	if object.GetLabels()[alertRoutingLabel] != owner {
		return &setError{"NotManaged", fmt.Sprintf("%s %s/%s exists and is not managed by this AlertRouting", gvk.Kind, namespace, name)}
	}
	return nil
}

// removeStaleSecrets deletes the Secrets of receivers this AlertRouting no longer has.
func (r *AlertRoutingReconciler) removeStaleSecrets(ctx context.Context, target client.Client, routing *oramav1alpha1.AlertRouting, keep []*unstructured.Unstructured) error {
	wanted := map[string]bool{}
	for _, object := range keep {
		wanted[object.GetName()] = true
	}
	var secrets corev1.SecretList
	if err := target.List(ctx, &secrets, client.InNamespace(platformMonitoringNamespace),
		client.MatchingLabels{alertRoutingLabel: routing.Name}); err != nil {
		return err
	}
	for index := range secrets.Items {
		secret := &secrets.Items[index]
		if wanted[secret.Name] {
			continue
		}
		if err := target.Delete(ctx, secret); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// deleteOwned deletes one object on the target if this AlertRouting wrote it.
func deleteOwned(ctx context.Context, target client.Client, gvk schema.GroupVersionKind, namespace, name, owner string) error {
	object := &unstructured.Unstructured{}
	object.SetGroupVersionKind(gvk)
	if err := target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, object); err != nil {
		if apierrors.IsNotFound(err) || apimeta.IsNoMatchError(err) {
			return nil
		}
		return err
	}
	if object.GetLabels()[alertRoutingLabel] != owner {
		return nil
	}
	if err := target.Delete(ctx, object); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// finalize removes what this AlertRouting wrote on its cluster, then releases it. A cluster that is
// gone, going or not yet reachable has nothing to remove.
func (r *AlertRoutingReconciler) finalize(ctx context.Context, routing *oramav1alpha1.AlertRouting, observed *oramav1alpha1.AlertRoutingStatus) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(routing, alertRoutingFinalizer) {
		return ctrl.Result{}, nil
	}
	target, _, waiting, err := r.target(ctx, routing.Spec.ClusterRef)
	if err != nil {
		return r.fail(ctx, routing, observed, err)
	}
	if waiting == "" {
		for _, gvk := range []schema.GroupVersionKind{alertmanagerConfigGVK, prometheusRuleGVK} {
			name := alertRoutingConfigName
			if gvk == prometheusRuleGVK {
				name = alertRoutingRulesName
			}
			if err := deleteOwned(ctx, target, gvk, platformMonitoringNamespace, name, routing.Name); err != nil {
				return r.fail(ctx, routing, observed, err)
			}
		}
		if err := r.removeStaleSecrets(ctx, target, routing, nil); err != nil {
			return r.fail(ctx, routing, observed, err)
		}
	}
	controllerutil.RemoveFinalizer(routing, alertRoutingFinalizer)
	return settle(ctrl.Result{}, r.Update(ctx, routing))
}

// setStatus records the phase and the Delivered condition.
func (r *AlertRoutingReconciler) setStatus(routing *oramav1alpha1.AlertRouting, phase string, delivered metav1.ConditionStatus, reason, message string) {
	routing.Status.Phase = phase
	routing.Status.Message = message
	routing.Status.ObservedGeneration = routing.Generation
	if phase != alertRoutingPhaseReady {
		routing.Status.Receivers = 0
	}
	apimeta.SetStatusCondition(&routing.Status.Conditions, metav1.Condition{
		Type:               alertRoutingDelivered,
		Status:             delivered,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: routing.Generation,
	})
}

// pending records what the routing waits for and looks again shortly; nothing is written.
func (r *AlertRoutingReconciler) pending(ctx context.Context, routing *oramav1alpha1.AlertRouting, observed *oramav1alpha1.AlertRoutingStatus, reason, message string) (ctrl.Result, error) {
	r.setStatus(routing, alertRoutingPhasePending, metav1.ConditionFalse, reason, message)
	return settle(ctrl.Result{RequeueAfter: alertRoutingPoll}, r.writeStatus(ctx, routing, observed))
}

// fail records why the routing is not written. A *setError is the resource or a Secret as written:
// it is looked at again on a change and at the resync. Anything else is returned and retried.
func (r *AlertRoutingReconciler) fail(ctx context.Context, routing *oramav1alpha1.AlertRouting, observed *oramav1alpha1.AlertRoutingStatus, err error) (ctrl.Result, error) {
	reason := "Error"
	var refused *setError
	if errors.As(err, &refused) {
		reason = refused.reason
	} else if errors.Is(err, errMonitoringCRDsMissing) {
		return r.pending(ctx, routing, observed, "MonitoringCRDsMissing", err.Error())
	}
	r.setStatus(routing, alertRoutingPhaseFailed, metav1.ConditionFalse, reason, err.Error())
	if statusErr := r.writeStatus(ctx, routing, observed); statusErr != nil {
		return settle(ctrl.Result{}, statusErr)
	}
	if refused != nil {
		return ctrl.Result{RequeueAfter: alertRoutingResync}, nil
	}
	return ctrl.Result{}, err
}

// writeStatus patches the status only when it differs from what was read.
func (r *AlertRoutingReconciler) writeStatus(ctx context.Context, routing *oramav1alpha1.AlertRouting, observed *oramav1alpha1.AlertRoutingStatus) error {
	if reflect.DeepEqual(&routing.Status, observed) {
		return nil
	}
	base := routing.DeepCopy()
	base.Status = *observed.DeepCopy()
	return r.Status().Patch(ctx, routing, client.MergeFrom(base))
}

func (r *AlertRoutingReconciler) SetupWithManager(mgr ctrl.Manager) error {
	routingsWhere := func(match func(*oramav1alpha1.AlertRouting) bool) []reconcile.Request {
		var routings oramav1alpha1.AlertRoutingList
		if err := r.List(context.Background(), &routings); err != nil {
			return nil
		}
		var requests []reconcile.Request
		for index := range routings.Items {
			if match(&routings.Items[index]) {
				requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: routings.Items[index].Name}})
			}
		}
		return requests
	}
	// A receiver's Secret changing rewrites the copies of every routing that names it.
	forSecret := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		return routingsWhere(func(routing *oramav1alpha1.AlertRouting) bool {
			for _, receiver := range routing.Spec.Receivers {
				if ref := receiverURL(receiver); ref.Namespace == obj.GetNamespace() && ref.Name == obj.GetName() {
					return true
				}
			}
			return false
		})
	})
	// A cluster becoming Ready (or going away) reconciles the routings of its alerts.
	forCluster := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		return routingsWhere(func(routing *oramav1alpha1.AlertRouting) bool { return routing.Spec.ClusterRef == obj.GetName() })
	})
	// An AlertRouting going away lets a newer one for the same cluster take over.
	forSameCluster := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		changed, ok := obj.(*oramav1alpha1.AlertRouting)
		if !ok {
			return nil
		}
		return routingsWhere(func(routing *oramav1alpha1.AlertRouting) bool {
			return routing.Name != changed.Name && routing.Spec.ClusterRef == changed.Spec.ClusterRef
		})
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&oramav1alpha1.AlertRouting{}).
		Watches(&oramav1alpha1.AlertRouting{}, forSameCluster).
		Watches(&corev1.Secret{}, forSecret).
		Watches(&oramav1alpha1.KubernetesCluster{}, forCluster).
		Complete(r)
}
