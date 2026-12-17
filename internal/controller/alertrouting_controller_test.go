// SPDX-License-Identifier: MIT

package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	oramav1alpha1 "github.com/oramasearch/orama-operator/api/v1alpha1"
)

// The monitoring CRDs are not in the envtest assets, so these run on the fake client with a REST
// mapper that serves them, as the other monitoring tests do (oramacloudv1_monitoring_test.go).

const testSlackURL = "https://hooks.example.com/services/T000/B000/secret-token"

// alertRoutingCluster is a cluster's client: with the monitoring CRDs installed or not.
func alertRoutingCluster(t *testing.T, monitoring bool, objects ...client.Object) client.Client {
	t.Helper()
	builder := fake.NewClientBuilder().WithScheme(newLakeScheme(t)).WithObjects(objects...).
		WithStatusSubresource(&oramav1alpha1.AlertRouting{})
	if monitoring {
		mapper := apimeta.NewDefaultRESTMapper(nil)
		for _, gvk := range []schema.GroupVersionKind{alertmanagerConfigGVK, prometheusRuleGVK} {
			mapper.Add(gvk, apimeta.RESTScopeNamespace)
		}
		builder = builder.WithRESTMapper(mapper)
	}
	return builder.Build()
}

func slackRouting(name, clusterRef string, severities ...string) *oramav1alpha1.AlertRouting {
	return &oramav1alpha1.AlertRouting{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name), CreationTimestamp: metav1.NewTime(time.Unix(1_800_000_000, 0))},
		Spec: oramav1alpha1.AlertRoutingSpec{
			ClusterRef:  clusterRef,
			ClusterName: "eu-1",
			Receivers: []oramav1alpha1.AlertReceiver{{
				Name:       "ops",
				Severities: severities,
				Slack: &oramav1alpha1.SlackAlertReceiver{
					URLSecretRef: oramav1alpha1.SecretKeyReference{Name: "alert-slack", Namespace: "orama-system", Key: "url"},
				},
			}},
		},
	}
}

func slackSecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "alert-slack", Namespace: "orama-system"},
		Data:       map[string][]byte{"url": []byte(testSlackURL)},
	}
}

// reconcileRouting reconciles the named AlertRouting twice (the first pass adds the finalizer)
// and returns it as stored.
func reconcileRouting(t *testing.T, r *AlertRoutingReconciler, name string) *oramav1alpha1.AlertRouting {
	t.Helper()
	for range 2 {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}); err != nil {
			t.Fatalf("reconcile %s: %v", name, err)
		}
	}
	var routing oramav1alpha1.AlertRouting
	if err := r.Get(context.Background(), types.NamespacedName{Name: name}, &routing); err != nil {
		t.Fatal(err)
	}
	return &routing
}

func routingConfig(t *testing.T, c client.Client) *unstructured.Unstructured {
	t.Helper()
	object := &unstructured.Unstructured{}
	object.SetGroupVersionKind(alertmanagerConfigGVK)
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: platformMonitoringNamespace, Name: alertRoutingConfigName}, object); err != nil {
		t.Fatalf("AlertmanagerConfig %s: %v", alertRoutingConfigName, err)
	}
	return object
}

// childRoute is the route and receiver of one receiver in the AlertmanagerConfig.
func childRoute(t *testing.T, config *unstructured.Unstructured, name string) (route, receiver map[string]any) {
	t.Helper()
	routes, _, _ := unstructured.NestedSlice(config.Object, "spec", "route", "routes")
	for _, item := range routes {
		if item.(map[string]any)["receiver"] == name {
			route = item.(map[string]any)
		}
	}
	receivers, _, _ := unstructured.NestedSlice(config.Object, "spec", "receivers")
	for _, item := range receivers {
		if item.(map[string]any)["name"] == name {
			receiver = item.(map[string]any)
		}
	}
	if route == nil || receiver == nil {
		t.Fatalf("no route or receiver %s in %v", name, config.Object["spec"])
	}
	return route, receiver
}

func severityMatcher(t *testing.T, route map[string]any) string {
	t.Helper()
	matchers := route["matchers"].([]any)
	if len(matchers) != 1 {
		t.Fatalf("matchers %v", matchers)
	}
	matcher := matchers[0].(map[string]any)
	if matcher["name"] != "severity" || matcher["matchType"] != "=~" {
		t.Fatalf("matcher %v is not a severity regex", matcher)
	}
	return matcher["value"].(string)
}

func TestAlertRoutingWritesTheClustersSlackRouting(t *testing.T) {
	c := alertRoutingCluster(t, true, slackRouting("local", ""), slackSecret())
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	routing := reconcileRouting(t, r, "local")
	if routing.Status.Phase != alertRoutingPhaseReady || routing.Status.Receivers != 1 {
		t.Fatalf("status %+v, want Ready with 1 receiver", routing.Status)
	}
	if delivered := apimeta.FindStatusCondition(routing.Status.Conditions, alertRoutingDelivered); delivered == nil ||
		delivered.Status != metav1.ConditionTrue || !strings.Contains(delivered.Message, "ops") {
		t.Errorf("Delivered condition %+v does not name the receiver", delivered)
	}

	config := routingConfig(t, c)
	if config.GetLabels()[alertingLabel] != "true" {
		t.Errorf("labels %v: the platform Alertmanager selects %s=true", config.GetLabels(), alertingLabel)
	}
	if !metav1.IsControlledBy(config, routing) {
		t.Error("the AlertRouting is not the controller of its AlertmanagerConfig on its own cluster")
	}
	root, _, _ := unstructured.NestedMap(config.Object, "spec", "route")
	if root["receiver"] != "none" || root["repeatInterval"] != "4h" {
		t.Errorf("root route %v", root)
	}
	route, receiver := childRoute(t, config, "ops")
	if route["continue"] != true {
		t.Error("a receiver's route does not continue, so a later receiver would miss the alert")
	}
	if value := severityMatcher(t, route); value != "critical|warning" {
		t.Errorf("severity matcher %q, want the default critical|warning", value)
	}
	slack := receiver["slackConfigs"].([]any)[0].(map[string]any)
	apiURL := slack["apiURL"].(map[string]any)
	if apiURL["name"] != "alert-ops" || apiURL["key"] != alertRouteSecretKey {
		t.Errorf("apiURL %v, want Secret alert-ops key url", apiURL)
	}
	if title, _ := slack["title"].(string); !strings.Contains(title, "[eu-1]") {
		t.Errorf("title %q does not name the cluster", title)
	}

	var copied corev1.Secret
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: platformMonitoringNamespace, Name: "alert-ops"}, &copied); err != nil {
		t.Fatal(err)
	}
	if string(copied.Data[alertRouteSecretKey]) != testSlackURL || len(copied.Data) != 1 {
		t.Errorf("the copied Secret holds %d keys, want the URL under %s alone", len(copied.Data), alertRouteSecretKey)
	}
	if copied.Labels[alertingLabel] != "true" || copied.Labels["app.kubernetes.io/managed-by"] != "orama-operator" {
		t.Errorf("copied Secret labels %v", copied.Labels)
	}

	rule := &unstructured.Unstructured{}
	rule.SetGroupVersionKind(prometheusRuleGVK)
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: platformMonitoringNamespace, Name: alertRoutingRulesName}, rule); err != nil {
		t.Fatalf("the AlertRoutingMissing rule is not written: %v", err)
	}
}

func TestAlertRoutingDeliversOnlyTheReceiversSeverities(t *testing.T) {
	c := alertRoutingCluster(t, true, slackRouting("local", "", "critical"), slackSecret())
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	reconcileRouting(t, r, "local")
	route, _ := childRoute(t, routingConfig(t, c), "ops")
	if value := severityMatcher(t, route); value != "critical" {
		t.Errorf("severity matcher %q, want critical", value)
	}
}

func TestAlertRoutingWritesAWebhookReceiver(t *testing.T) {
	routing := slackRouting("local", "")
	routing.Spec.Receivers[0] = oramav1alpha1.AlertReceiver{
		Name:    "pager",
		Webhook: &oramav1alpha1.WebhookAlertReceiver{URLSecretRef: oramav1alpha1.SecretKeyReference{Name: "alert-slack", Namespace: "orama-system", Key: "url"}},
	}
	c := alertRoutingCluster(t, true, routing, slackSecret())
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	reconcileRouting(t, r, "local")
	_, receiver := childRoute(t, routingConfig(t, c), "pager")
	webhooks, _ := receiver["webhookConfigs"].([]any)
	if len(webhooks) != 1 {
		t.Fatalf("receiver %v has no webhookConfigs", receiver)
	}
	urlSecret := webhooks[0].(map[string]any)["urlSecret"].(map[string]any)
	if urlSecret["name"] != "alert-pager" || urlSecret["key"] != alertRouteSecretKey {
		t.Errorf("urlSecret %v, want Secret alert-pager key url", urlSecret)
	}
	if receiver["slackConfigs"] != nil {
		t.Error("a webhook receiver also has a Slack config")
	}
}

func TestAlertRoutingNamesAMissingSecretKeyButNeverTheURL(t *testing.T) {
	secret := slackSecret()
	secret.Data = map[string][]byte{"webhook": []byte(testSlackURL)}
	c := alertRoutingCluster(t, true, slackRouting("local", ""), secret)
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	routing := reconcileRouting(t, r, "local")
	if routing.Status.Phase != alertRoutingPhaseFailed {
		t.Fatalf("phase %s, want Failed", routing.Status.Phase)
	}
	message := routing.Status.Message
	if !strings.Contains(message, "orama-system/alert-slack") || !strings.Contains(message, "key url") {
		t.Errorf("message %q does not name the Secret and key", message)
	}
	for _, condition := range routing.Status.Conditions {
		if strings.Contains(condition.Message, "hooks.example.com") {
			t.Fatalf("condition %s carries the URL", condition.Type)
		}
	}
	if strings.Contains(message, "hooks.example.com") {
		t.Fatal("the status message carries the URL")
	}
	var configs unstructured.UnstructuredList
	configs.SetGroupVersionKind(alertmanagerConfigGVK)
	if err := c.List(context.Background(), &configs); err != nil || len(configs.Items) != 0 {
		t.Errorf("%d AlertmanagerConfigs written without the receiver's URL (%v)", len(configs.Items), err)
	}

	// And a Secret that does not exist at all.
	if err := c.Delete(context.Background(), secret); err != nil {
		t.Fatal(err)
	}
	routing = reconcileRouting(t, r, "local")
	if routing.Status.Phase != alertRoutingPhaseFailed || !strings.Contains(routing.Status.Message, "orama-system/alert-slack does not exist") {
		t.Errorf("status %+v does not name the missing Secret", routing.Status)
	}
}

func TestAlertRoutingWaitsForTheMonitoringCRDs(t *testing.T) {
	c := alertRoutingCluster(t, false, slackRouting("local", ""), slackSecret())
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	routing := reconcileRouting(t, r, "local")
	if routing.Status.Phase != alertRoutingPhasePending || routing.Status.Message != errMonitoringCRDsMissing.Error() {
		t.Fatalf("status %+v, want Pending on the monitoring CRDs", routing.Status)
	}
	var secrets corev1.SecretList
	if err := c.List(context.Background(), &secrets, client.InNamespace(platformMonitoringNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(secrets.Items) != 0 {
		t.Errorf("%d Secrets written before the monitoring CRDs exist", len(secrets.Items))
	}
}

func TestDeletingAnAlertRoutingRemovesWhatItWrote(t *testing.T) {
	c := alertRoutingCluster(t, true, slackRouting("local", ""), slackSecret())
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	routing := reconcileRouting(t, r, "local")
	if err := c.Delete(context.Background(), routing); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "local"}}); err != nil {
		t.Fatal(err)
	}
	for _, gvk := range []schema.GroupVersionKind{alertmanagerConfigGVK, prometheusRuleGVK} {
		var list unstructured.UnstructuredList
		list.SetGroupVersionKind(gvk)
		if err := c.List(context.Background(), &list, client.InNamespace(platformMonitoringNamespace)); err != nil {
			t.Fatal(err)
		}
		if len(list.Items) != 0 {
			t.Errorf("%d %s left after the AlertRouting was deleted", len(list.Items), gvk.Kind)
		}
	}
	var secrets corev1.SecretList
	if err := c.List(context.Background(), &secrets, client.InNamespace(platformMonitoringNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(secrets.Items) != 0 {
		t.Errorf("receiver Secrets left after the AlertRouting was deleted: %d", len(secrets.Items))
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "local"}, &oramav1alpha1.AlertRouting{}); err == nil {
		t.Error("the AlertRouting was not released")
	}
}

func TestASecondAlertRoutingForOneClusterFails(t *testing.T) {
	first := slackRouting("first", "")
	second := slackRouting("second", "")
	second.CreationTimestamp = metav1.NewTime(first.CreationTimestamp.Add(time.Minute))
	c := alertRoutingCluster(t, true, first, second, slackSecret())
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	if routing := reconcileRouting(t, r, "first"); routing.Status.Phase != alertRoutingPhaseReady {
		t.Fatalf("the first routing is %s: %s", routing.Status.Phase, routing.Status.Message)
	}
	routing := reconcileRouting(t, r, "second")
	if routing.Status.Phase != alertRoutingPhaseFailed || routing.Status.Message != "cluster local already routed by first" {
		t.Errorf("the newer routing's status %+v", routing.Status)
	}
	if config := routingConfig(t, c); config.GetLabels()[alertRoutingLabel] != "first" {
		t.Errorf("the routing is now %s's", config.GetLabels()[alertRoutingLabel])
	}
}

func TestAnAlertmanagerConfigItDidNotWriteIsLeftAlone(t *testing.T) {
	theirs := &unstructured.Unstructured{}
	theirs.SetGroupVersionKind(alertmanagerConfigGVK)
	theirs.SetNamespace(platformMonitoringNamespace)
	theirs.SetName(alertRoutingConfigName)
	theirs.Object["spec"] = map[string]any{"route": map[string]any{"receiver": "theirs"}}
	c := alertRoutingCluster(t, true, slackRouting("local", ""), slackSecret(), theirs)
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	routing := reconcileRouting(t, r, "local")
	if routing.Status.Phase != alertRoutingPhaseFailed || !strings.Contains(routing.Status.Message, "exists and is not managed by this AlertRouting") {
		t.Fatalf("status %+v", routing.Status)
	}
	config := routingConfig(t, c)
	if receiver, _, _ := unstructured.NestedString(config.Object, "spec", "route", "receiver"); receiver != "theirs" || len(config.GetLabels()) != 0 {
		t.Errorf("the existing AlertmanagerConfig was changed: %v", config.Object)
	}
	var secrets corev1.SecretList
	if err := c.List(context.Background(), &secrets, client.InNamespace(platformMonitoringNamespace)); err != nil || len(secrets.Items) != 0 {
		t.Errorf("%d receiver Secrets written beside a routing that is not ours (%v)", len(secrets.Items), err)
	}
}

// A managed cluster's routing is written through its kubeconfig, labelled rather than owned, and
// a production receiver Secret never reaches a nonprod cluster.
func TestAManagedClustersRoutingKeepsTheProductionBoundary(t *testing.T) {
	objects := append(managedCluster("example-nonprod", "westus2", "nonprod"), slackSecret())
	production := slackRouting("production", "")
	nonprod := slackRouting("nonprod", "example-nonprod")
	nonprod.Spec.Receivers[0].Slack.URLSecretRef.Name = "alert-slack-nonprod"
	nonprodSecret := slackSecret()
	nonprodSecret.Name = "alert-slack-nonprod"
	managing := alertRoutingCluster(t, true, append(objects, production, nonprod, nonprodSecret)...)
	leaf := alertRoutingCluster(t, true)
	r := &AlertRoutingReconciler{Client: managing, Scheme: managing.Scheme(), Clusters: func(kubeconfig []byte) (client.Client, error) {
		if string(kubeconfig) != "kubeconfig-of-example-nonprod" {
			t.Fatalf("reached a cluster with kubeconfig %q", kubeconfig)
		}
		return leaf, nil
	}}

	routing := reconcileRouting(t, r, "nonprod")
	if routing.Status.Phase != alertRoutingPhaseReady {
		t.Fatalf("status %+v", routing.Status)
	}
	config := routingConfig(t, leaf)
	if config.GetLabels()[alertRoutingLabel] != "nonprod" || len(config.GetOwnerReferences()) != 0 {
		t.Errorf("the managed cluster's routing has labels %v and owners %v", config.GetLabels(), config.GetOwnerReferences())
	}
	if title := childSlackTitle(t, config); !strings.Contains(title, "[eu-1]") {
		t.Errorf("title %q", title)
	}

	// The managing cluster's own routing names alert-slack, so it is production.
	nonprod.Spec.Receivers[0].Slack.URLSecretRef.Name = "alert-slack"
	stored := &oramav1alpha1.AlertRouting{}
	if err := managing.Get(context.Background(), types.NamespacedName{Name: "nonprod"}, stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec = nonprod.Spec
	if err := managing.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}
	routing = reconcileRouting(t, r, "nonprod")
	if routing.Status.Phase != alertRoutingPhaseFailed || !strings.Contains(routing.Status.Message, "production credential") {
		t.Errorf("a production receiver Secret was not refused for a nonprod cluster: %+v", routing.Status)
	}
}

func childSlackTitle(t *testing.T, config *unstructured.Unstructured) string {
	t.Helper()
	_, receiver := childRoute(t, config, "ops")
	title, _ := receiver["slackConfigs"].([]any)[0].(map[string]any)["title"].(string)
	return title
}

// heartbeatRouting is slackRouting with a heartbeat receiver named "watchdog" beside "ops". The
// name sorts after "ops", so the heartbeat route coming first is the rendering's doing.
func heartbeatRouting(interval string) *oramav1alpha1.AlertRouting {
	routing := slackRouting("local", "")
	routing.Spec.Receivers = append(routing.Spec.Receivers, oramav1alpha1.AlertReceiver{
		Name: "watchdog",
		Heartbeat: &oramav1alpha1.HeartbeatAlertReceiver{
			URLSecretRef: oramav1alpha1.SecretKeyReference{Name: "alert-slack", Namespace: "orama-system", Key: "url"},
			Interval:     interval,
		},
	})
	return routing
}

// heartbeatRoute checks the heartbeat receiver's route and webhook and returns the route.
func heartbeatRoute(t *testing.T, c client.Client, wantInterval string) map[string]any {
	t.Helper()
	config := routingConfig(t, c)
	route, receiver := childRoute(t, config, "watchdog")
	matchers := route["matchers"].([]any)
	if len(matchers) != 1 {
		t.Fatalf("heartbeat matchers %v, want alertname alone", matchers)
	}
	if matcher := matchers[0].(map[string]any); matcher["name"] != "alertname" || matcher["matchType"] != "=" || matcher["value"] != "Watchdog" {
		t.Errorf("heartbeat matcher %v, want alertname=\"Watchdog\"", matcher)
	}
	if route["groupWait"] != "0s" || route["groupInterval"] != wantInterval || route["repeatInterval"] != wantInterval {
		t.Errorf("heartbeat route %v, want groupWait 0s and groupInterval and repeatInterval %s", route, wantInterval)
	}
	if route["continue"] != true {
		t.Error("the heartbeat route does not continue, so Watchdog would stop there")
	}
	webhooks, _ := receiver["webhookConfigs"].([]any)
	if len(webhooks) != 1 || receiver["slackConfigs"] != nil {
		t.Fatalf("heartbeat receiver %v, want one webhook config alone", receiver)
	}
	webhook := webhooks[0].(map[string]any)
	if webhook["sendResolved"] != false {
		t.Errorf("heartbeat webhook %v sends resolutions", webhook)
	}
	if urlSecret := webhook["urlSecret"].(map[string]any); urlSecret["name"] != "alert-watchdog" || urlSecret["key"] != alertRouteSecretKey {
		t.Errorf("urlSecret %v, want Secret alert-watchdog key url", urlSecret)
	}
	return route
}

func TestAlertRoutingWritesAHeartbeatReceiverFirst(t *testing.T) {
	c := alertRoutingCluster(t, true, heartbeatRouting(""), slackSecret())
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	routing := reconcileRouting(t, r, "local")
	if routing.Status.Phase != alertRoutingPhaseReady || routing.Status.Receivers != 2 {
		t.Fatalf("status %+v, want Ready with 2 receivers", routing.Status)
	}
	heartbeatRoute(t, c, heartbeatDefaultInterval)

	config := routingConfig(t, c)
	routes, _, _ := unstructured.NestedSlice(config.Object, "spec", "route", "routes")
	if len(routes) != 2 || routes[0].(map[string]any)["receiver"] != "watchdog" {
		t.Errorf("routes %v, want the heartbeat route first", routes)
	}
	// The Slack route still takes severities alone, so Watchdog (severity none) never reaches it.
	slack, _ := childRoute(t, config, "ops")
	if value := severityMatcher(t, slack); value != "critical|warning" {
		t.Errorf("Slack severity matcher %q", value)
	}

	var copied corev1.Secret
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: platformMonitoringNamespace, Name: "alert-watchdog"}, &copied); err != nil {
		t.Fatalf("the heartbeat URL is not copied: %v", err)
	}
	if string(copied.Data[alertRouteSecretKey]) != testSlackURL || len(copied.Data) != 1 {
		t.Errorf("the copied heartbeat Secret holds %d keys, want the URL under %s alone", len(copied.Data), alertRouteSecretKey)
	}
}

func TestAHeartbeatReceiversIntervalSetsBothIntervals(t *testing.T) {
	c := alertRoutingCluster(t, true, heartbeatRouting("30s"), slackSecret())
	r := &AlertRoutingReconciler{Client: c, Scheme: c.Scheme()}
	reconcileRouting(t, r, "local")
	heartbeatRoute(t, c, "30s")
}

// The API server refuses a receiver that is not exactly one kind, a heartbeat receiver with
// severities, and an interval outside the pattern; it defaults the interval to 1m.
func TestAlertReceiverValidationEnvtest(t *testing.T) {
	kube := startLakeEnvtest(t)
	ctx := context.Background()
	url := oramav1alpha1.SecretKeyReference{Name: "alert-heartbeat", Namespace: "orama-system", Key: "url"}
	routing := func(name string, receiver oramav1alpha1.AlertReceiver) *oramav1alpha1.AlertRouting {
		receiver.Name = "heartbeat"
		return &oramav1alpha1.AlertRouting{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       oramav1alpha1.AlertRoutingSpec{Receivers: []oramav1alpha1.AlertReceiver{receiver}},
		}
	}
	for _, tc := range []struct {
		name, want string
		receiver   oramav1alpha1.AlertReceiver
	}{
		{"slack-and-heartbeat", "a receiver is exactly one of slack, webhook and heartbeat", oramav1alpha1.AlertReceiver{
			Slack:     &oramav1alpha1.SlackAlertReceiver{URLSecretRef: url},
			Heartbeat: &oramav1alpha1.HeartbeatAlertReceiver{URLSecretRef: url},
		}},
		{"none", "a receiver is exactly one of slack, webhook and heartbeat", oramav1alpha1.AlertReceiver{}},
		{"heartbeat-severities", "a heartbeat receiver takes no severities", oramav1alpha1.AlertReceiver{
			Severities: []string{"critical"},
			Heartbeat:  &oramav1alpha1.HeartbeatAlertReceiver{URLSecretRef: url},
		}},
		{"heartbeat-hours", "interval", oramav1alpha1.AlertReceiver{
			Heartbeat: &oramav1alpha1.HeartbeatAlertReceiver{URLSecretRef: url, Interval: "1h"},
		}},
	} {
		if err := kube.Create(ctx, routing(tc.name, tc.receiver)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want a refusal naming %q", tc.name, err, tc.want)
		}
	}

	valid := routing("heartbeat", oramav1alpha1.AlertReceiver{Heartbeat: &oramav1alpha1.HeartbeatAlertReceiver{URLSecretRef: url}})
	if err := kube.Create(ctx, valid); err != nil {
		t.Fatalf("a heartbeat receiver was refused: %v", err)
	}
	if interval := valid.Spec.Receivers[0].Heartbeat.Interval; interval != heartbeatDefaultInterval {
		t.Errorf("interval defaulted to %q, want %s", interval, heartbeatDefaultInterval)
	}
}
