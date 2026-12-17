// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	yamlutil "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	oramav1alpha1 "github.com/oramasearch/orama-operator/api/v1alpha1"
)

// A cluster without an AlertRouting sends every alert to Alertmanager's null receiver, so it can be
// down for days with nobody told (orama-operator#1216). Every cluster folder, the ones with a
// cluster.yaml, holds exactly one AlertRouting for that cluster with at least one receiver, so a
// new cluster cannot ship silent.
func TestEveryExampleClusterRoutesAlerts(t *testing.T) {
	clusterFiles, err := filepath.Glob(filepath.Join(clustersDir(), "*", "cluster.yaml"))
	if err != nil || len(clusterFiles) == 0 {
		t.Fatalf("no cluster folders in %s: %v", clustersDir(), err)
	}
	for _, clusterFile := range clusterFiles {
		dir := filepath.Dir(clusterFile)
		var cluster oramav1alpha1.KubernetesCluster
		readDocument(t, clusterFile, &cluster)
		files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var routings []oramav1alpha1.AlertRouting
		for _, file := range files {
			routings = append(routings, alertRoutingsIn(t, file)...)
		}
		if len(routings) != 1 {
			t.Errorf("%s holds %d AlertRoutings, want one: its alerts must go somewhere", filepath.Base(dir), len(routings))
			continue
		}
		routing := routings[0]
		if routing.Spec.ClusterRef != cluster.Name {
			t.Errorf("%s: AlertRouting %s routes cluster %q, not %q", filepath.Base(dir), routing.Name, routing.Spec.ClusterRef, cluster.Name)
		}
		if len(routing.Spec.Receivers) == 0 {
			t.Errorf("%s: AlertRouting %s has no receiver", filepath.Base(dir), routing.Name)
		}
	}
}

// readDocument decodes a single-document YAML file.
func readDocument(t *testing.T, file string, into any) {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, into); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
}

// alertRoutingsIn is every AlertRouting among a file's YAML documents.
func alertRoutingsIn(t *testing.T, file string) []oramav1alpha1.AlertRouting {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	decoder := yamlutil.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	var routings []oramav1alpha1.AlertRouting
	for {
		// Every document is read as raw JSON first: another kind's spec need not fit AlertRouting's.
		var document json.RawMessage
		if err := decoder.Decode(&document); err != nil {
			if errors.Is(err, io.EOF) {
				return routings
			}
			t.Fatalf("%s: %v", file, err)
		}
		var meta struct{ Kind string }
		if err := json.Unmarshal(document, &meta); err != nil || meta.Kind != "AlertRouting" {
			continue
		}
		var routing oramav1alpha1.AlertRouting
		if err := json.Unmarshal(document, &routing); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		routings = append(routings, routing)
	}
}
