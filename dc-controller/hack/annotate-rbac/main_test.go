package main

import (
	"bytes"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

func roleYAML(t *testing.T, rules []rbacv1.PolicyRule) []byte {
	t.Helper()
	role := rbacv1.ClusterRole{
		TypeMeta:   metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{Name: "manager-role"},
		Rules:      rules,
	}
	data, err := yaml.Marshal(role)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestAnnotateExactDelegationIsIdempotent(t *testing.T) {
	data := roleYAML(t, approvedDelegation())
	result, err := annotate(data)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(result), verbsLine); got != 3 {
		t.Fatalf("got %d rule-scoped justifications, want 3", got)
	}
	again, err := annotate(result)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(result, again) {
		t.Fatal("repeated annotation changed the generated manifest")
	}
}

func TestAnnotateRejectsBroaderDelegation(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*rbacv1.PolicyRule)
	}{
		{"unscoped", func(r *rbacv1.PolicyRule) { r.ResourceNames = nil }},
		{"wildcard name", func(r *rbacv1.PolicyRule) { r.ResourceNames = []string{"*"} }},
		{"extra name", func(r *rbacv1.PolicyRule) { r.ResourceNames = append(r.ResourceNames, "unrelated-role") }},
		{"extra verb", func(r *rbacv1.PolicyRule) { r.Verbs = append(r.Verbs, "impersonate") }},
		{"extra resource", func(r *rbacv1.PolicyRule) { r.Resources = append(r.Resources, "roles") }},
		{"extra API group", func(r *rbacv1.PolicyRule) { r.APIGroups = append(r.APIGroups, "*") }},
		{"non-resource URL", func(r *rbacv1.PolicyRule) { r.NonResourceURLs = []string{"*"} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			rules := approvedDelegation()
			test.mutate(&rules[0])
			if _, err := annotate(roleYAML(t, rules)); err == nil {
				t.Fatal("broader delegation was accepted for scanner suppression")
			}
		})
	}
}

func TestAnnotateRejectsMissingAndDuplicatePolicies(t *testing.T) {
	for name, rules := range map[string][]rbacv1.PolicyRule{
		"missing":   approvedDelegation()[:2],
		"duplicate": append(approvedDelegation(), approvedDelegation()[0]),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := annotate(roleYAML(t, rules)); err == nil {
				t.Fatal("incomplete/duplicate delegation was accepted")
			}
		})
	}
}
