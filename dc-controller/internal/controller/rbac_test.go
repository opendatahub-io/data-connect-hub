package controller

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

const (
	verbCreate = "create"
	verbDelete = "delete"
	verbGet    = "get"
	verbPatch  = "patch"
)

func TestControllerCanManageInitialConnectionTypes(t *testing.T) {
	role := loadManagerClusterRole(t, filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	requiredVerbs := map[string]bool{verbCreate: false, verbDelete: false}
	for _, rule := range role.Rules {
		if len(rule.ResourceNames) != 0 {
			continue
		}
		for _, group := range rule.APIGroups {
			for _, resource := range rule.Resources {
				for _, verb := range rule.Verbs {
					if group == "dataconnecthub.opendatahub.io" && resource == "initdataconnectiontypes" {
						if _, ok := requiredVerbs[verb]; ok {
							requiredVerbs[verb] = true
						}
					}
				}
			}
		}
	}
	for verb, granted := range requiredVerbs {
		if !granted {
			t.Errorf("controller RBAC must allow %s on initdataconnectiontypes", verb)
		}
	}
}

func TestControllerDCSRBACOnlyGrantsRequiredMutations(t *testing.T) {
	role := loadManagerClusterRole(t, filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	permissions := map[string]map[string]bool{}
	for _, rule := range role.Rules {
		if len(rule.ResourceNames) != 0 {
			continue
		}
		for _, group := range rule.APIGroups {
			if group != "dataconnecthub.opendatahub.io" {
				continue
			}
			for _, resource := range rule.Resources {
				if permissions[resource] == nil {
					permissions[resource] = map[string]bool{}
				}
				for _, verb := range rule.Verbs {
					permissions[resource][verb] = true
				}
			}
		}
	}

	for _, verb := range []string{verbGet, "list", "watch", "update"} {
		if !permissions["dataconnectservices"][verb] {
			t.Errorf("controller RBAC must allow %s on dataconnectservices", verb)
		}
	}
	for _, verb := range []string{verbCreate, verbPatch, verbDelete} {
		if permissions["dataconnectservices"][verb] {
			t.Errorf("controller RBAC must not allow %s on dataconnectservices", verb)
		}
	}

	if !permissions["dataconnectservices/status"]["update"] {
		t.Error("controller RBAC must allow update on dataconnectservices/status")
	}
	for _, verb := range []string{verbGet, verbPatch} {
		if permissions["dataconnectservices/status"][verb] {
			t.Errorf("controller RBAC must not allow %s on dataconnectservices/status", verb)
		}
	}
	if !permissions["dataconnectservices/finalizers"]["update"] {
		t.Error("controller RBAC must allow update on dataconnectservices/finalizers")
	}
}

// TestControllerSecretsRuleIsLeastPrivilege pins the secrets verbs of the
// generated ClusterRole. get/list/watch/patch cover the migration watchers,
// database-secret validation, and synced-annotation cleanup. create/patch/
// delete must also be held so the controller can bind the
// rest-service-secret-access ClusterRole to the REST service account without
// the bind verb (RBAC escalation prevention). update is needed by none of
// these paths; any change to this set must update this test deliberately.
func TestControllerSecretsRuleIsLeastPrivilege(t *testing.T) {
	rules := loadManagerClusterRole(t, filepath.Join("..", "..", "config", "rbac", "role.yaml")).Rules
	want := map[string]bool{
		verbCreate: true, verbDelete: true, verbGet: true,
		"list": true, verbPatch: true, "watch": true,
	}
	if got := secretsVerbs(rules); !reflect.DeepEqual(got, want) {
		t.Errorf("controller secrets verbs = %v, want exactly %v", got, want)
	}
}

// TestChartSecretsRuleMatchesGeneratedRole guards the manually synced
// chart copy of the manager role against drift from the generated one.
func TestChartSecretsRuleMatchesGeneratedRole(t *testing.T) {
	generated := secretsVerbs(loadManagerClusterRole(t, filepath.Join("..", "..", "config", "rbac", "role.yaml")).Rules)
	chart := secretsVerbs(loadChartManagerClusterRoleRules(t))
	if !reflect.DeepEqual(chart, generated) {
		t.Errorf("chart secrets verbs %v do not match generated role %v", chart, generated)
	}
}

func loadManagerClusterRole(t *testing.T, path string) *rbacv1.ClusterRole {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var role rbacv1.ClusterRole
	if err := yaml.Unmarshal(data, &role); err != nil {
		t.Fatal(err)
	}
	return &role
}

func loadChartManagerClusterRoleRules(t *testing.T) []rbacv1.PolicyRule {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "charts", "templates", "rbac.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	neutralized := regexp.MustCompile(`\{\{[^}]*\}\}`).ReplaceAllString(string(data), "template")
	for doc := range strings.SplitSeq(neutralized, "\n---") {
		var partial struct {
			Kind  string              `json:"kind"`
			Rules []rbacv1.PolicyRule `json:"rules"`
		}
		if err := yaml.Unmarshal([]byte(doc), &partial); err != nil {
			continue
		}
		if partial.Kind == "ClusterRole" {
			return partial.Rules
		}
	}
	t.Fatal("no ClusterRole found in charts/templates/rbac.yaml")
	return nil
}

func secretsVerbs(rules []rbacv1.PolicyRule) map[string]bool {
	verbs := map[string]bool{}
	for _, rule := range rules {
		if len(rule.ResourceNames) != 0 {
			continue
		}
		for _, group := range rule.APIGroups {
			if group != "" {
				continue
			}
			for _, resource := range rule.Resources {
				if resource == "secrets" {
					for _, verb := range rule.Verbs {
						verbs[verb] = true
					}
				}
			}
		}
	}
	return verbs
}
