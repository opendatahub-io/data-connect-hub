package controller

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

const (
	verbCreate   = "create"
	verbDelete   = "delete"
	verbGet      = "get"
	verbPatch    = "patch"
	verbList     = "list"
	verbEscalate = "escalate"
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

	for _, verb := range []string{verbGet, verbList, "watch", "update"} {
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

// Direct Secret permissions belong only in runtime namespace Roles. The
// cluster-bound manager role must delegate named roles instead.
func TestControllerSecretsRuleIsLeastPrivilege(t *testing.T) {
	rules := loadManagerClusterRole(t, filepath.Join("..", "..", "config", "rbac", "role.yaml")).Rules
	want := map[string]bool{}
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

func loadManagerClusterRole(t interface {
	Helper()
	Fatal(...any)
}, path string) *rbacv1.ClusterRole {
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
		for _, group := range rule.APIGroups {
			if group != "" && group != "*" {
				continue
			}
			for _, resource := range rule.Resources {
				if resource == testSecretResource || resource == "*" {
					for _, verb := range rule.Verbs {
						verbs[verb] = true
					}
				}
			}
		}
	}
	return verbs
}

func TestSecretPolicyChecksIncludeNamedAndWildcardGrants(t *testing.T) {
	for _, rule := range []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{testSecretResource}, ResourceNames: []string{testCredentialsSecretName}, Verbs: []string{verbGet}},
		{APIGroups: []string{"*"}, Resources: []string{testSecretResource}, Verbs: []string{verbGet}},
		{APIGroups: []string{""}, Resources: []string{"*"}, Verbs: []string{verbGet}},
	} {
		require.True(t, secretsVerbs([]rbacv1.PolicyRule{rule})[verbGet], "direct Secret access must not be hidden by names or wildcards: %+v", rule)
	}
}

func TestControllerDelegationIsNamedAndMatchesChart(t *testing.T) {
	generated := loadManagerClusterRole(t, filepath.Join("..", "..", "config", "rbac", "role.yaml")).Rules
	chart := loadChartManagerClusterRoleRules(t)
	// Flatten RBAC rules so rule grouping and list ordering do not hide drift.
	type permission struct{ resource, verb, name string }
	permissions := func(rules []rbacv1.PolicyRule) map[permission]bool {
		result := map[permission]bool{}
		for _, rule := range rules {
			for _, group := range rule.APIGroups {
				if group != rbacv1.GroupName && group != "*" {
					continue
				}
				names := rule.ResourceNames
				if len(names) == 0 {
					names = []string{""}
				}
				for _, resource := range rule.Resources {
					for _, verb := range rule.Verbs {
						for _, name := range names {
							result[permission{resource, verb, name}] = true
						}
					}
				}
			}
		}
		return result
	}
	require.Equal(t, permissions(generated), permissions(chart), "Helm must retain exactly the generated RBAC-management permissions")
	for source, rules := range map[string][]rbacv1.PolicyRule{"generated": generated, "chart": chart} {
		t.Run(source, func(t *testing.T) {
			for p := range permissions(rules) {
				if p.verb != "bind" && p.verb != verbEscalate && p.verb != "*" {
					continue
				}
				require.NotEqual(t, "*", p.verb, "wildcard RBAC delegation is forbidden")
				switch p.resource {
				case "roles":
					require.Contains(t, []string{migrationRoleName, infrastructureRoleName}, p.name)
				case "clusterroles":
					allowed := []string{tenantSecretAccessClusterRoleName(), "dch-flight-service-secret-access"}
					if p.verb == verbEscalate {
						allowed = append(allowed, "dch-secret-export")
					}
					require.Contains(t, allowed, p.name)
				default:
					t.Errorf("unexpected delegation: %+v", p)
				}
			}
		})
	}
}
