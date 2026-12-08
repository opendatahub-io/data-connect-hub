// annotate-rbac adds rule-scoped scanner justifications after controller-gen.
// It accepts only the exact named delegation policies reviewed for migration;
// it must never hide unscoped escalation or change effective RBAC permissions.
package main

import (
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

const (
	justification   = "  # Exact-name Secret delegation; checked by generation and API authorization tests."
	verbsLine       = "  verbs: # nosemgrep: k8s-rbac-dangerous-verbs"
	verbBind        = "bind"
	verbEscalate    = "escalate"
	verbImpersonate = "impersonate"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: annotate-rbac <generated-role.yaml>")
		os.Exit(1)
	}
	if err := annotateFile(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func annotateFile(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	result, err := annotate(data)
	if err != nil {
		return fmt.Errorf("annotating %s: %w", path, err)
	}
	return os.WriteFile(path, result, 0o600)
}

func approvedDelegation() []rbacv1.PolicyRule {
	return []rbacv1.PolicyRule{
		{
			APIGroups: []string{rbacv1.GroupName}, Resources: []string{"clusterroles"},
			ResourceNames: []string{"dch-flight-service-secret-access", "dch-rest-service-secret-access"},
			Verbs:         []string{verbBind, verbEscalate},
		},
		{
			APIGroups: []string{rbacv1.GroupName}, Resources: []string{"clusterroles"},
			ResourceNames: []string{"dch-secret-export"}, Verbs: []string{verbEscalate},
		},
		{
			APIGroups: []string{rbacv1.GroupName}, Resources: []string{"roles"},
			ResourceNames: []string{"dch-controller-infrastructure-secret-reader", "dch-controller-migration"},
			Verbs:         []string{verbBind, "delete", verbEscalate, "patch", "update"},
		},
	}
}

func normalized(rule rbacv1.PolicyRule) rbacv1.PolicyRule {
	rule = *rule.DeepCopy()
	slices.Sort(rule.APIGroups)
	slices.Sort(rule.Resources)
	slices.Sort(rule.ResourceNames)
	slices.Sort(rule.Verbs)
	return rule
}

func annotate(data []byte) ([]byte, error) {
	var original rbacv1.ClusterRole
	if err := yaml.UnmarshalStrict(data, &original); err != nil {
		return nil, err
	}
	if original.Kind != "ClusterRole" || original.Name != "manager-role" {
		return nil, fmt.Errorf("expected generated manager-role ClusterRole")
	}
	approved := approvedDelegation()
	seen := make([]bool, len(approved))
	var output strings.Builder
	inRules, ruleIndex := false, -1
	for _, line := range strings.SplitAfter(string(data), "\n") {
		text := strings.TrimSuffix(line, "\n")
		if text == justification {
			continue // Re-running the tool must not duplicate its rationale.
		}
		if text == "rules:" {
			inRules = true
		}
		if inRules && strings.HasPrefix(text, "- ") {
			ruleIndex++
		}
		if inRules && strings.HasPrefix(text, "  verbs:") {
			if ruleIndex < 0 || ruleIndex >= len(original.Rules) {
				return nil, fmt.Errorf("unexpected controller-gen rule layout")
			}
			rule := original.Rules[ruleIndex]
			if slices.Contains(rule.Verbs, verbBind) || slices.Contains(rule.Verbs, verbEscalate) ||
				slices.Contains(rule.Verbs, verbImpersonate) {
				match := -1
				for i, allowed := range approved {
					if reflect.DeepEqual(normalized(rule), normalized(allowed)) {
						match = i
						break
					}
				}
				if match < 0 || seen[match] {
					return nil, fmt.Errorf("unapproved or duplicate delegation rule: %+v", rule)
				}
				seen[match] = true
				output.WriteString(justification + "\n")
				line = verbsLine + "\n"
			}
		}
		output.WriteString(line)
	}
	if ruleIndex+1 != len(original.Rules) || slices.Contains(seen, false) {
		return nil, fmt.Errorf("expected all three reviewed named delegation rules")
	}
	var result rbacv1.ClusterRole
	if err := yaml.UnmarshalStrict([]byte(output.String()), &result); err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(original, result) {
		return nil, fmt.Errorf("scanner comments changed RBAC semantics")
	}
	return []byte(output.String()), nil
}
