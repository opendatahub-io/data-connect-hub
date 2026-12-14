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

package controller

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
	gatewayv1beta1 "sigs.k8s.io/gateway-api/apis/v1beta1"
	"sigs.k8s.io/yaml"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

const (
	placementCRName           = "default-dataconnectservice"
	placementCRNamespace      = "redhat-dch-infra"
	placementRouteNamespace   = "redhat-ods-applications"
	placementStaleNamespace   = "old-apps-namespace"
	placementGatewayName      = "data-science-gateway"
	placementGatewayNamespace = "openshift-ingress"
	placementCRUID            = "test-cr-uid"

	apiVersionField        = "apiVersion"
	kindDataConnectService = "DataConnectService"
)

func newGatewayRoutingReconciler(cr *dchv1alpha1.DataConnectService) *DataConnectServiceReconciler {
	sch := runtime.NewScheme()
	ExpectWithOffset(1, dchv1alpha1.AddToScheme(sch)).To(Succeed())
	return &DataConnectServiceReconciler{
		Client: fake.NewClientBuilder().WithScheme(sch).WithObjects(cr).Build(),
		Scheme: sch,
	}
}

func newGatewayRoutingCR(entries ...string) *dchv1alpha1.DataConnectService {
	connectors := make([]dchv1alpha1.CustomConnector, 0, len(entries))
	for _, name := range entries {
		connectors = append(connectors, dchv1alpha1.CustomConnector{Name: name, Image: "example.com/" + name + ":1"})
	}
	return &dchv1alpha1.DataConnectService{
		ObjectMeta: metav1.ObjectMeta{Name: placementCRName, Namespace: placementCRNamespace, UID: types.UID(placementCRUID)},
		Spec:       dchv1alpha1.DataConnectServiceSpec{CustomConnectors: connectors},
	}
}

// newOwnedHTTPRoute builds an HTTPRoute fixture owned by the CR the way the
// controller creates them: UID-labeled without owner references when placed
// cross-namespace, controller-owned when placed beside the operands.
func newOwnedHTTPRoute(name, namespace string, uidLabeled bool) *unstructured.Unstructured {
	route := &unstructured.Unstructured{}
	route.SetGroupVersionKind(httpRouteGVK)
	route.SetName(name)
	route.SetNamespace(namespace)
	labels := map[string]string{labelManagedBy: managedByDCHService}
	if uidLabeled {
		labels[labelGatewayOwnerUID] = placementCRUID
	} else {
		isController := true
		route.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: dchv1alpha1.GroupVersion.String(),
			Kind:       kindDataConnectService,
			Name:       placementCRName,
			UID:        types.UID(placementCRUID),
			Controller: &isController,
		}})
	}
	route.SetLabels(labels)
	return route
}

func getHTTPRoute(r *DataConnectServiceReconciler, name, namespace string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(httpRouteGVK)
	key := client.ObjectKey{Name: name, Namespace: namespace}
	ExpectWithOffset(1, r.Get(ctx, key, obj)).To(Succeed())
	return obj
}

func httpRouteExists(r *DataConnectServiceReconciler, name, namespace string) bool {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(httpRouteGVK)
	err := r.Get(ctx, client.ObjectKey{Name: name, Namespace: namespace}, obj)
	return err == nil
}

func getReferenceGrant(r *DataConnectServiceReconciler, name, namespace string) *gatewayv1beta1.ReferenceGrant {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(referenceGrantGVK)
	key := client.ObjectKey{Name: name, Namespace: namespace}
	ExpectWithOffset(1, r.Get(ctx, key, obj)).To(Succeed())
	grant := &gatewayv1beta1.ReferenceGrant{}
	ExpectWithOffset(1, runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, grant)).To(Succeed())
	return grant
}

var _ = Describe("reconcileRoutePlacement", func() {
	gateway := dchv1alpha1.Gateway{Name: placementGatewayName, Namespace: placementGatewayNamespace}
	crossNamespaceGateway := dchv1alpha1.Gateway{Name: placementGatewayName, Namespace: placementGatewayNamespace, RouteNamespace: placementRouteNamespace}

	customConnectorRoute := func() *unstructured.Unstructured {
		route, err := buildCustomConnectorHTTPRoute(
			placementCRName, testCustomConnectorEntryName,
			"dch-"+placementCRName+"-"+testCustomConnectorEntryName,
			testCustomConnectorEntryName, gateway,
		)
		Expect(err).NotTo(HaveOccurred())
		setCustomConnectorLabel(route, testCustomConnectorEntryName)
		return route
	}

	mainRoute := func() *unstructured.Unstructured {
		routeYAML := fmt.Sprintf(`apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: %s
spec:
  parentRefs:
    - name: %s
      namespace: %s
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /grpc.health.v1.Health
      backendRefs:
        - group: ""
          kind: Service
          name: dch-%s-flight
          port: 8443
          weight: 1
`, httpRouteResourceName(placementCRName), placementGatewayName, placementGatewayNamespace, placementCRName)
		route := &unstructured.Unstructured{}
		Expect(yaml.Unmarshal([]byte(routeYAML), route)).To(Succeed())
		return route
	}

	It("places a custom connector route in the gateway route namespace with namespaced backendRefs", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)

		remaining, err := r.reconcileRoutePlacement(
			ctx, cr, crossNamespaceGateway,
			customConnectorResourceName(placementCRName, testCustomConnectorEntryName),
			testCustomConnectorEntryName,
			[]*unstructured.Unstructured{customConnectorRoute()},
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(remaining).To(BeEmpty())

		route := getHTTPRoute(r, customConnectorRouteName(placementCRName, testCustomConnectorEntryName), placementRouteNamespace)
		Expect(route.GetLabels()).To(HaveKeyWithValue(labelGatewayOwnerUID, placementCRUID))
		Expect(route.GetLabels()).To(HaveKeyWithValue(labelManagedBy, managedByDCHService))
		Expect(route.GetLabels()).To(HaveKeyWithValue(labelCustomConnector, testCustomConnectorEntryName))
		Expect(route.GetOwnerReferences()).To(BeEmpty())

		typed := &gatewayv1.HTTPRoute{}
		Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(route.Object, typed)).To(Succeed())
		Expect(typed.Spec.Rules).To(HaveLen(1))
		Expect(typed.Spec.Rules[0].Matches).To(HaveLen(2))
		backend := typed.Spec.Rules[0].BackendRefs[0]
		Expect(string(backend.Name)).To(Equal("dch-" + placementCRName + "-" + testCustomConnectorEntryName))
		Expect(string(*backend.Namespace)).To(Equal(placementCRNamespace))
		Expect(int(*backend.Port)).To(Equal(8443))
	})

	It("creates one ReferenceGrant per backend, named and labeled per entry", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)

		_, err := r.reconcileRoutePlacement(
			ctx, cr, crossNamespaceGateway,
			customConnectorResourceName(placementCRName, testCustomConnectorEntryName),
			testCustomConnectorEntryName,
			[]*unstructured.Unstructured{customConnectorRoute()},
		)
		Expect(err).NotTo(HaveOccurred())

		grant := getReferenceGrant(r, customConnectorResourceName(placementCRName, testCustomConnectorEntryName)+"-backend-0-0", placementCRNamespace)
		Expect(grant.Spec.From).To(HaveLen(1))
		Expect(string(grant.Spec.From[0].Group)).To(Equal(gatewayAPIGroup))
		Expect(string(grant.Spec.From[0].Kind)).To(Equal(kindHTTPRoute))
		Expect(string(grant.Spec.From[0].Namespace)).To(Equal(placementRouteNamespace))
		Expect(grant.Spec.To).To(HaveLen(1))
		Expect(string(grant.Spec.To[0].Kind)).To(Equal(kindService))
		Expect(string(*grant.Spec.To[0].Name)).To(Equal("dch-" + placementCRName + "-" + testCustomConnectorEntryName))

		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(referenceGrantGVK)
		Expect(r.Get(ctx, client.ObjectKey{
			Name:      customConnectorResourceName(placementCRName, testCustomConnectorEntryName) + "-backend-0-0",
			Namespace: placementCRNamespace,
		}, obj)).To(Succeed())
		Expect(obj.GetLabels()).To(HaveKeyWithValue(labelCustomConnector, testCustomConnectorEntryName))
	})

	It("names the main route's grants after the CR without the entry label", func() {
		cr := newGatewayRoutingCR()
		r := newGatewayRoutingReconciler(cr)

		_, err := r.reconcileGatewayRouting(ctx, cr, crossNamespaceGateway, []*unstructured.Unstructured{mainRoute()})
		Expect(err).NotTo(HaveOccurred())

		grant := getReferenceGrant(r, placementCRName+"-backend-0-0", placementCRNamespace)
		Expect(string(*grant.Spec.To[0].Name)).To(Equal("dch-" + placementCRName + "-flight"))

		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(referenceGrantGVK)
		Expect(r.Get(ctx, client.ObjectKey{Name: placementCRName + "-backend-0-0", Namespace: placementCRNamespace}, obj)).To(Succeed())
		Expect(obj.GetLabels()).NotTo(HaveKey(labelCustomConnector))

		Expect(httpRouteExists(r, httpRouteResourceName(placementCRName), placementRouteNamespace)).To(BeTrue())
	})

	It("returns routes unchanged when they stay beside the operands", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)

		routes := []*unstructured.Unstructured{customConnectorRoute()}
		remaining, err := r.reconcileRoutePlacement(
			ctx, cr, gateway,
			customConnectorResourceName(placementCRName, testCustomConnectorEntryName),
			testCustomConnectorEntryName,
			routes,
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(remaining).To(HaveLen(1))
		Expect(remaining[0]).To(BeIdenticalTo(routes[0]))
	})

	It("refuses a cross-namespace route not owned by the DataConnectService", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)

		foreign := newOwnedHTTPRoute(customConnectorRouteName(placementCRName, testCustomConnectorEntryName), placementRouteNamespace, false)
		foreign.SetLabels(map[string]string{labelManagedBy: managedByDCHService})
		Expect(r.Create(ctx, foreign)).To(Succeed())

		_, err := r.reconcileRoutePlacement(
			ctx, cr, crossNamespaceGateway,
			customConnectorResourceName(placementCRName, testCustomConnectorEntryName),
			testCustomConnectorEntryName,
			[]*unstructured.Unstructured{customConnectorRoute()},
		)
		Expect(err).To(MatchError(ContainSubstring("is not owned by DataConnectService")))
	})
})

var _ = Describe("deleteGatewayRoutes", func() {
	keepNamespace := func() string { return placementRouteNamespace }

	seedRoutes := func(r *DataConnectServiceReconciler, routes ...*unstructured.Unstructured) {
		for _, route := range routes {
			Expect(r.Create(ctx, route)).To(Succeed())
		}
	}

	It("keeps the routes of the current spec in the route namespace", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)
		seedRoutes(r,
			newOwnedHTTPRoute(httpRouteResourceName(placementCRName), keepNamespace(), true),
			newOwnedHTTPRoute(customConnectorRouteName(placementCRName, testCustomConnectorEntryName), keepNamespace(), true),
		)

		Expect(r.deleteGatewayRoutes(ctx, cr, keepNamespace())).To(Succeed())

		Expect(httpRouteExists(r, httpRouteResourceName(placementCRName), keepNamespace())).To(BeTrue())
		Expect(httpRouteExists(r, customConnectorRouteName(placementCRName, testCustomConnectorEntryName), keepNamespace())).To(BeTrue())
	})

	It("keeps controller-owned custom connector routes placed beside the operands", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)
		// Same-namespace placement: controller owner reference, no UID label.
		seedRoutes(r,
			newOwnedHTTPRoute(customConnectorRouteName(placementCRName, testCustomConnectorEntryName), placementCRNamespace, false),
			newOwnedHTTPRoute(httpRouteResourceName(placementCRName), placementCRNamespace, false),
		)

		Expect(r.deleteGatewayRoutes(ctx, cr, placementCRNamespace)).To(Succeed())

		Expect(httpRouteExists(r, customConnectorRouteName(placementCRName, testCustomConnectorEntryName), placementCRNamespace)).To(BeTrue())
		Expect(httpRouteExists(r, httpRouteResourceName(placementCRName), placementCRNamespace)).To(BeTrue())
	})

	It("deletes routes of entries removed from the spec and routes in stale namespaces", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)
		seedRoutes(r,
			// Entry no longer in the spec.
			newOwnedHTTPRoute(customConnectorRouteName(placementCRName, "removed-entry"), keepNamespace(), true),
			// Current entry left in a stale route namespace.
			newOwnedHTTPRoute(customConnectorRouteName(placementCRName, testCustomConnectorEntryName), placementStaleNamespace, true),
		)

		Expect(r.deleteGatewayRoutes(ctx, cr, keepNamespace())).To(Succeed())

		Expect(httpRouteExists(r, customConnectorRouteName(placementCRName, "removed-entry"), keepNamespace())).To(BeFalse())
		Expect(httpRouteExists(r, customConnectorRouteName(placementCRName, testCustomConnectorEntryName), placementStaleNamespace)).To(BeFalse())
	})

	It("deletes every owned route on finalization and leaves foreign routes alone", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)
		foreign := newOwnedHTTPRoute("foreign-route", keepNamespace(), false)
		foreign.SetLabels(map[string]string{})
		seedRoutes(r,
			newOwnedHTTPRoute(httpRouteResourceName(placementCRName), keepNamespace(), true),
			newOwnedHTTPRoute(customConnectorRouteName(placementCRName, testCustomConnectorEntryName), keepNamespace(), true),
			foreign,
		)

		Expect(r.deleteGatewayRoutes(ctx, cr, "")).To(Succeed())

		Expect(httpRouteExists(r, httpRouteResourceName(placementCRName), keepNamespace())).To(BeFalse())
		Expect(httpRouteExists(r, customConnectorRouteName(placementCRName, testCustomConnectorEntryName), keepNamespace())).To(BeFalse())
		Expect(httpRouteExists(r, "foreign-route", keepNamespace())).To(BeTrue())
	})
})

var _ = Describe("deleteRemovedCustomConnectorGatewayResources", func() {
	grant := func(name, entry string) *unstructured.Unstructured {
		obj := &unstructured.Unstructured{Object: map[string]any{
			apiVersionField:  referenceGrantGVK.GroupVersion().String(),
			gatewayKindField: referenceGrantGVK.Kind,
			gatewaySpecField: map[string]any{
				"from": []any{map[string]any{"group": gatewayAPIGroup, gatewayKindField: kindHTTPRoute, "namespace": placementRouteNamespace}},
				"to":   []any{map[string]any{"group": "", gatewayKindField: kindService, "name": "dch-" + placementCRName + "-" + entry}},
			},
		}}
		obj.SetName(name)
		obj.SetNamespace(placementCRNamespace)
		obj.SetLabels(map[string]string{
			labelManagedBy:       managedByDCHService,
			labelCustomConnector: entry,
		})
		return obj
	}

	It("deletes the routes and grants of entries removed from the spec", func() {
		cr := newGatewayRoutingCR(testCustomConnectorEntryName)
		r := newGatewayRoutingReconciler(cr)
		desired := map[string]bool{testCustomConnectorEntryName: true}

		keptRoute := newOwnedHTTPRoute(customConnectorRouteName(placementCRName, testCustomConnectorEntryName), placementCRNamespace, false)
		keptRoute.SetLabels(map[string]string{
			labelManagedBy:       managedByDCHService,
			labelCustomConnector: testCustomConnectorEntryName,
		})
		removedRoute := newOwnedHTTPRoute(customConnectorRouteName(placementCRName, "removed-entry"), placementCRNamespace, false)
		removedRoute.SetLabels(map[string]string{
			labelManagedBy:       managedByDCHService,
			labelCustomConnector: "removed-entry",
		})
		Expect(r.Create(ctx, keptRoute)).To(Succeed())
		Expect(r.Create(ctx, removedRoute)).To(Succeed())
		Expect(r.Create(ctx, grant(customConnectorResourceName(placementCRName, testCustomConnectorEntryName)+"-backend-0-0", testCustomConnectorEntryName))).To(Succeed())
		Expect(r.Create(ctx, grant(customConnectorResourceName(placementCRName, "removed-entry")+"-backend-0-0", "removed-entry"))).To(Succeed())

		Expect(r.deleteRemovedCustomConnectorGatewayResources(ctx, cr, desired)).To(Succeed())

		Expect(httpRouteExists(r, customConnectorRouteName(placementCRName, testCustomConnectorEntryName), placementCRNamespace)).To(BeTrue())
		Expect(httpRouteExists(r, customConnectorRouteName(placementCRName, "removed-entry"), placementCRNamespace)).To(BeFalse())

		keptGrant := &unstructured.Unstructured{}
		keptGrant.SetGroupVersionKind(referenceGrantGVK)
		Expect(r.Get(ctx, client.ObjectKey{
			Name:      customConnectorResourceName(placementCRName, testCustomConnectorEntryName) + "-backend-0-0",
			Namespace: placementCRNamespace,
		}, keptGrant)).To(Succeed())

		removedGrant := &unstructured.Unstructured{}
		removedGrant.SetGroupVersionKind(referenceGrantGVK)
		err := r.Get(ctx, client.ObjectKey{
			Name:      customConnectorResourceName(placementCRName, "removed-entry") + "-backend-0-0",
			Namespace: placementCRNamespace,
		}, removedGrant)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("not found"))
	})
})

var _ = Describe("desiredRouteNames", func() {
	It("combines the main route with one route per custom connector entry", func() {
		cr := newGatewayRoutingCR("alpha", "beta")

		names := desiredRouteNames(cr)

		Expect(names).To(HaveLen(3))
		Expect(names).To(HaveKey(httpRouteResourceName(placementCRName)))
		Expect(names).To(HaveKey(customConnectorRouteName(placementCRName, "alpha")))
		Expect(names).To(HaveKey(customConnectorRouteName(placementCRName, "beta")))
	})

	It("covers only the main route without custom connectors", func() {
		cr := newGatewayRoutingCR()

		Expect(desiredRouteNames(cr)).To(Equal(map[string]bool{httpRouteResourceName(placementCRName): true}))
	})
})
