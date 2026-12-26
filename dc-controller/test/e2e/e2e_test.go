//go:build e2e
// +build e2e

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

package e2e

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/opendatahub-io/data-connect-hub/dc-controller/test/e2e/support"
)

var _ = Describe("dc-controller", Ordered, func() {
	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	var fixture *support.E2EFixture

	BeforeAll(func() {
		fixture = support.NewE2EFixture()
		fixture.Setup(managerImage, restImage, flightImage)
	})

	AfterAll(func() {
		if fixture != nil {
			fixture.Cleanup()
		}
	})

	AfterEach(func() {
		if fixture != nil {
			fixture.DumpDiagnostics()
		}
	})

	Context("controller startup", func() {
		It("starts the controller manager", func() {
			fixture.AssertControllerReady()
		})

		It("uses JSON logging with the required fields", func() {
			fixture.AssertControllerJSONLogging()
		})
	})

	Context("DataConnectService reconciliation", func() {
		It("creates a DataConnectService and waits for Ready", func() {
			fixture.CreateDataConnectService()
		})

		It("uses JSON logging for REST and Flight", func() {
			fixture.AssertServiceJSONLogging()
		})

		It("reconciles REST replica changes", func() {
			fixture.ReconcileRESTReplicas(2)
		})

		It("reconciles Flight replica changes", func() {
			fixture.ReconcileFlightReplicas(2)
		})

		Context("Flight connector configuration", func() {
			It("disables an additional connector", func() {
				fixture.DisableFlightConnector("postgres")
			})

			It("overrides connector defaults", func() {
				fixture.OverrideFlightConnectorDefaults("postgres")
			})

			It("disables the statement timeout cap", func() {
				fixture.DisableFlightConnectorRequestTimeout("sqlite")
			})

			It("renders the URI exact-origin allowlist", func() {
				fixture.ConfigureURIOriginPolicy(
					[]string{"https://data.example.com:443", "http://10.20.30.40:8080"},
					false,
				)
			})

			It("renders the URI allow-all escape hatch", func() {
				fixture.ConfigureURIOriginPolicy(nil, true)
			})
		})

		Context("audit logging", func() {
			BeforeAll(func() {
				DeferCleanup(fixture.ResetAudit)
			})

			It("is enabled by default when the CR has no audit section", func() {
				fixture.AssertAuditEnabled()
			})

			It("keeps query logging off when envFrom supplies AUDIT_LOG_QUERIES=true", func() {
				fixture.AssertEnvFromCannotEnableQueryLogging()
			})

			It("sets the audit env vars to false when explicitly disabled", func() {
				fixture.DisableAudit()
			})

			It("sets AUDIT_ENABLED=true on both services when re-enabled", func() {
				fixture.EnableAudit()
			})

			It("sets AUDIT_LOG_QUERIES=true on both services when query logging is enabled", func() {
				fixture.EnableAuditQueryLogging()
			})
		})

		Context("custom connectors", func() {
			It("runs the real sample connector through discovery and registration", func() {
				fixture.RunSampleCustomConnector(sampleImage)
			})

			It("deploys, registers and creates a connection type for a custom connector", func() {
				fixture.AddCustomConnector(flightImage)
			})

			It("removes the custom connector resources when the entry is removed", func() {
				fixture.RemoveCustomConnector(flightImage)
			})

			It("runs multiple custom connectors side by side", func() {
				fixture.RunCustomConnectorsSideBySide(flightImage)
			})

			It("removes only the resources of the entry that was removed", func() {
				fixture.RemoveOneCustomConnector(flightImage)
			})

			It("scales a custom connector through serviceConfig", func() {
				fixture.ReconcileCustomConnectorReplicas(flightImage)
			})

			It("restores a deleted custom connector deployment", func() {
				fixture.RestoreDeletedCustomConnectorDeployment(flightImage)
			})

			It("does not resync the connection type after it is registered", func() {
				fixture.CustomConnectorConnectionTypeIsOneShot(flightImage)
			})
		})
	})

	Context("metrics endpoint", func() {
		It("serves metrics", func() {
			fixture.AssertMetricsEndpoint()
			// +kubebuilder:scaffold:e2e-metrics-webhooks-readiness
		})
	})

	// +kubebuilder:scaffold:e2e-webhooks-checks
})
