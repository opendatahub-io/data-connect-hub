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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Gateway identifies a Kubernetes Gateway resource by name and namespace.
type Gateway struct {
	// name is the name of the Gateway resource
	Name string `json:"name"`

	// namespace is the namespace of the Gateway resource
	Namespace string `json:"namespace"`

	// routeNamespace contains the HTTPRoute. Defaults to the DataConnectService
	// namespace. When different, ReferenceGrants authorize the DCH backends.
	// +kubebuilder:validation:Pattern="^([a-z0-9]([-a-z0-9]*[a-z0-9])?)?$"
	// +kubebuilder:validation:MaxLength=63
	// +optional
	RouteNamespace string `json:"routeNamespace,omitempty"`
}

// ServiceOverrides allows per-service customisation of scaling and pod spec fields.
type ServiceOverrides struct {
	// replicas overrides the number of pods
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// resources overrides the container resource requirements
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// imagePullPolicy overrides the container's image pull policy
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +optional
	ImagePullPolicy *corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	// env is a list of additional environment variables to set on the container
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`

	// envFrom is a list of sources to populate environment variables
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// volumes is a list of additional volumes to add to the pod
	// +optional
	Volumes []corev1.Volume `json:"volumes,omitempty"`

	// volumeMounts is a list of additional volume mounts to add to the container
	// +optional
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`

	// connectors configures individual data connectors.
	// +listType=map
	// +listMapKey=name
	// +optional
	Connectors []ConnectorConfig `json:"connectors,omitempty"`
}

// FlightServiceConfig configures the Flight gRPC API deployment.
type FlightServiceConfig struct {
	ServiceOverrides `json:",inline"`
}

// DistributionStatus identifies the platform distribution context.
type DistributionStatus struct {
	// name is the distribution name (e.g., SelfManagedRHOAI, OpenDataHub, Standalone)
	// +optional
	Name string `json:"name,omitempty"`

	// version is the distribution version (e.g., 3.5.1, 0.0.0)
	// +optional
	Version string `json:"version,omitempty"`
}

// ReleaseStatus describes a deployed component release.
type ReleaseStatus struct {
	// name is the name of the component
	// +optional
	Name string `json:"name,omitempty"`

	// repoUrl is the repository URL of the component
	// +optional
	RepoUrl string `json:"repoUrl,omitempty"`

	// version is the version of the component
	// +optional
	Version string `json:"version,omitempty"`
}

// ConnectorConfig configures an individual data connector.
type ConnectorConfig struct {
	// name is the connector provider name (e.g. "postgres", "sqlite", "s3", "elasticsearch", "neo4j", "milvus")
	// +required
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`

	// enabled controls whether this connector is available for use.
	// Defaults to false when omitted.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// connectionTimeout is the maximum duration to wait when establishing
	// a connection to the data source (e.g. "5s", "30s", "1m"). Must be a
	// positive whole number of seconds. Only supported under
	// flightService.connectors; rejected for restService connectors.
	// Defaults to the connector's built-in default when not set.
	// +optional
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=32
	ConnectionTimeout *metav1.Duration `json:"connectionTimeout,omitempty"`

	// requestTimeout is the maximum duration for a complete request, including
	// reading the response body (e.g. "30s", "5m"). Must be a positive whole
	// number of seconds. For the postgres and sqlite connectors, "0s" disables
	// the statement execution cap; "0s" is not valid for other connectors.
	// Only supported under flightService.connectors; rejected for restService
	// connectors. Defaults to the connector's built-in default when not set.
	// +optional
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=32
	RequestTimeout *metav1.Duration `json:"requestTimeout,omitempty"`

	// readTimeout limits how long Flight waits for the downstream transport to
	// request the next message of a tabular query or binary download. It excludes
	// time spent fetching data from the connector. HTTP connectors also apply
	// this limit between upstream reads. Use a positive whole number of seconds
	// (e.g. "30s", "1m"). Defaults to 30s. Only flightService.connectors accepts
	// this setting. The controller rejects it under restService.connectors.
	// +optional
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=32
	ReadTimeout *metav1.Duration `json:"readTimeout,omitempty"`

	// maxBinaryResponseBytes is the maximum size in bytes of a single binary
	// download served by this connector (e.g. 1073741824). Only the s3 and
	// uri connectors support binary downloads. 0 means unlimited. Defaults to
	// the connector's built-in default (10 GiB) when not set.
	// +optional
	MaxBinaryResponseBytes *int64 `json:"maxBinaryResponseBytes,omitempty"`

	// allowedOrigins lists exact HTTP(S) origins that the URI connector may
	// contact. An empty list denies all URI connector requests by default.
	// This field is only used when name is "uri" under flightService.
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MaxLength=2048
	// +optional
	AllowedOrigins []string `json:"allowedOrigins,omitempty"`

	// allowAllOrigins permits the URI connector to contact any HTTP(S) origin.
	// This is an administrator-only escape hatch and is mutually exclusive with
	// allowedOrigins. This field is only used when name is "uri" under flightService.
	// +optional
	AllowAllOrigins *bool `json:"allowAllOrigins,omitempty"`
}

// Trace configures distributed tracing for the data connect hub services.
// Each field is surfaced to the service containers as the corresponding
// OpenTelemetry OTLP exporter environment variable.
type Trace struct {
	// exporter is the URL of the OpenTelemetry collector endpoint that traces
	// are exported to (e.g. "http://otel-collector.observability:4317").
	// Sets OTEL_EXPORTER_OTLP_ENDPOINT. When empty, tracing is disabled.
	// +optional
	Exporter string `json:"exporter,omitempty"`

	// insecure disables transport security when connecting to the exporter
	// endpoint. Sets OTEL_EXPORTER_OTLP_INSECURE. Leave unset to use the
	// exporter's default, which is to require TLS.
	// +optional
	Insecure *bool `json:"insecure,omitempty"`

	// certificate is the path, inside the service container, to the PEM
	// certificate of the CA that signed the exporter endpoint's TLS
	// certificate. Sets OTEL_EXPORTER_OTLP_CERTIFICATE. The file must be
	// mounted into the container via the service's volumes and volumeMounts.
	// +optional
	Certificate string `json:"certificate,omitempty"`
}

// Audit configures audit logging for the REST and Flight services.
type Audit struct {
	// enabled turns on audit logging (who accessed what, and whether it
	// succeeded or failed) in the REST and Flight service logs.
	// Audit logging is on by default; set to false to turn it off.
	// Sets AUDIT_ENABLED on the rest-server and flight-server containers.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// logQueries includes what was actually read (the SQL statement for
	// query operations, or the file path for downloads) in the audit.query
	// field of audit records. Queries can contain sensitive data, so this
	// is off by default and only takes effect when enabled is true.
	// Sets AUDIT_LOG_QUERIES on the rest-server and flight-server containers.
	// +kubebuilder:default=false
	// +optional
	LogQueries *bool `json:"logQueries,omitempty"`
}

// CustomConnectionType describes the connection type registered for a custom
// connector so users can create connections against it.
type CustomConnectionType struct {
	// name is the connection type name visible to users. Defaults to the
	// connector entry name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Name string `json:"name,omitempty"`

	// label is the display label rendered by the UI instead of name
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`\S`
	// +optional
	Label *string `json:"label,omitempty"`

	// provider identifies the backing data provider. It must match the
	// provider string the connector implementation reports during Flight
	// discovery. Defaults to the connector entry name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Provider string `json:"provider,omitempty"`

	// description is an optional human-readable description
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Description *string `json:"description,omitempty"`

	// credentialsFields defines the fields required to configure credentials
	// for this connection type
	// +optional
	CredentialsFields []CredentialsField `json:"credentialsFields,omitempty"`

	// tags are optional free-form labels for categorising the connection type
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:items:Pattern=`\S`
	// +optional
	Tags []string `json:"tags,omitempty"`
}

// CustomConnectorServiceConfig configures the deployment of a custom
// connector. Unlike ServiceOverrides it does not allow arbitrary pod spec
// injection (env, volumes): the custom connector runs the standard Flight
// service pod shape, and inlining those schemas here would push the CRD past
// the size the API server accepts.
type CustomConnectorServiceConfig struct {
	// replicas overrides the number of pods
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// resources overrides the container resource requirements
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// imagePullPolicy overrides the container's image pull policy
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +optional
	ImagePullPolicy *corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	// connectors configures individual data connectors compiled into the
	// image. Use it to disable built-in connectors when the image is based
	// on the standard Flight service image.
	// +listType=map
	// +listMapKey=name
	// +optional
	Connectors []ConnectorConfig `json:"connectors,omitempty"`
}

// CustomConnector deploys an additional Flight service built outside the DCH
// release. The image must embed a Flight server (built on the flight-service
// library with default features disabled) that serves the custom connector.
// The controller renders the standard Flight service manifests under the
// instance name <DataConnectService name>-<name>, registers the deployment
// with the REST service, and creates an InitDataConnectionType for the
// connection type so users can create connections against the connector.
type CustomConnector struct {
	// name identifies the connector instance. It is embedded in the names of
	// the deployed resources (<DataConnectService name>-<name>) and defaults
	// the connection type name and provider. It must not be "flight": that
	// name is reserved by the default Flight service, whose resources share
	// the same derived names and would be overwritten.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// image is the container image for the custom Flight service deployment
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1000
	Image string `json:"image"`

	// connectionType describes the connection type registered for this
	// connector. When omitted, no connection type is created; the connector
	// is only usable if a matching connection type already exists.
	// +optional
	ConnectionType *CustomConnectionType `json:"connectionType,omitempty"`

	// serviceConfig configures the custom connector deployment
	// +optional
	ServiceConfig *CustomConnectorServiceConfig `json:"serviceConfig,omitempty"`
}

// DataConnectServiceSpec defines the desired state of DataConnectService
type DataConnectServiceSpec struct {
	// restService configures the REST API deployment
	// +optional
	RestService *ServiceOverrides `json:"restService,omitempty"`

	// flightService configures the Flight gRPC API deployment or deployments.
	// +optional
	FlightService *FlightServiceConfig `json:"flightService,omitempty"`

	// customConnectors deploys additional Flight services that serve
	// connectors built outside the DCH release (Bring Your Own Connector).
	// Each entry renders its own Flight deployment, is registered with the
	// REST service, and gets a connection type created from
	// connectionType (when set).
	// +listType=map
	// +listMapKey=name
	// +optional
	CustomConnectors []CustomConnector `json:"customConnectors,omitempty"`

	// tokenReviewAudiences sets the audiences for Kubernetes TokenReview
	// authentication on both the flight service and the kube-rbac-proxy
	// sidecar on the REST service. On ROSA clusters this must be set to
	// the cluster's OIDC provider URL. When empty, the Kubernetes API
	// server's default audience is used.
	// This can also be set via the opendatahub-dataconnecthub-config
	// ConfigMap key "auth.tokenReviewAudiences" (comma-separated).
	// The CR value takes priority over the ConfigMap.
	// +optional
	TokenReviewAudiences []string `json:"tokenReviewAudiences,omitempty"`

	// gateway is a reference to a Kubernetes Gateway for external traffic.
	// Defaults to the ODH gateway (odh-gateway in opendatahub namespace).
	// +optional
	Gateway *Gateway `json:"gateway,omitempty"`

	// trace configures distributed tracing for the services.
	// When omitted, tracing is disabled.
	// +optional
	Trace *Trace `json:"trace,omitempty"`

	// audit configures audit logging for the services.
	// Audit logging is enabled by default.
	// +optional
	Audit *Audit `json:"audit,omitempty"`
}

// Addresses identifies an address where the service is reachable
type Addresses struct {
	// type can be "hostname"
	// +optional
	Type string `json:"type,omitempty"`

	// the value of the address
	// +optional
	Value string `json:"value,omitempty"`
}

// DataConnectServiceStatus defines the observed state of DataConnectService.
type DataConnectServiceStatus struct {
	// observedGeneration is the last generation observed by the controller
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// distribution identifies the platform distribution context
	// +optional
	Distribution DistributionStatus `json:"distribution,omitempty"`

	// releases lists the deployed component versions
	// +optional
	Releases []ReleaseStatus `json:"releases,omitempty"`

	// phase represents the current lifecycle phase of the DataConnectService
	// +optional
	Phase string `json:"phase,omitempty"`

	// addresses is the addresses where the service is reachable
	// +optional
	Addresses []Addresses `json:"addresses,omitempty"`

	// httpRoute is the name of the HTTPRoute resource created for this service
	// +optional
	HttpRoute string `json:"httpRoute,omitempty"`

	// gateway is the Gateway resource this service is attached to
	// +optional
	Gateway *Gateway `json:"gateway,omitempty"`

	// globalTenants lists the namespaces labeled
	// opendatahub.io/global-data-connect-hub-project, where the platform Auth CR
	// groups are granted access to DCH resources. Empty when no namespace is
	// labeled or the platform Auth API is not installed.
	// +listType=set
	// +optional
	GlobalTenants []string `json:"globalTenants,omitempty"`

	// conditions represent the current state of the DataConnectService resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,categories=opendatahub,shortName=dchs
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Global Tenants",type=string,JSONPath=`.status.globalTenants`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// DataConnectService is the Schema for the dataconnectservices API
type DataConnectService struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of DataConnectService
	// +required
	Spec DataConnectServiceSpec `json:"spec"`

	// status defines the observed state of DataConnectService
	// +optional
	Status DataConnectServiceStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// DataConnectServiceList contains a list of DataConnectService
type DataConnectServiceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []DataConnectService `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &DataConnectService{}, &DataConnectServiceList{})
		return nil
	})
}
