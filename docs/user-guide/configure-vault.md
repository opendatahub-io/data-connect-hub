# Install and configure Vault on OpenShift

This guide installs a development HashiCorp Vault instance on OpenShift using Helm, configures TLS with the OpenShift service CA, initializes and unseals Vault, and enables the KV v2 and Kubernetes authentication features needed by External Secrets Operator (ESO).

After completing this guide, follow [Integrate Vault with ESO](integrate-vault-with-eso.md) to configure ESO and make Vault credentials available to a tenant.

> **Development installation only:** The configuration in this guide uses one Vault pod, file storage, and one Shamir unseal key. It is suitable for a disposable development or test cluster, not production. Use your organization's approved Vault deployment and key-management procedure for production.

## Prerequisites

* An OpenShift cluster and cluster-admin permissions.
* `oc`, Helm, the Vault CLI, and `jq` installed locally.
* The OpenShift CLI is logged into the target cluster:

  ```sh
  oc whoami
  ```

* A secure location for the Vault unseal key and root token. Never put either value in this repository, a Kubernetes manifest, or a command argument.

If Vault is already installed and unsealed, skip the installation and initialization steps. Confirm that its TLS CA, KV v2 mount, and Kubernetes authentication mount are available. Do not overwrite the listener, certificates, mounts, or authentication configuration of an existing or shared Vault.

## 1. Request the OpenShift service CA

Create the `vault` namespace and a ConfigMap that OpenShift populates with the CA used to sign service-serving certificates. Wait for `service-ca.crt` to be populated before continuing.

```sh
oc create namespace vault --dry-run=client -o yaml | oc apply -f -
oc apply -n vault -f - <<'EOF'
apiVersion: v1
kind: ConfigMap
metadata:
  name: openshift-service-ca.crt
  annotations:
    service.beta.openshift.io/inject-cabundle: "true"
EOF
oc get configmap openshift-service-ca.crt -n vault \
  -o jsonpath='{.data.service-ca\.crt}' | wc -c  # expect nonzero
```

## 2. Install Vault with TLS

The example uses Vault chart version `0.34.1`. Chart `0.34.1` uses `server.standalone.config`; `server.extraConfig` is ignored. `global.tlsDisable: false` configures the container address and readiness probe for HTTPS.

The fully qualified image avoids an `ErrImagePull` that can occur when an unqualified `hashicorp/vault` image is resolved to a registry that is not available in the cluster.

Do not use `helm --wait` here. Vault's readiness check fails until Vault is initialized and unsealed. After this step, `vault-0` should be running but not ready (`0/1`). This is expected. The chart's StatefulSet uses `OnDelete`, so use `oc get pod` rather than `oc rollout status`.

```sh
helm upgrade --install vault vault \
  --repo https://helm.releases.hashicorp.com --version 0.34.1 \
  -n vault -f - <<'EOF'
global:
  openshift: true
  tlsDisable: false
injector:
  enabled: false
server:
  image:
    repository: docker.io/hashicorp/vault
    tag: "2.0.4"
  authDelegator:
    enabled: true
  extraVolumes:
    - type: secret
      name: vault-tls
  standalone:
    config: |
      ui = true
      disable_mlock = true
      api_addr = "https://vault-internal.vault.svc:8200"
      listener "tcp" {
        address = "[::]:8200"
        cluster_address = "[::]:8201"
        tls_disable = 0
        tls_cert_file = "/vault/userconfig/vault-tls/tls.crt"
        tls_key_file = "/vault/userconfig/vault-tls/tls.key"
      }
      storage "file" {
        path = "/vault/data"
      }
EOF
oc annotate service vault-internal -n vault \
  service.beta.openshift.io/serving-cert-secret-name=vault-tls --overwrite
oc get secret vault-tls -n vault -o name  # wait for issuance
oc get pod vault-0 -n vault              # expect 0/1 Running
```

The service certificate is issued for the Vault service name. The next step uses a port-forward for local administration, while ESO will later connect to Vault through `vault-internal.vault.svc` inside the cluster.

## 3. Initialize and unseal Vault

Forward the Vault service in one terminal and leave it running:

```sh
oc port-forward -n vault pod/vault-0 8200:8200
```

In a second terminal, configure the Vault CLI. These environment variables must be set in the same terminal where you run the Vault commands.

```sh
export VAULT_ADDR=https://127.0.0.1:8200
export VAULT_TLS_SERVER_NAME=vault-internal.vault.svc
export VAULT_CACERT="$HOME/.vault-service-ca.crt"
umask 077
oc get configmap openshift-service-ca.crt -n vault \
  -o jsonpath='{.data.service-ca\.crt}' > "$VAULT_CACERT"
chmod 600 "$VAULT_CACERT"

wc -c "$VAULT_CACERT"  # expect a nonzero size
vault status            # Initialized: false; Sealed: true on a new Vault
```

`VAULT_TLS_SERVER_NAME` makes the certificate hostname match the service certificate while the CLI connects to `127.0.0.1`. Do not use `VAULT_SKIP_VERIFY=true`.

Initialize a new Vault **only once**. Store the unseal key and root token from the output securely outside Git and Kubernetes. The following saves the JSON output in a file readable only by your user:

```sh
umask 077
vault operator init -key-shares=1 -key-threshold=1 -format=json > "$HOME/.vault-init.json"
chmod 600 "$HOME/.vault-init.json"
```

Unseal Vault interactively. The Vault CLI requires a TTY for this prompt; do not pipe the key into the command or put it in a command argument.

```sh
vault operator unseal  # enter the key from .vault-init.json when prompted
vault status           # Initialized: true; Sealed: false
oc get pod vault-0 -n vault  # expect 1/1 Ready
```

With this Shamir configuration, every Vault pod restart seals Vault again. Use the saved unseal key to unseal it after a restart. Never run `vault operator init` a second time for the same Vault data.

Move the root token and unseal key to your approved secure storage. Keep the local initialization file until Vault administration is complete; step 4 uses the root token from this file for a disposable installation.

## 4. Enable KV v2 and Kubernetes authentication

Authenticate the Vault CLI using your organization's approved administrator method. `oc login` authenticates to OpenShift, not Vault, and `vault status` does not prove that the CLI is authenticated. For this disposable installation, the root token saved during initialization can be loaded without printing it. For an existing or shared Vault, use an approved administrator credential instead.

Do not set `VAULT_NAMESPACE` unless you intentionally use a Vault Enterprise namespace. It is not the OpenShift namespace.

If the initialization file is still present, load the root token as follows. The conditional keeps a missing or invalid file from closing an interactive shell:

```sh
unset VAULT_NAMESPACE
if VAULT_TOKEN="$(jq -er '.root_token | select(type == "string" and length > 0)' \
  "$HOME/.vault-init.json")"; then
  export VAULT_TOKEN
  vault token lookup >/dev/null
else
  echo "Could not load root_token from $HOME/.vault-init.json" >&2
fi
```

Check existing mounts before enabling anything:

```sh
vault secrets list -detailed  # enable secret/ only if it is absent
vault auth list               # enable kubernetes/ only if it is absent
```

On a fresh Vault, enable a KV v2 engine at `secret/` and the Kubernetes authentication method:

```sh
vault secrets enable -path=secret -version=2 kv
vault auth enable kubernetes
```

For a new Kubernetes authentication mount, configure Vault with the cluster API CA. Do not overwrite an existing Vault's Kubernetes authentication configuration.

```sh
KUBE_CA="$(mktemp)"
chmod 600 "$KUBE_CA"
oc get configmap kube-root-ca.crt -n vault \
  -o jsonpath='{.data.ca\.crt}' > "$KUBE_CA"
vault write auth/kubernetes/config \
  kubernetes_host=https://kubernetes.default.svc \
  kubernetes_ca_cert="@$KUBE_CA"
rm -f "$KUBE_CA"
```

The Helm configuration sets `server.authDelegator.enabled: true`, which gives Vault's ServiceAccount permission to perform Kubernetes TokenReview. ESO will use this authentication mount in the [ESO integration guide](integrate-vault-with-eso.md).

## Finish Vault administration

Stop the port-forward when you are finished with Vault administration. Remove temporary local CA material and Vault environment variables when appropriate:

```sh
rm -f "$VAULT_CACERT" "$HOME/.vault-init.json"
unset VAULT_CACERT VAULT_TLS_SERVER_NAME VAULT_ADDR VAULT_TOKEN
```

Keep the unseal key and administrator credentials in approved secure storage. Continue with [Integrate Vault with ESO](integrate-vault-with-eso.md) to configure a tenant-specific policy, Kubernetes authentication role, `SecretStore`, and `ExternalSecret`.
