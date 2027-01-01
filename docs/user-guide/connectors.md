# 1. Connector

A connector is a data-source integration that enables Data Connect Hub to connect to an external system and read data in a supported format.

> **Note**: Data Connect Hub ships one build for both FIPS and non-FIPS clusters. The **FIPS-mode deployment** and **Non-FIPS-mode deployment** columns describe connector support in those deployments.

| Connector | Unencrypted network transport | TLS-encrypted network transport | Supported ingestion | Input format | FIPS-mode deployment | Non-FIPS-mode deployment |
| --- | --- | --- | --- | --- | --- | --- |
| `postgres` | Not supported | User provides a PostgreSQL URI with `sslmode=verify-full`, a required `CA_CERT`, and no embedded password. Example: `postgresql://user@host/db?sslmode=verify-full` | Tabular | • **Input:** Read-only SQL query.<br>• **Example:** `SELECT id, name FROM users LIMIT 10` | Supported — TLS and optional client-certificate authentication use the system OpenSSL module; password authentication is rejected | Supported — same connector behavior; OpenSSL is not required to report FIPS |
| `sqlite` | **N/A** — local file access | **N/A** — local file access | Tabular | • **Input:** Read-only SQL query.<br>• **Example:** `SELECT name FROM users LIMIT 10` | Supported — local file access; user-requested `random()` and `randomblob()` SQL functions are denied | Supported — same connector behavior; OpenSSL is not required to report FIPS |
| `elasticsearch` | User provides an `http://` endpoint. Example: `http://host:9200` | User provides an `https://` endpoint and may set a custom CA via `CA_CERT`. Example: `https://host:9200` | Tabular | • **Input:** Elasticsearch search API JSON body. `index` selects the target index (or set a default in connection properties).<br>• **Example:** `{"index":"products","query":{"match_all":{}}}` | Supported — TLS uses the system OpenSSL module | Supported — same connector behavior; OpenSSL is not required to report FIPS |
| `milvus` | User provides an `http://` endpoint. Example: `http://host:8080` | User provides `URI` with `https://` and may set a custom CA via `CA_CERT` (optional PEM CA certificate). Example: `https://host:8080` (TLS REST port used by this repository's installation script) | Tabular | • **Input:** Milvus REST API JSON: query, vector search, or get by ID.<br>• **Example:** `{"collectionName":"products","filter":"price > 50"}` | Supported — TLS uses the system OpenSSL module | Supported — same connector behavior; OpenSSL is not required to report FIPS |
| `neo4j` | User provides a `neo4j://` URI. Example: `neo4j://host:7687` | User provides a `neo4j+s://` URI and may set a custom CA via `CA_CERT`. Example: `neo4j+s://host:7687` | Tabular | • **Input:** Cypher query.<br>• **Example:** `MATCH (n:Person) RETURN n.name LIMIT 10` | Supported — Bolt TLS uses the process-default OpenSSL-backed Rustls provider | Supported — same connector behavior; OpenSSL is not required to report FIPS |
| `s3` | User sets `AWS_S3_ENDPOINT` to an `http://` endpoint. Example: `http://host:9000` | User provides an HTTPS S3 endpoint and may provide a custom PEM CA via `AWS_S3_CA_CERT`. Example: `https://s3.amazonaws.com` | Binary or tabular | • **Input:** S3 object path.<br>• **Tabular formats:** Parquet, CSV, JSON, JSONL — inferred from file extension unless the connection's `format` property is set.<br>• **Example:** `data/events.parquet` | Supported — TLS and SigV4 SHA-256/HMAC use the system OpenSSL module | Supported — same connector behavior; OpenSSL is not required to report FIPS |
| `uri` | User provides a base URI with `http://`. Example: `http://host/` | User provides a base URI with `https://` and may set a custom CA via `CA_CERT`. Example: `https://host/` | Binary or tabular | • **Input:** JSON with `path` (required). Optional: `data_path` (nested-array selector for JSON responses), `format` (override auto-detection).<br>• **Tabular formats:** Parquet, CSV, JSON, JSONL — inferred from response `Content-Type` header, then file extension, unless `format` is set.<br>• **Example:** `{"path":"/api/data"}` | Supported — TLS uses the system OpenSSL module; the connector signs no requests | Supported — same connector behavior; OpenSSL is not required to report FIPS |

> **Note**: Binary downloads from the `s3` and `uri` connectors are subject to a configurable per-download size limit — see [Binary download size limit](#4-binary-download-size-limit).
> **Note**: Queries through the `postgres` and `sqlite` connectors are bounded by configurable statement timeouts — see [Query and stream timeouts](#4-query-and-stream-timeouts). Queries through the `postgres` connector run with the connection's database privileges — see [Credential least privilege](#5-credential-least-privilege).

> **Security note**: Unencrypted transport is supported for compatibility and is not itself a FIPS 140-3 concern. It exposes credentials, queries, and data in transit, so use it only on trusted networks. FIPS mode governs the cryptographic modules and algorithms used when TLS or request signing is required; it does not imply that every configured connector endpoint is encrypted.

# 2. URI destination policy

The URI connector denies outbound requests by default. An administrator configures
the allowed destinations through the `DataConnectService` custom resource:

```yaml
spec:
  flightService:
    connectors:
      - name: uri
        enabled: true
        allowedOrigins:
          - "https://data.example.com:443"
          - "https://10.20.30.40:8443"
```

The connector applies the policy in this order:

1. The URI must use `http` or `https` and contain a valid host.
2. The URI's exact origin must be present in `allowedOrigins`. The origin includes the scheme, host, and port. DNS resolution alone never grants access.
3. The hostname is resolved to one or more IP addresses.
4. Every resolved address is validated before the connection is established.
5. The resolved addresses are pinned for the HTTP client to reduce DNS-rebinding bypasses.
6. The requested path must remain under the configured base URI.

An empty `allowedOrigins` list denies all URI requests. Paths below an allowed
origin are permitted, but changing the scheme, host, or port is not:

```text
Allowed:  https://data.example.com:443/files/data.csv
Rejected: http://data.example.com:443/files/data.csv       # Scheme differs
Rejected: https://other.example.com:443/files/data.csv     # Host differs
Rejected: https://data.example.com:8443/files/data.csv     # Port differs
```

Private IP addresses require an exact origin entry:

```yaml
allowedOrigins:
  - "http://10.20.30.40:8080"
```

```text
Allowed:  http://10.20.30.40:8080/data.json
Rejected: http://10.20.30.41:8080/data.json                # IP differs
Rejected: http://10.20.30.40:9090/data.json                # Port differs
```

The connector rejects loopback, cloud metadata, link-local, multicast, and
unspecified addresses even when their hostname or IP literal is listed:

```text
Rejected: http://127.0.0.1:8080/admin
Rejected: http://169.254.169.254:80/latest/meta-data/
Rejected: http://100.100.100.200:80/latest/meta-data/
Rejected: http://[::1]:8080/admin
Rejected: http://[fd00:ec2::254]:80/latest/meta-data/
```

For example, if `https://api.example.com:443` is allowlisted and resolves to
`10.20.30.40`, the request is allowed because the exact origin was approved.
If it resolves to `127.0.0.1`, the request is rejected because the resolved
address is blocked. A hostname resolving to an address is never automatically
approved.

When Flight rejects a destination for this policy, the client receives the
sanitized error:

```text
data source connection failed due to host restriction policy
```

The response does not include the requested hostname or resolved IP address.

In restricted mode, the URI connector does not use `HTTP_PROXY`, `HTTPS_PROXY`,
or other system proxy settings. It connects directly to the validated address.
This prevents a proxy from resolving the hostname independently and routing the
request to a different internal address.

When `allowAllOrigins: true` is enabled, proxy behavior is unchanged. This is
the administrator-controlled unrestricted mode and should only be used in
trusted environments.

The administrator-only escape hatch permits any HTTP(S) destination, including
private addresses:

```yaml
spec:
  flightService:
    connectors:
      - name: uri
        enabled: true
        allowAllOrigins: true
```

`allowAllOrigins` and `allowedOrigins` are mutually exclusive. Non-HTTP(S)
schemes remain blocked, and path-boundary checks remain enforced. Use this
option only in explicitly trusted environments because it removes the
destination allowlist protection.

# 3. Connection Type

A connection type defines the credentials and configuration required to connect to a specific data source.

> **Note**: In the table below, **Provider** identifies the Data Connect Hub connector used by each connection type. See the Connector table above for supported connectors.

> **Note**: The upstream manifests for the ODH Dashboard connection types are in [manifests/base/connection-types](https://github.com/opendatahub-io/odh-dashboard/tree/main/manifests/base/connection-types).

| Connection Type | Source | Provider | Credentials Fields | Notes |
| --- | --- | --- | --- | --- |
| [ElasticSearch](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/elasticsearch.yaml) | Built-in | `elasticsearch` | • `URI`<br>• `USERNAME`<br>• `PASSWORD`<br>• `CA_CERT`<br>• `API_KEY` | — |
| [HuggingFace](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/huggingface.yaml) | Built-in | `huggingface` | • `URI`<br>• `TOKEN` | No DCH connector is currently available for the `huggingface` provider. |
| [Milvus](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/milvus.yaml) | Built-in | `milvus` | • `URI`<br>• `TOKEN`<br>• `DATABASE`<br>• `CA_CERT` | — |
| [Neo4j](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/neo4j.yaml) | Built-in | `neo4j` | • `URI`<br>• `USERNAME`<br>• `PASSWORD`<br>• `DATABASE`<br>• `CA_CERT` | — |
| [OCI](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/oci.yaml) | Built-in | `oci` | • `ACCESS_TYPE`<br>• `.dockerconfigjson`<br>• `OCI_HOST` | No DCH connector is currently available for the `oci` provider. |
| [PGVector](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/pgvector.yaml) | Built-in | `postgres` | • `URI`<br>• `CA_CERT`<br>• `CLIENT_CERT`<br>• `CLIENT_KEY` | The URI must use `sslmode=verify-full` and must not contain a password. `CLIENT_CERT` and `CLIENT_KEY` are required together and authenticate the client when PostgreSQL uses `cert` authentication. pgvector column types map to Arrow as follows:<br>• `vector`, `halfvec` → `list<float32>` (`halfvec` is widened losslessly)<br>• `sparsevec` → `string` in pgvector text form, e.g. `{1:1.5,3:2.5}/5`; float formatting may differ from PostgreSQL's own `sparsevec::text` output (e.g. `0.0000001` vs `1e-07`) |
| [Postgres](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/postgres.yaml) | Built-in | `postgres` | • `URI`<br>• `CA_CERT`<br>• `CLIENT_CERT`<br>• `CLIENT_KEY` | The URI must use `sslmode=verify-full` and must not contain a password. `CLIENT_CERT` and `CLIENT_KEY` are required together and authenticate the client when PostgreSQL uses `cert` authentication. |
| [S3](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/s3.yaml) | Built-in | `s3` | • `AWS_ACCESS_KEY_ID`<br>• `AWS_SECRET_ACCESS_KEY`<br>• `AWS_SESSION_TOKEN`<br>• `AWS_S3_BUCKET`<br>• `AWS_S3_ENDPOINT`<br>• `AWS_DEFAULT_REGION`<br>• `AWS_S3_CA_CERT` | — |
| [URI](https://github.com/opendatahub-io/data-connect-hub/blob/main/config/connection-types/uri.yaml) | Built-in | `uri` | • `URI`<br>• `TOKEN`<br>• `USERNAME`<br>• `PASSWORD`<br>• `CA_CERT` | — |
| [s3](https://github.com/opendatahub-io/odh-dashboard/blob/main/manifests/base/connection-types/s3.yaml) | Covered by built-in | `s3` | • `AWS_ACCESS_KEY_ID`<br>• `AWS_SECRET_ACCESS_KEY`<br>• `AWS_S3_ENDPOINT`<br>• `AWS_DEFAULT_REGION`<br>• `AWS_S3_BUCKET` | Handled by the built-in S3 connection type; the `s3` ConfigMap is not imported. |
| [oci-v1](https://github.com/opendatahub-io/odh-dashboard/blob/main/manifests/base/connection-types/oci-v1.yaml) | Covered by built-in | `oci` | • `ACCESS_TYPE`<br>• `.dockerconfigjson`<br>• `OCI_HOST` | Handled by the built-in OCI connection type; the `oci-v1` ConfigMap is not imported. |
| [uri-v1](https://github.com/opendatahub-io/odh-dashboard/blob/main/manifests/base/connection-types/uri-v1.yaml) | Covered by built-in | `uri` | • `URI` | Handled by the built-in URI connection type; the `uri-v1` ConfigMap is not imported. |

# 4. Binary download size limit

Binary downloads from the `s3` and `uri` connectors — the only connectors that support binary ingestion — are subject to a configurable size limit. The limit is the maximum number of bytes a single download request may return.

| | |
|---|---|
| Setting | `maxBinaryResponseBytes` on the DataConnectService CR |
| Default | `10737418240` (10 GiB) when not set, including ODH-managed deployments |
| Unlimited | Set `0` to disable the limit |
| Scope | One binary download request; tabular reads are not affected |

## Configure the limit

Connector configuration is service-level: only a platform admin can change it. Set it on the DataConnectService CR, per connector:

```yaml
spec:
  flightService:
    connectors:
      - name: s3
        enabled: true
        maxBinaryResponseBytes: 1073741824   # 1 GiB
      - name: uri
        enabled: true
        maxBinaryResponseBytes: 0            # unlimited
```

> **Note**: always include `enabled: true` on a connectors entry — when omitted, `enabled` defaults to `false` and the connector is disabled.

Omitting `maxBinaryResponseBytes` (or having no connectors entry) leaves the connector on the 10 GiB default. The controller writes the setting into the flight-service configuration and rolls the deployment automatically.

> **Caution**: do not edit the `dch-flight-service-config` ConfigMap directly — dc-controller re-asserts its rendered configuration on every reconcile and overwrites manual edits. Use the CR instead.

## When a download exceeds the limit

- If the size is known before the transfer starts (S3 object stat, URI `HEAD`), the download is rejected with HTTP `413 Content Too Large` and no bytes are transferred.
- If the size cannot be determined in advance (for example, a URI response without a `Content-Length` header), the transfer is cut off once the limit is reached and the client receives a truncated stream.

# 4. Query and stream timeouts

The `postgres` and `sqlite` connectors cap the execution time of each SQL statement to guard against a single runaway query exhausting the data source:

| | |
|---|---|
| `requestTimeout` (postgres) | Applied as PostgreSQL's `statement_timeout`. Any single SQL statement that runs longer is cancelled; the client receives a `query exceeded the statement timeout` error. |
| `requestTimeout` (sqlite) | Applied by the connector as a per-statement execution-time cap. A statement that runs longer is interrupted with the same `query exceeded the statement timeout` error (checked between the statement's internal steps — see the note below). SQLite has no server-side timeout, so the cap is enforced by the connector itself. |

`requestTimeout` defaults to 30 seconds; set `requestTimeout: 0s` to disable the cap for the `postgres` and `sqlite` connectors. All timeout values must be whole numbers of seconds, and `0s` is only accepted for `requestTimeout` on those two connectors — the controller rejects it for other connectors and for `connectionTimeout`/`readTimeout`. On a streamed `sqlite` read the cap is wall-clock time per statement, so the time the client spends consuming rows counts toward it — a client that consumes a large result more slowly than `requestTimeout` gets the statement interrupted.

> **Note**: the `sqlite` cap is not a hard time limit. The connector can check the clock only between the internal steps of a running statement, so a single long-running operation — for example a large `zeroblob` allocation — always runs to completion. The statement is stopped only afterwards, and can hold its connection and its resources well past the timeout; a statement with few remaining steps may even complete and return results despite exceeding the cap. Treat the cap as a guardrail against runaway queries.

## Streaming reads

For all connectors, `readTimeout` limits how long Flight waits for the transport to request the next message of a tabular query or binary download. The default is 30 seconds. Each message starts a fresh interval. Time spent fetching the next message from the connector is excluded. Disabling the statement cap with `requestTimeout: 0s` leaves this limit in effect. Custom connectors built on the flight-service library get the same limit from the CR entry named after their provider, which the controller renders as `[connectors.<provider>]`.

HTTP/2 flow control requests the next message only after most of the previous one has reached the client, so transfer time counts toward this limit: at minimum, a client must receive about one message per `readTimeout` interval. For tabular results Flight targets about 2 MiB per message, but it splits batches only between rows, so a message carrying a large value (for example a multi-megabyte `bytea` or BLOB) is larger. S3 and URI binary downloads send each piece received from the network as one message, split so that no message exceeds 4 MiB by default (`chunk_size` in standalone TOML configurations, capped at 32 MiB). As an illustration of that minimum at the 30-second default, a 2 MiB message needs about 70 KB/s and a 4 MiB message about 140 KB/s. These figures are lower bounds, not guarantees. The buffers between Flight and the application (gateway, TCP and the gRPC client) can hold tens of MiB, and the gRPC client releases flow control in chunks of several MiB, so how fast an application that processes batches slowly must read depends on the environment: Flight sees its demand only in bursts, and it may need to consume several MiB per `readTimeout` interval rather than one message. Raise `readTimeout` for clients on slow links or results with large values, including REST binary downloads, which relay the Flight stream to the HTTP client.

If a client stops consuming data long enough for transport buffers to fill and the timeout to expire, Flight drops the connector stream. PostgreSQL connections with unfinished reads are closed instead of draining the remaining rows, Elasticsearch point-in-time (PIT) contexts are closed instead of waiting for their 5-minute keep-alive, and Neo4j transactions are rolled back instead of staying open until the pooled connection is reused. A Flight client may still receive buffered data before it sees `DeadlineExceeded`. The Python SDK raises `DCHTimeoutError` during iteration. Treat the data received so far as a partial result.

`readTimeout` also bounds each upstream read for `elasticsearch`, `milvus`, `s3` and `uri`. That timer runs independently of Flight.

The `postgres` connector does not set `idle_in_transaction_session_timeout`. PostgreSQL treats a read transaction as idle once the end of the result fits in socket buffers, so that timer would abort clients that are still reading. A role-level or server-level `idle_in_transaction_session_timeout` still applies and can fail a slow reader at the end of its result.

The `neo4j` connector runs each query in an explicit transaction so that it can roll back an abandoned read. Queries that require an implicit transaction, such as `CALL { ... } IN TRANSACTIONS`, are not supported. When a client cancels while the connector waits for the next rows from Neo4j, the connector finishes that exchange before rolling back, so a query whose next rows are slow to produce keeps running until they arrive. If Neo4j stops responding during that exchange or the rollback, the connection stays checked out of the pool until the TCP connection fails. Transient errors (Neo4j `TransientError`, `NotALeader` and similar) when starting a query are retried with exponential backoff for up to 60 seconds.

In standalone TOML configurations, `read_timeout_secs = 0` means unset: a connector section inherits `[connectors.default]`, which falls back to 30 seconds.

## Configure the limits

Connector configuration is service-level: only a platform admin can change it. Set it on the DataConnectService CR, per connector:

```yaml
spec:
  flightService:
    connectors:
      - name: postgres
        enabled: true
        requestTimeout: 5m
        readTimeout: 1m
      - name: sqlite
        enabled: true
        requestTimeout: 1m
```

Omitting either timeout leaves that setting at its 30-second default.

> **Caution**: the PostgreSQL statement timeout is a session default applied by the connector. The connector sends its own `statement_timeout` on every connection, which takes precedence over any role-level default set with `ALTER ROLE ... SET`. A database role can lower, raise, or disable its own `statement_timeout` within a session, so treat it as a guardrail against accidental resource exhaustion rather than a hard security boundary. A hard maximum requires an independent enforcement mechanism outside the client session.

# 5. Credential least privilege

Data Connect Hub executes queries verbatim under the database role stored in the connection's credentials; it does not parse, rewrite, or restrict them beyond the timeouts above. For PostgreSQL connections this means:

- **Reads are bounded by the database role.** Anyone who can query a connection through Data Connect Hub can read exactly what that connection's role can read. Grant the role `SELECT` only on the schemas and tables the connection is meant to expose.
- **Writes to non-temporary tables are rejected.** Queries run inside a read-only transaction, so `INSERT`, `UPDATE`, `DELETE`, and DDL affecting non-temporary tables fail regardless of the role's privileges. PostgreSQL may permit modifications to existing temporary tables in a read-only transaction. Non-transactional side effects (for example `pg_sleep` or functions that reach other systems) are not blocked by read-only mode.
- **Avoid privileged roles.** A connection whose credentials have `SUPERUSER` — or otherwise access to system catalogs such as `pg_authid` — exposes that data to everyone who can query the connection. Provision a dedicated role per connection, without `SUPERUSER`, `CREATEROLE`, or ownership of the tables it reads.

Recommended role setup:

```sql
CREATE ROLE dch_reader LOGIN;
GRANT USAGE ON SCHEMA my_schema TO dch_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA my_schema TO dch_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE app_owner IN SCHEMA my_schema
GRANT SELECT ON TABLES TO dch_reader;
-- Repeat with FOR ROLE for each role that creates tables in this schema.
-- Applies only to sessions that do not set their own statement_timeout
-- (for example psql); DCH sessions always send the connector's requestTimeout.
ALTER ROLE dch_reader SET statement_timeout = '5min';
```

The role-level `statement_timeout` above does not govern DCH sessions — the connector sends its own `statement_timeout` on every connection, which takes precedence. To allow longer queries through Data Connect Hub, set `requestTimeout: 5m` on the `postgres` connector entry as shown in [Configure the limits](#configure-the-limits).
