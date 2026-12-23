"""REST check-connection and test-credentials endpoints."""

from __future__ import annotations

import os
import re
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from data_connect_hub import DataConnectClient, DCHHTTPError


class TestRestCheckConnection:
    def test_readiness_success(
        self,
        rest_client: DataConnectClient,
        pg_flight_connection: str,
    ) -> None:
        rest_client.check_connection_readiness(pg_flight_connection)

    def test_readiness_updates_status_to_ready(
        self,
        rest_client: DataConnectClient,
        pg_flight_connection: str,
    ) -> None:
        rest_client.check_connection_readiness(pg_flight_connection)
        conn = rest_client.get_connection(pg_flight_connection)
        assert conn.status.state == "ready"

    def test_readiness_nonexistent_connection(
        self,
        rest_client: DataConnectClient,
    ) -> None:
        fake_id = str(uuid.uuid4())
        with pytest.raises(DCHHTTPError):
            rest_client.check_connection_readiness(fake_id)


class TestRestTestCredentials:
    def test_valid_credentials(
        self,
        rest_client: DataConnectClient,
        pg_flight_connection: str,
    ) -> None:
        pg_url = os.environ.get("DCH_TENANT_PG_URL")
        if not pg_url:
            pytest.skip("DCH_TENANT_PG_URL not set (raw PG URL needed)")
        ca_cert_path = os.environ.get("DCH_TENANT_PG_CA_CERT")
        if not ca_cert_path:
            pytest.skip("DCH_TENANT_PG_CA_CERT not set (verify-full CA required)")

        conn = rest_client.get_connection(pg_flight_connection)
        dct_id = conn.data_connection_type_id

        secret: dict[str, str] = {"URI": pg_url}
        if not Path(ca_cert_path).is_file():
            pytest.skip("DCH_TENANT_PG_CA_CERT is not a readable file")
        secret["CA_CERT"] = Path(ca_cert_path).read_text()
        client_cert_path = os.environ.get("DCH_TENANT_PG_CLIENT_CERT")
        client_key_path = os.environ.get("DCH_TENANT_PG_CLIENT_KEY")
        if (
            client_cert_path
            and client_key_path
            and Path(client_cert_path).is_file()
            and Path(client_key_path).is_file()
        ):
            secret["CLIENT_CERT"] = Path(client_cert_path).read_text()
            secret["CLIENT_KEY"] = Path(client_key_path).read_text()

        rest_client.test_credentials(dct_id, secret)

    def test_certificate_only_credentials(
        self,
        rest_client: DataConnectClient,
        pg_flight_connection: str,
    ) -> None:
        """Exercise PostgreSQL cert auth with no password in the URI."""
        pg_url = os.environ.get("DCH_TENANT_PG_URL")
        ca_cert_path = os.environ.get("DCH_TENANT_PG_CA_CERT")
        client_cert_path = os.environ.get("DCH_TENANT_PG_CLIENT_CERT")
        client_key_path = os.environ.get("DCH_TENANT_PG_CLIENT_KEY")
        if not all([pg_url, ca_cert_path, client_cert_path, client_key_path]):
            pytest.skip("PostgreSQL certificate-auth env vars not set")
        if urlsplit(pg_url).password is not None:
            pytest.skip("DCH_TENANT_PG_URL must not contain a password for certificate-only auth")

        conn = rest_client.get_connection(pg_flight_connection)
        secret = {
            "URI": pg_url,
            "CA_CERT": Path(ca_cert_path).read_text(),
            "CLIENT_CERT": Path(client_cert_path).read_text(),
            "CLIENT_KEY": Path(client_key_path).read_text(),
        }
        rest_client.test_credentials(conn.data_connection_type_id, secret)

    def test_password_uri_is_rejected(
        self,
        rest_client: DataConnectClient,
        pg_flight_connection: str,
    ) -> None:
        conn = rest_client.get_connection(pg_flight_connection)
        with pytest.raises(DCHHTTPError) as exc_info:
            rest_client.test_credentials(
                conn.data_connection_type_id,
                {
                    "URI": "postgresql://user:secret@localhost:5432/db?sslmode=verify-full",
                    "CA_CERT": "CA certificate",
                },
            )
        assert exc_info.value.status_code == 502
        assert "The connection check failed" in exc_info.value.body
        assert "must not contain a password" not in exc_info.value.body

    def test_weak_ssl_mode_is_rejected(
        self,
        rest_client: DataConnectClient,
        pg_flight_connection: str,
    ) -> None:
        conn = rest_client.get_connection(pg_flight_connection)
        with pytest.raises(DCHHTTPError) as exc_info:
            rest_client.test_credentials(
                conn.data_connection_type_id,
                {
                    "URI": "postgresql://user@localhost:5432/db?sslmode=require",
                    "CA_CERT": "CA certificate",
                },
            )
        assert exc_info.value.status_code == 502
        assert "The connection check failed" in exc_info.value.body
        assert "sslmode=verify-full" not in exc_info.value.body

    def test_s3_empty_region(
        self,
        rest_client: DataConnectClient,
        s3_flight_connection: str,
    ) -> None:
        """An empty region falls back to the endpoint's own region on AWS, us-east-1 elsewhere."""
        if not fallback_region_is_accepted():
            pytest.skip(FALLBACK_REGION_REFUSED)
        conn = rest_client.get_connection(s3_flight_connection)
        rest_client.test_credentials(conn.data_connection_type_id, s3_credentials_from_env(region=""))

    def test_s3_missing_region(
        self,
        rest_client: DataConnectClient,
        s3_flight_connection: str,
    ) -> None:
        if not fallback_region_is_accepted():
            pytest.skip(FALLBACK_REGION_REFUSED)
        conn = rest_client.get_connection(s3_flight_connection)
        rest_client.test_credentials(conn.data_connection_type_id, s3_credentials_from_env(region=None))

    def test_s3_explicit_region(
        self,
        rest_client: DataConnectClient,
        s3_flight_connection: str,
    ) -> None:
        region = os.environ.get("AWS_DEFAULT_REGION")
        if not region:
            pytest.skip("AWS_DEFAULT_REGION not set")
        conn = rest_client.get_connection(s3_flight_connection)
        rest_client.test_credentials(conn.data_connection_type_id, s3_credentials_from_env(region=region))

    def test_s3_wrong_region_is_rejected(
        self,
        rest_client: DataConnectClient,
        s3_flight_connection: str,
    ) -> None:
        """An explicit region that contradicts the AWS endpoint is not overridden by it."""
        secret = s3_credentials_from_env(region="")
        bucket_region = aws_endpoint_region(secret["AWS_S3_ENDPOINT"])
        if bucket_region is None:
            pytest.skip("S3-compatible stores accept any signing region; needs a regional AWS endpoint")
        wrong_region = "eu-west-1" if bucket_region != "eu-west-1" else "us-west-2"
        secret["AWS_DEFAULT_REGION"] = wrong_region

        conn = rest_client.get_connection(s3_flight_connection)
        with pytest.raises(DCHHTTPError) as exc_info:
            rest_client.test_credentials(conn.data_connection_type_id, secret)
        assert exc_info.value.status_code == 502
        assert "The connection check failed" in exc_info.value.body
        assert wrong_region not in exc_info.value.body
        assert bucket_region not in exc_info.value.body

    def test_invalid_credentials(
        self,
        rest_client: DataConnectClient,
        pg_flight_connection: str,
    ) -> None:
        conn = rest_client.get_connection(pg_flight_connection)
        dct_id = conn.data_connection_type_id

        with pytest.raises(DCHHTTPError) as exc_info:
            rest_client.test_credentials(
                dct_id,
                {"URI": "postgresql://invalid:invalid@nonexistent:5432/nope"},
            )
        assert exc_info.value.status_code == 502

    def test_nonexistent_connection_type(
        self,
        rest_client: DataConnectClient,
    ) -> None:
        fake_type_id = str(uuid.uuid4())
        with pytest.raises(DCHHTTPError):
            rest_client.test_credentials(
                fake_type_id,
                {"URI": "postgresql://x:x@localhost:5432/x"},
            )


def s3_credentials_from_env(region: str | None) -> dict[str, str]:
    """S3 test credentials from the env; `region=None` omits AWS_DEFAULT_REGION."""
    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")
    bucket = os.environ.get("AWS_S3_BUCKET")
    endpoint = os.environ.get("AWS_S3_ENDPOINT")
    if not (access_key and secret_key and bucket and endpoint):
        pytest.skip("AWS S3 env vars not set")

    secret = {
        "AWS_ACCESS_KEY_ID": access_key,
        "AWS_SECRET_ACCESS_KEY": secret_key,
        "AWS_S3_BUCKET": bucket,
        "AWS_S3_ENDPOINT": endpoint,
    }
    if region is not None:
        secret["AWS_DEFAULT_REGION"] = region
    ca_cert_path = os.environ.get("AWS_S3_CA_CERT")
    if ca_cert_path and os.path.exists(ca_cert_path):
        secret["AWS_S3_CA_CERT"] = Path(ca_cert_path).read_text()
    return secret


_AWS_REGION = r"(?:[a-z]{2}|eusc)(?:-[a-z]+)+-\d+"
_AWS_S3_HOST = re.compile(
    rf"(?:[a-z0-9-]+\.)*(?:s3-(?:fips-)?(?P<legacy>{_AWS_REGION})"
    rf"|s3(?:-[a-z0-9-]+)?(?:\.dualstack)?\.(?P<region>{_AWS_REGION})(?:\.vpce)?)"
    r"\.amazonaws\.(?:com(?:\.cn)?|eu)"
)


def aws_endpoint_region(endpoint: str) -> str | None:
    """The region an AWS S3 endpoint names, or None; mirrors `region_from_endpoint` in the connector."""
    host = urlsplit(endpoint if "://" in endpoint else f"https://{endpoint}").hostname or ""
    match = _AWS_S3_HOST.fullmatch(host)
    return (match.group("legacy") or match.group("region")) if match else None


FALLBACK_REGION_REFUSED = "the store's region differs from the region the connector falls back to without one"


def fallback_region_is_accepted() -> bool:
    """Whether the store accepts the region the connector signs for when none is set.

    That is the AWS endpoint's region, else us-east-1. A store in another region refuses it:
    MinIO with a site region, or a bucket outside us-east-1 behind the global AWS endpoint.
    """
    fallback = aws_endpoint_region(os.environ.get("AWS_S3_ENDPOINT", "")) or "us-east-1"
    return fallback == (os.environ.get("AWS_DEFAULT_REGION", "").strip() or "us-east-1")
