# Binary download via the DownloadBinary action.
#
# The action body is the UTF-8 file path. Each do_action result carries the
# next raw piece of the file; an empty file yields no results.

import pyarrow.flight as flight

uri = "grpc://127.0.0.1:50051"
headers = {
    "x-data-connection-id": "57f315b1-eba0-42a2-bffd-62c03a27a3ee",
    "x-tenant-id": "marius",
    "authorization": "Bearer abc123",
}

client = flight.connect(uri)
options = flight.FlightCallOptions(headers=[(k.encode(), v.encode()) for k, v in headers.items()])

download_path = "some/file/path.parquet"

print(f"Binary download: {download_path}")
action = flight.Action("DownloadBinary", download_path.encode("utf-8"))
data = b"".join(result.body.to_pybytes() for result in client.do_action(action, options))
print(f"  result: {len(data)} bytes")
