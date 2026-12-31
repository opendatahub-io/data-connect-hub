# Flight SQL query via get_flight_info -> do_get.
#
# Flight SQL commands are protobuf messages wrapped in google.protobuf.Any.
# CommandStatementQuery has the same wire layout as StringValue (field 1,
# string), so StringValue encodes it without generated FlightSql_pb2 code.
# An empty CommandGetSqlInfo asks the server for every SqlInfo it registers.

import pyarrow
import pyarrow.flight as flight
from google.protobuf.any_pb2 import Any as PbAny
from google.protobuf.wrappers_pb2 import StringValue

uri = "grpc://127.0.0.1:50051"
headers = {
    "x-data-connection-id": "57f315b1-eba0-42a2-bffd-62c03a27a3ee",
    "x-tenant-id": "marius",
    "authorization": "Bearer abc123",
}

client = flight.connect(uri)
options = flight.FlightCallOptions(headers=[(k.encode(), v.encode()) for k, v in headers.items()])

TYPE_URL_PREFIX = "type.googleapis.com/arrow.flight.protocol.sql."
SQL_INFO_NAMES = {
    0: "server_name",
    1: "server_version",
    2: "server_arrow_version",
    3: "read_only",
    4: "sql",
    5: "substrait",
}


def command(name, value=b""):
    cmd = PbAny()
    cmd.type_url = TYPE_URL_PREFIX + name
    cmd.value = value
    return cmd.SerializeToString()


def fetch(cmd):
    info = client.get_flight_info(flight.FlightDescriptor.for_command(cmd), options)
    tables = [client.do_get(endpoint.ticket, options).read_all() for endpoint in info.endpoints]
    return pyarrow.concat_tables(tables)


info = fetch(command("CommandGetSqlInfo"))
print("Server Info:")
for code, value in zip(info.column("info_name").to_pylist(), info.column("value").to_pylist()):
    print(f"  {SQL_INFO_NAMES.get(code, code)}: {value}")
print()

query = StringValue(value="SELECT * FROM prompts").SerializeToString()
table = fetch(command("CommandStatementQuery", query))
print(table.to_pandas())

client.close()
