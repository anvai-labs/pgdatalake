"""Direct Glue Data Catalog metadata lookup for enrolled, external Iceberg tables."""
from dataclasses import dataclass

from . import _worker


@dataclass(frozen=True)
class GlueTable:
    """A host-selected regional Glue client and its enrolled native identifier."""
    client: object
    catalog_id: str
    database: str
    name: str

    def describe(self):
        """Return the provider definition, including the StorageDescriptor column types."""
        table = self.client.get_table(CatalogId=self.catalog_id, DatabaseName=self.database,
                                      Name=self.name)["Table"]
        if (table.get("CatalogId", self.catalog_id), table.get("DatabaseName"), table.get("Name")) != (
                self.catalog_id, self.database, self.name):
            raise ValueError("Glue returned a different table identity")
        return table

    def metadata_uri(self, published_root):
        table = self.describe()
        if table.get("TargetTable") or table.get("FederatedTable") or table.get("IsRegisteredWithLakeFormation"):
            raise PermissionError("direct Glue profile requires an enrolled whole-table source")
        params = table.get("Parameters", {})
        if table.get("TableType") != "EXTERNAL_TABLE" or params.get("table_type", "").upper() != "ICEBERG":
            raise ValueError("direct Glue profile requires an external Iceberg table")
        location = table.get("StorageDescriptor", {}).get("Location", "")
        if location.rstrip("/") != published_root:
            raise ValueError("Glue storage location differs from the enrolled table root")
        pointer = params.get("metadata_location")
        if not isinstance(pointer, str) or not pointer:
            raise ValueError("missing Glue Iceberg metadata_location")
        return pointer


def scan_glue(enrollment, run, *, table, published_root, storage_endpoint, region, access_key_id,
              secret_access_key, authorize, on_batch, max_batches=16, max_bytes=64 * 1024 * 1024,
              read_window_growth="off", reader_cache=None):
    """Resolve the table once under the current grant and stream its recorded pin.

    The host supplies a Glue client, scoped static S3 credentials and the approved
    storage route. The native reader checks the metadata pointer and all objects.
    Reuse one ReaderCache per authorized principal across calls to opt into
    validated Parquet data ranges. Each call rechecks the grant and pin.
    Use read_window_growth="bulk" only when you expect to consume the full input.
    """
    if table.client.meta.region_name != region:
        raise ValueError("Glue client region differs from the enrolled MVP region")
    if not access_key_id or not secret_access_key:
        raise ValueError("explicit S3 credentials are required")
    identity = None
    if reader_cache is not None:
        identity = (table.client.meta.endpoint_url, table.catalog_id, table.database, table.name)
    worker = _worker(enrollment, run, published_root, authorize, on_batch, max_batches, max_bytes,
                     read_window_growth, reader_cache, native_catalog=identity)
    worker.scan_s3(storage_endpoint, region, access_key_id, secret_access_key,
                   lambda: table.metadata_uri(published_root))
