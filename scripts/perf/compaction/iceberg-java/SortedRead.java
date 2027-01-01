import java.util.*;
import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.data.*;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.expressions.*;
import org.apache.iceberg.io.*;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.rest.RESTCatalog;

/**
 * Args: namespace table scope. Reads a table with Iceberg's own planner and Parquet reader, and
 * checks each file against the table's order with Iceberg's own comparator.
 */
public class SortedRead {
  public static void main(String[] a) throws Exception {
    try (RESTCatalog c = new RESTCatalog()) {
      c.initialize("sorted-read", Map.of("uri", "http://127.0.0.1:8181/catalog", "warehouse", "smoke",
          "io-impl", "org.apache.iceberg.aws.s3.S3FileIO", "s3.endpoint", "http://127.0.0.1:9000",
          "s3.path-style-access", "true", "s3.access-key-id", "lakehouse-test",
          "s3.secret-access-key", "lakehouse-test-password", "client.region", "us-east-1",
          "http-client.type", "urlconnection"));
      Table t = c.loadTable(TableIdentifier.of(a[0], a[1]));
      System.out.println("order " + t.sortOrder());
      Comparator<StructLike> order = SortOrderComparators.forSchema(t.schema(), t.sortOrder());
      long rows = 0; int files = 0; StructLike last = null; boolean within = true;
      List<FileScanTask> tasks = new ArrayList<>();
      try (CloseableIterable<FileScanTask> p = t.newScan().includeColumnStats().planFiles()) { p.forEach(tasks::add); }
      for (FileScanTask f : tasks) {
        files++;
        long n = 0; Record prev = null;
        try (CloseableIterable<Record> r = Parquet.read(t.io().newInputFile(f.file())).project(t.schema())
            .createReaderFunc(s -> GenericParquetReaders.buildReader(t.schema(), s)).build()) {
          for (Record x : r) { if (prev != null && order.compare(prev, x) > 0) within = false; prev = x.copy(); n++; }
        }
        if (n != f.file().recordCount()) throw new AssertionError("count " + n);
        rows += n;
        System.out.println("file order_id=" + f.file().sortOrderId() + " rows=" + n);
      }
      int planned = 0;
      try (CloseableIterable<FileScanTask> p = t.newScan().filter(Expressions.equal("scope", Long.parseLong(a[2]))).planFiles()) {
        for (FileScanTask f : p) planned++; }
      long hit = 0, sum = 0;
      try (CloseableIterable<Record> r = IcebergGenerics.read(t).where(Expressions.equal("scope", Long.parseLong(a[2]))).build()) {
        for (Record x : r) { hit++; if (x.getField("seq") != null) sum += ((Number) x.getField("seq")).longValue(); } }
      System.out.println("files=" + files + " rows=" + rows + " in_order=" + within + " planned_for_scope=" + planned
          + " scope_rows=" + hit + " scope_seq_sum=" + sum);
    }
  }
}
