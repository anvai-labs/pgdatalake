/*
 * Optional cross-check with Apache Iceberg 1.10.0. Generate the fixture without
 * --location and supply a classpath with iceberg-data, iceberg-parquet and
 * their runtime dependencies, including the Hadoop client API and runtime.
 *
 * java --class-path "$ICEBERG_CLASSPATH" EmbeddedReaderApacheCheck.java \
 *     <local-metadata.json> <embedded-reader-v1.json>
 */

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types.NestedField;

public class EmbeddedReaderApacheCheck {
    private static final class LocalFileIO implements FileIO {
        @Override
        public InputFile newInputFile(String path) {
            return Files.localInput(new File(URI.create(path)));
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException();
        }
    }

    private static Object value(JsonNode node) {
        if (node.isNull()) {
            return null;
        }
        if (node.isIntegralNumber()) {
            return node.longValue();
        }
        if (node.isTextual()) {
            return node.textValue();
        }
        throw new IllegalArgumentException("Unsupported fixture value: " + node);
    }

    private static List<NestedField> fields(Table table, JsonNode ids) {
        var fields = new ArrayList<NestedField>();
        ids.forEach(id -> fields.add(table.schema().findField(id.asInt())));
        return fields;
    }

    private static void scan(Table table, long snapshot, JsonNode test) throws Exception {
        var projectedFields = fields(table, test.get("projection"));
        var transportFields = test.has("transport_projection")
                ? fields(table, test.get("transport_projection")) : projectedFields;
        var reader = IcebergGenerics.read(table).useSnapshot(snapshot).project(new Schema(transportFields));
        JsonNode residual = test.get("residual");
        if (residual != null) {
            String name = table.schema().findField(residual.get("field_id").asInt()).name();
            Object operand = value(residual.get("value"));
            switch (residual.get("op").asText()) {
                case "ge" -> reader.where(Expressions.greaterThanOrEqual(name, operand));
                case "eq" -> reader.where(Expressions.equal(name, operand));
                default -> throw new IllegalArgumentException("Unsupported residual: " + residual);
            }
        }

        int count = 0;
        Map<List<Object>, Integer> actual = new HashMap<>();
        try (var rows = reader.build()) {
            for (var row : rows) {
                // Generic scans can carry the columns needed for delete matching.
                var projected = new ArrayList<Object>();
                projectedFields.forEach(field -> projected.add(row.getField(field.name())));
                actual.merge(projected, 1, Integer::sum);
                count++;
            }
        }

        JsonNode expected = test.get("expected");
        int expectedCount = expected.get("row_count").asInt();
        Map<List<Object>, Integer> multiset = new HashMap<>();
        if (expected.has("rows_unordered")) {
            for (JsonNode row : expected.get("rows_unordered")) {
                var expectedRow = new ArrayList<Object>();
                row.forEach(cell -> expectedRow.add(value(cell)));
                multiset.merge(expectedRow, 1, Integer::sum);
            }
        } else {
            multiset.put(List.of(), expectedCount);
        }
        String label = test.get("id").asText();
        if (count != expectedCount || !actual.equals(multiset)) {
            throw new IllegalStateException(label + ": expected " + multiset + ", got " + actual);
        }
        System.out.println(label + ": " + count + " rows");
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Expected <local-metadata.json> <embedded-reader-v1.json>");
        }
        JsonNode vector = new ObjectMapper().readTree(new File(args[1]));
        JsonNode pin = vector.get("table");
        long snapshot = Long.parseLong(pin.get("snapshot_id").asText());
        String metadata = new File(args[0]).toURI().toString();
        Table table = new BaseTable(new StaticTableOperations(metadata, new LocalFileIO()), "embedded-reader");
        UUID expectedUuid = UUID.fromString(pin.get("table_uuid").asText());
        UUID actualUuid = table.uuid();
        if (!expectedUuid.equals(actualUuid)) {
            throw new IllegalStateException("Expected Iceberg table UUID " + expectedUuid + ", got " + actualUuid);
        }
        if (table.snapshot(pin.get("ref").asText()).snapshotId() != snapshot
                || table.schema().schemaId() != pin.get("schema_id").asInt()) {
            throw new IllegalStateException("Unexpected Iceberg snapshot or schema");
        }
        for (JsonNode test : vector.get("cases")) {
            scan(table, snapshot, test);
        }
    }
}
