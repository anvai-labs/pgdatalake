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
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Path;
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
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;

public class EmbeddedReaderApacheCheck {
    private static final class LocalFileIO implements FileIO {
        private final Path root;

        private LocalFileIO(Path root) {
            this.root = root;
        }

        @Override
        public InputFile newInputFile(String path) {
            try {
                Path file = Path.of(URI.create(path)).toRealPath();
                if (!file.startsWith(root)) {
                    throw new IllegalStateException("Iceberg fixture input outside " + root + ": " + path);
                }
                return Files.localInput(file.toFile());
            } catch (IOException error) {
                throw new UncheckedIOException(error);
            }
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

    private static NestedField field(Schema schema, int id) {
        NestedField field = schema.findField(id);
        if (field == null) {
            throw new IllegalStateException("Iceberg schema " + schema.schemaId() + " lacks field ID " + id);
        }
        return field;
    }

    private static List<NestedField> fields(Schema schema, JsonNode ids) {
        var fields = new ArrayList<NestedField>();
        ids.forEach(id -> fields.add(field(schema, id.asInt())));
        return fields;
    }

    private static void checkSchema(Schema schema, JsonNode expected) {
        var columns = schema.columns();
        if (columns.size() != expected.size()) {
            throw new IllegalStateException("Expected pinned Iceberg fields " + expected + ", got " + columns);
        }
        for (int index = 0; index < columns.size(); index++) {
            NestedField field = columns.get(index);
            JsonNode spec = expected.get(index);
            if (field.fieldId() != spec.get("id").asInt()
                    || !field.name().equals(spec.get("name").asText())
                    || !field.type().equals(Types.fromPrimitiveString(spec.get("type").asText()))
                    || field.isRequired() != spec.get("required").asBoolean()) {
                throw new IllegalStateException("Expected pinned Iceberg field " + spec + ", got " + field);
            }
        }
    }

    private static Evaluator residualEvaluator(Schema schema, Schema transport, JsonNode residual) {
        if (residual == null) {
            return null;
        }
        String name = field(schema, residual.get("field_id").asInt()).name();
        Object operand = value(residual.get("value"));
        var expression = switch (residual.get("op").asText()) {
            case "ge" -> Expressions.greaterThanOrEqual(name, operand);
            case "eq" -> Expressions.equal(name, operand);
            default -> throw new IllegalArgumentException("Unsupported residual: " + residual);
        };
        return new Evaluator(transport.asStruct(), expression);
    }

    private static void scan(Table table, long snapshot, Schema schema, JsonNode test) throws Exception {
        var projectedFields = fields(schema, test.get("projection"));
        var transportFields = test.has("transport_projection")
                ? fields(schema, test.get("transport_projection")) : projectedFields;
        JsonNode expected = test.get("expected");
        String label = test.get("id").asText();
        var expectedFieldIds = new ArrayList<Integer>();
        expected.get("schema_field_ids").forEach(id -> expectedFieldIds.add(id.asInt()));
        var projectedFieldIds = projectedFields.stream().map(NestedField::fieldId).toList();
        if (!projectedFieldIds.equals(expectedFieldIds)) {
            throw new IllegalStateException(label + ": expected field IDs " + expectedFieldIds
                    + ", got " + projectedFieldIds);
        }

        Schema transport = new Schema(transportFields);
        var reader = IcebergGenerics.read(table).useSnapshot(snapshot).project(transport);
        // Generic scan filters can bind against the current schema during
        // delete planning. Evaluate the residual on the pinned fields after deletes.
        Evaluator evaluator = residualEvaluator(schema, transport, test.get("residual"));
        var transportRow = GenericRecord.create(transport);

        int count = 0;
        Map<List<Object>, Integer> actual = new HashMap<>();
        try (var rows = reader.build()) {
            for (var row : rows) {
                if (evaluator != null) {
                    transportFields.forEach(field -> transportRow.setField(field.name(), row.getField(field.name())));
                    if (!evaluator.eval(transportRow)) {
                        continue;
                    }
                }
                // Generic scans can carry the columns needed for delete matching.
                var projected = new ArrayList<Object>();
                projectedFields.forEach(field -> projected.add(row.getField(field.name())));
                actual.merge(projected, 1, Integer::sum);
                count++;
            }
        }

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
        long expectedSnapshot = Long.parseLong(pin.get("snapshot_id").asText());
        Path metadata = Path.of(args[0]).toAbsolutePath().normalize();
        Path metadataDir = metadata.getParent();
        if (metadataDir == null || !metadataDir.endsWith("metadata")) {
            throw new IllegalArgumentException("Expected metadata file under <root>/metadata");
        }
        Path root = metadataDir.getParent().toRealPath();
        var operations = new StaticTableOperations(metadata.toUri().toString(), new LocalFileIO(root));
        Table table = new BaseTable(operations, "embedded-reader");
        if (!root.equals(Path.of(URI.create(table.location())))) {
            throw new IllegalStateException("Expected Iceberg table location " + root + ", got " + table.location());
        }
        int expectedFormat = pin.get("format_version").asInt();
        int actualFormat = operations.current().formatVersion();
        if (actualFormat != expectedFormat) {
            throw new IllegalStateException("Expected Iceberg format version " + expectedFormat + ", got " + actualFormat);
        }
        UUID expectedUuid = UUID.fromString(pin.get("table_uuid").asText());
        UUID actualUuid = table.uuid();
        if (!expectedUuid.equals(actualUuid)) {
            throw new IllegalStateException("Expected Iceberg table UUID " + expectedUuid + ", got " + actualUuid);
        }
        String ref = pin.get("ref").asText();
        var snapshot = table.snapshot(ref);
        if (snapshot == null) {
            throw new IllegalStateException("No Iceberg snapshot for ref " + ref);
        }
        if (snapshot.snapshotId() != expectedSnapshot) {
            throw new IllegalStateException("Expected Iceberg snapshot " + expectedSnapshot
                    + " for ref " + ref + ", got " + snapshot.snapshotId());
        }
        int expectedSchemaId = pin.get("schema_id").asInt();
        Integer schemaId = snapshot.schemaId();
        if (schemaId == null || schemaId != expectedSchemaId) {
            throw new IllegalStateException("Expected Iceberg schema ID " + expectedSchemaId
                    + " for snapshot " + expectedSnapshot + ", got " + schemaId);
        }
        Schema schema = table.schemas().get(schemaId);
        if (schema == null) {
            throw new IllegalStateException("Missing Iceberg schema ID " + schemaId);
        }
        checkSchema(schema, vector.get("schema"));
        for (JsonNode test : vector.get("cases")) {
            scan(table, snapshot.snapshotId(), schema, test);
        }
    }
}
