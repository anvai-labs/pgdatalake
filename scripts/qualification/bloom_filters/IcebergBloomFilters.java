import java.io.File;
import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetValueWriter;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.schema.MessageType;

/**
 * Files of Iceberg Java for bloom_filters.py. Its arguments are the directory to
 * write to and nothing else; iceberg-parquet, iceberg-data and hadoop-client-api
 * have to be on the class path. The release of parquet-java that writes the
 * filters is the one on the class path.
 */
public class IcebergBloomFilters {
    private static final int ROWS = 24576;
    private static final String[] ENDS = {
        "", "a", "\u00e9", "\u20ac", "\ud83d\ude00", "\u007f", "b".repeat(11), "c".repeat(12), "d".repeat(13), "e".repeat(300)
    };

    /** Few values first and many later, so that a small dictionary overflows after some pages. */
    private static Object value(Type type, int row, int distinct, boolean nulls) {
        if (nulls && row % 7 == 0) {
            return null;
        }
        int number = (row < 3000 ? row % 40 : (int) ((long) row * 7919 % distinct)) * 2 - distinct;
        return switch (type.typeId()) {
            case INTEGER -> number;
            case LONG -> (long) number;
            default -> number == 0 ? "" : number + ENDS[Math.floorMod(number / 2, ENDS.length)];
        };
    }

    /** The writer of generic records, whose factory has another name in older releases. */
    private static ParquetValueWriter<?> writer(Schema schema, MessageType message) {
        try {
            try {
                return (ParquetValueWriter<?>) GenericParquetWriter.class
                    .getMethod("create", Schema.class, MessageType.class).invoke(null, schema, message);
            } catch (NoSuchMethodException older) {
                return (ParquetValueWriter<?>) GenericParquetWriter.class
                    .getMethod("buildWriter", MessageType.class).invoke(null, message);
            }
        } catch (ReflectiveOperationException error) {
            throw new IllegalStateException(error);
        }
    }

    public static void main(String[] args) throws Exception {
        int file = 0;
        for (Type type : new Type[] {Types.IntegerType.get(), Types.LongType.get(), Types.StringType.get()})
        for (int distinct : new int[] {50, 3000, 20000})
        for (boolean nulls : new boolean[] {false, true})
        for (String dictionary : new String[] {"64", "4096", "2097152"})
        for (String page : new String[] {"1024", "1048576"})
        for (WriterVersion version : WriterVersion.values()) {
            Schema schema = new Schema(Types.NestedField.optional(1, "v", type));
            Map<String, String> properties = new HashMap<>();
            properties.put("write.parquet.bloom-filter-enabled.column.v", "true");
            properties.put("write.parquet.dict-size-bytes", dictionary);
            properties.put("write.parquet.page-size-bytes", page);
            properties.put("write.parquet.row-group-size-bytes", "65536");
            properties.put("write.parquet.row-group-check-min-record-count", "100");
            properties.put("write.parquet.compression-codec", "uncompressed");
            Parquet.WriteBuilder builder = Parquet.write(Files.localOutput(new File(args[0], file++ + ".parquet")))
                .schema(schema).setAll(properties).writerVersion(version)
               .createWriterFunc(message -> writer(schema, message));
            try (FileAppender<Record> appender = builder.build()) {
                for (int row = 0; row < ROWS; row++) {
                    Record record = GenericRecord.create(schema);
                    record.setField("v", value(type, row, distinct, nulls));
                    appender.add(record);
                }
            }
        }
    }
}
