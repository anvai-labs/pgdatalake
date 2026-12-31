import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.iceberg.parquet.ParquetValueWriter;
import org.apache.iceberg.types.Types;
import org.apache.parquet.schema.MessageType;

/**
 * Tables of Iceberg Java for integer_bounds.py. The arguments are the directory
 * to write to and the output of its `foreign`. The class path has to hold
 * iceberg-core, iceberg-data, iceberg-parquet, hadoop-client-api and
 * hadoop-client-runtime. From Java 18 to 23 Hadoop's client needs
 * -Djava.security.manager=allow.
 */
public class IntegerBounds {
    private static final Schema SCHEMA = new Schema(
        Types.NestedField.optional(1, "i", Types.IntegerType.get()),
        Types.NestedField.optional(2, "l", Types.LongType.get()),
        Types.NestedField.optional(3, "p", Types.IntegerType.get()));

    /** NULLs alone, the whole range, or few values, with an extreme in the last row. */
    private static Long value(Random random, int kind, int row, int count, boolean wide) {
        long low = wide ? Long.MIN_VALUE : Integer.MIN_VALUE;
        long high = wide ? Long.MAX_VALUE : Integer.MAX_VALUE;
        if (kind == 0 || (kind == 4 && row < count / 2) || (kind % 2 == 1 && random.nextInt(3) == 0)) {
            return null;
        }
        if (kind >= 3 && row == count - 1) {
            return random.nextBoolean() ? low : high;
        }
        if (kind == 1) {
            return wide ? random.nextLong() : (long) random.nextInt();
        }
        return (long) random.nextInt(1000) - (kind == 2 ? 2000 : 500);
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

    private static DataFile write(Table table, Random random) throws Exception {
        int count = new int[] {1, 2, 500, 7000}[random.nextInt(4)];
        int first = random.nextInt(6);
        int second = random.nextInt(6);
        String path = table.location() + "/data/" + random.nextLong() + ".parquet";
        DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(path)).forTable(table)
            .createWriterFunc(message -> writer(table.schema(), message)).build();
        try (writer) {
            for (int row = 0; row < count; row++) {
                Record record = GenericRecord.create(table.schema());
                Long narrow = value(random, first, row, count, false);
                record.setField("i", narrow == null ? null : (Object) narrow.intValue());
                record.setField("l", value(random, second, row, count, true));
                record.setField("p", row % 3);
                writer.write(record);
            }
        }
        return writer.toDataFile();
    }

    /** What the add_files procedure of the engines does: it takes the footer's word. */
    private static DataFile read(Table table, File file) {
        NameMapping names = MappingUtil.create(table.schema());
        Metrics metrics = ParquetUtil.fileMetrics(Files.localInput(file), MetricsConfig.forTable(table), names);
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath(file.getPath()).withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(file.length()).withMetrics(metrics).build();
    }

    private static List<File> foreign(String directory, String kind) {
        File[] files = new File(directory, kind).getAbsoluteFile().listFiles((dir, name) -> name.endsWith(".parquet"));
        return Arrays.stream(files).sorted().toList();
    }

    private static void append(Table table, List<DataFile> files) {
        AppendFiles append = table.newAppend();
        files.forEach(append::appendFile);
        append.commit();
    }

    public static void main(String[] args) throws Exception {
        String root = new File(args[0]).getAbsolutePath();
        HadoopTables tables = new HadoopTables(new Configuration());
        for (int seed = 0; seed < 48; seed++) {
            Random random = new Random(seed);
            Map<String, String> properties = Map.of(
                "write.parquet.row-group-size-bytes", random.nextBoolean() ? "2048" : "134217728",
                "write.parquet.row-group-check-min-record-count", "100",
                "write.parquet.page-size-bytes", random.nextBoolean() ? "64" : "1048576",
                "write.parquet.dict-size-bytes", random.nextBoolean() ? "64" : "2097152",
                "write.metadata.metrics.default", List.of("truncate(16)", "truncate(2)", "full").get(random.nextInt(3)));
            Table table = tables.create(SCHEMA, PartitionSpec.unpartitioned(), properties, root + "/own/s" + seed);
            List<DataFile> files = new ArrayList<>();
            for (int file = 0; file < 3; file++) {
                files.add(write(table, random));
            }
            append(table, files);
            if (seed % 3 == 0) {
                // Row groups copied whole into one file, as a rewrite by row groups does.
                List<File> parts = files.stream().map(file -> new File(file.path().toString())).toList();
                File joined = new File(root + "/own/s" + seed + "/data/joined.parquet");
                Parquet.concat(parts, joined, 2048, SCHEMA, Collections.emptyMap());
                append(table, List.of(read(table, joined)));
            }
        }
        for (String kind : new String[] {"right", "right_ids", "widened", "widened_ids"}) {
            Table table = tables.create(SCHEMA, PartitionSpec.unpartitioned(),
                root + "/" + (kind.startsWith("right") ? "own" : kind) + "/imported_" + kind);
            append(table, foreign(args[1], kind).stream().map(file -> read(table, file)).toList());
        }
        Table table = tables.create(SCHEMA, PartitionSpec.unpartitioned(), root + "/widened_joined/joined");
        for (String kind : new String[] {"widened", "widened_ids"}) {
            File joined = new File(root + "/widened_joined/" + kind + ".parquet");
            Parquet.concat(foreign(args[1], kind), joined, 2048, SCHEMA, Collections.emptyMap());
            append(table, List.of(read(table, joined)));
        }
    }
}
