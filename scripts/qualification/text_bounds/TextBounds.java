import java.io.File;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Random;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

/**
 * Writes the values of "text_bounds.py values" (first argument) with the
 * parquet-hadoop on the class path into the directory of the second argument,
 * which has to exist. Needs hadoop-client-api and hadoop-client-runtime too,
 * and -Djava.security.manager=allow on Java 23. Later ones refuse that flag and
 * need a Hadoop client of 3.4.3 or newer.
 */
public class TextBounds {
    public static void main(String[] args) throws Exception {
        MessageType type = MessageTypeParser.parseMessageType("message s { optional binary t (UTF8); }");
        byte[] reused = new byte[1 << 16];
        for (File values : new File(args[0]).listFiles((dir, name) -> name.endsWith(".txt"))) {
            int seed = Integer.parseInt(values.getName().replace(".txt", ""));
            Random random = new Random(seed);
            File out = new File(args[1], seed + ".parquet");
            try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(out.toURI()))
                    .withType(type)
                    .withConf(new Configuration(false))
                    .withDictionaryEncoding(random.nextBoolean())
                    .withPageSize(new int[] {64, 1024, 1 << 20}[random.nextInt(3)])
                    .withRowGroupSize(new int[] {4096, 65536, 1 << 27}[random.nextInt(3)])
                    .withWriterVersion(random.nextBoolean() ? WriterVersion.PARQUET_1_0 : WriterVersion.PARQUET_2_0)
                    .build()) {
                for (String line : Files.readAllLines(Paths.get(values.getPath()))) {
                    SimpleGroup row = new SimpleGroup(type);
                    if (line.startsWith("+")) {
                        int length = (line.length() - 1) / 2;
                        for (int i = 0; i < length; i++)
                            reused[i] = (byte) Integer.parseInt(line.substring(1 + 2 * i, 3 + 2 * i), 16);
                        // A caller may fill the same buffer again for the next value.
                        row.add("t", seed % 2 == 0
                                ? Binary.fromReusedByteArray(reused, 0, length)
                                : Binary.fromConstantByteArray(Arrays.copyOf(reused, length)));
                    }
                    writer.write(row);
                }
            }
        }
    }
}
