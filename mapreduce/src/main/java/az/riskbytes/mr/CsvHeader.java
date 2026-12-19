package az.riskbytes.mr;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/** Reads the header in the driver so that mappers can find columns by name. */
final class CsvHeader {

    private static final String HEADER_KEY = "riskbytes.csv.header";

    private CsvHeader() {
    }

    static void store(Configuration conf, Path input) throws IOException {
        FileSystem fs = input.getFileSystem(conf);
        Path file = Arrays.stream(fs.listStatus(input))
                .filter(status -> status.isFile() && status.getLen() > 0)
                .map(FileStatus::getPath)
                .findFirst()
                .orElseThrow(() -> new IOException("No data files in " + input));
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(fs.open(file), StandardCharsets.UTF_8))) {
            conf.set(HEADER_KEY, reader.readLine());
        }
    }

    static String line(Configuration conf) {
        return conf.get(HEADER_KEY);
    }

    static int indexOf(Configuration conf, String column) {
        int index = CsvLine.split(line(conf)).indexOf(column);
        if (index < 0) {
            throw new IllegalArgumentException("Missing column: " + column);
        }
        return index;
    }
}
