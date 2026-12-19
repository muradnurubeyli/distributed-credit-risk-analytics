package az.riskbytes.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class JobsTest {

    @TempDir
    Path dir;

    @Test
    void splitsQuotedFields() {
        assertEquals(List.of("1", "Spouse, partner", "", "say \"hi\""),
                CsvLine.split("1,\"Spouse, partner\",,\"say \"\"hi\"\"\""));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void countsDefaultsPerCategory(boolean combine) throws Exception {
        List<String> output = run(new DefaultRateJob(), combine, List.of(
                "SK_ID_CURR,TARGET,NAME_TYPE_SUITE",
                "1,1,Family",
                "2,0,Family",
                "3,0,\"Spouse, partner\"",
                "4,1,"), "NAME_TYPE_SUITE");

        assertEquals(List.of("Family\t2\t1", "Spouse, partner\t1\t0", "UNKNOWN\t1\t1"), output);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void totalsPaymentsPerApplicant(boolean combine) throws Exception {
        List<String> output = run(new PaymentHistoryJob(), combine, List.of(
                "SK_ID_CURR,DAYS_INSTALMENT,DAYS_ENTRY_PAYMENT,AMT_PAYMENT",
                "7,-100.0,-90.0,10.50",
                "7,-70.0,-75.0,20.25",
                "7,-40.0,,",
                "8,-10.0,-9.0,1.0"));

        assertEquals(List.of("7\t3\t1\t10\t3075", "8\t1\t1\t1\t100"), output);
    }

    private List<String> run(Tool job, boolean combine, List<String> csv, String... extraArgs)
            throws Exception {
        Path input = Files.createDirectory(dir.resolve("input"));
        Files.write(input.resolve("rows.csv"), csv);
        Path output = dir.resolve("output");

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("mapreduce.framework.name", "local");
        conf.setBoolean(JobRunner.COMBINE_KEY, combine);
        conf.setInt(JobRunner.REDUCES_KEY, 1);

        String[] args = Stream.concat(Stream.of(input.toString(), output.toString()), Stream.of(extraArgs))
                .toArray(String[]::new);
        assertEquals(0, ToolRunner.run(conf, job, args));
        return Files.readAllLines(output.resolve("part-r-00000")).stream()
                .sorted()
                .collect(Collectors.toList());
    }
}
