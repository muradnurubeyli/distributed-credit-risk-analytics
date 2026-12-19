package az.riskbytes.mr;

import java.io.IOException;
import java.util.List;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/** Applications and repayment difficulties per value of one categorical column. */
public class DefaultRateJob extends Configured implements Tool {

    private static final String GROUP_BY_KEY = "riskbytes.groupBy";

    public static class Map extends Mapper<LongWritable, Text, Text, DefaultCounts> {

        private final Text category = new Text();
        private final DefaultCounts counts = new DefaultCounts();
        private String header;
        private int categoryIndex;
        private int targetIndex;

        @Override
        protected void setup(Context context) {
            header = CsvHeader.line(context.getConfiguration());
            categoryIndex = CsvHeader.indexOf(context.getConfiguration(),
                    context.getConfiguration().get(GROUP_BY_KEY));
            targetIndex = CsvHeader.indexOf(context.getConfiguration(), "TARGET");
        }

        @Override
        protected void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            String row = line.toString();
            if (row.equals(header)) {
                return;
            }
            List<String> fields = CsvLine.split(row);
            String value = fields.get(categoryIndex);
            category.set(value.isEmpty() ? "UNKNOWN" : value);
            counts.set(1, Long.parseLong(fields.get(targetIndex)));
            context.write(category, counts);
        }
    }

    public static class Sum extends Reducer<Text, DefaultCounts, Text, DefaultCounts> {

        private final DefaultCounts total = new DefaultCounts();

        @Override
        protected void reduce(Text key, Iterable<DefaultCounts> values, Context context)
                throws IOException, InterruptedException {
            total.set(0, 0);
            values.forEach(total::add);
            context.write(key, total);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: DefaultRateJob <input> <output> <column>");
            return 2;
        }
        getConf().set(GROUP_BY_KEY, args[2]);
        Job job = JobRunner.create(getConf(), "default-rate-by-" + args[2],
                new Path(args[0]), new Path(args[1]));
        job.setMapperClass(Map.class);
        if (JobRunner.combineEnabled(getConf())) {
            job.setCombinerClass(Sum.class);
        }
        job.setReducerClass(Sum.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DefaultCounts.class);
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new DefaultRateJob(), args));
    }
}
