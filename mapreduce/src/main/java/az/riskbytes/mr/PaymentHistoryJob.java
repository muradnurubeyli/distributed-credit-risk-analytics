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

/** Payment behaviour per applicant from installments_payments. */
public class PaymentHistoryJob extends Configured implements Tool {

    public static class Map extends Mapper<LongWritable, Text, LongWritable, PaymentStats> {

        private final LongWritable applicant = new LongWritable();
        private final PaymentStats stats = new PaymentStats();
        private String header;
        private int applicantIndex;
        private int dueIndex;
        private int paidIndex;
        private int amountIndex;

        @Override
        protected void setup(Context context) {
            header = CsvHeader.line(context.getConfiguration());
            applicantIndex = CsvHeader.indexOf(context.getConfiguration(), "SK_ID_CURR");
            dueIndex = CsvHeader.indexOf(context.getConfiguration(), "DAYS_INSTALMENT");
            paidIndex = CsvHeader.indexOf(context.getConfiguration(), "DAYS_ENTRY_PAYMENT");
            amountIndex = CsvHeader.indexOf(context.getConfiguration(), "AMT_PAYMENT");
        }

        @Override
        protected void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            String row = line.toString();
            if (row.equals(header)) {
                return;
            }
            List<String> fields = CsvLine.split(row);
            applicant.set(Long.parseLong(fields.get(applicantIndex)));
            stats.setRow(fields.get(dueIndex), fields.get(paidIndex), fields.get(amountIndex));
            context.write(applicant, stats);
        }
    }

    public static class Sum extends Reducer<LongWritable, PaymentStats, LongWritable, PaymentStats> {

        private final PaymentStats total = new PaymentStats();

        @Override
        protected void reduce(LongWritable key, Iterable<PaymentStats> values, Context context)
                throws IOException, InterruptedException {
            total.clear();
            values.forEach(total::add);
            context.write(key, total);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: PaymentHistoryJob <input> <output>");
            return 2;
        }
        Job job = JobRunner.create(getConf(), "payment-history", new Path(args[0]), new Path(args[1]));
        job.setMapperClass(Map.class);
        if (JobRunner.combineEnabled(getConf())) {
            job.setCombinerClass(Sum.class);
        }
        job.setReducerClass(Sum.class);
        job.setOutputKeyClass(LongWritable.class);
        job.setOutputValueClass(PaymentStats.class);
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new PaymentHistoryJob(), args));
    }
}
