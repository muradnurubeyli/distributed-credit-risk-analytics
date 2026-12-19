package az.riskbytes.mr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Driver setup shared by both jobs. */
final class JobRunner {

    static final String COMBINE_KEY = "riskbytes.combine";
    static final String REDUCES_KEY = "riskbytes.reduces";

    private JobRunner() {
    }

    static Job create(Configuration conf, String name, Path input, Path output) throws Exception {
        CsvHeader.store(conf, input);
        Job job = Job.getInstance(conf, name);
        job.setJarByClass(JobRunner.class);
        job.setNumReduceTasks(conf.getInt(REDUCES_KEY, 6));
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        return job;
    }

    static boolean combineEnabled(Configuration conf) {
        return conf.getBoolean(COMBINE_KEY, true);
    }
}
