package az.riskbytes.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Writable;

/** Counts rather than a rate, because rates cannot be combined but counts can. */
public class DefaultCounts implements Writable {

    private long applications;
    private long defaults;

    void set(long applications, long defaults) {
        this.applications = applications;
        this.defaults = defaults;
    }

    void add(DefaultCounts other) {
        applications += other.applications;
        defaults += other.defaults;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(applications);
        out.writeLong(defaults);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        set(in.readLong(), in.readLong());
    }

    @Override
    public String toString() {
        return applications + "\t" + defaults;
    }
}
