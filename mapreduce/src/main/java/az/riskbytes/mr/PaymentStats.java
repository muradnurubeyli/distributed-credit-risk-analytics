package az.riskbytes.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Writable;

/** Money is kept in cents so every engine produces exactly the same totals. */
public class PaymentStats implements Writable {

    private long payments;
    private long latePayments;
    private long daysLate;
    private long paidCents;

    void clear() {
        payments = latePayments = daysLate = paidCents = 0;
    }

    /** Takes the raw CSV values; empty strings mean the value is unknown. */
    void setRow(String dueDay, String paidDay, String amountPaid) {
        clear();
        payments = 1;
        if (!dueDay.isEmpty() && !paidDay.isEmpty()) {
            long delay = (long) (Double.parseDouble(paidDay) - Double.parseDouble(dueDay));
            if (delay > 0) {
                latePayments = 1;
                daysLate = delay;
            }
        }
        if (!amountPaid.isEmpty()) {
            paidCents = (long) Math.floor(Double.parseDouble(amountPaid) * 100 + 0.5);
        }
    }

    void add(PaymentStats other) {
        payments += other.payments;
        latePayments += other.latePayments;
        daysLate += other.daysLate;
        paidCents += other.paidCents;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(payments);
        out.writeLong(latePayments);
        out.writeLong(daysLate);
        out.writeLong(paidCents);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        payments = in.readLong();
        latePayments = in.readLong();
        daysLate = in.readLong();
        paidCents = in.readLong();
    }

    @Override
    public String toString() {
        return payments + "\t" + latePayments + "\t" + daysLate + "\t" + paidCents;
    }
}
