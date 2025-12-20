package org.example;

import org.apache.hadoop.io.WritableComparable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Composite key for Top-K selection.
 * Sort by decade ASC, then by LLR DESC (for descending order).
 */
public class TopKKey implements WritableComparable<TopKKey> {
    private int decade;
    private double llr;

    public TopKKey() {
        this.decade = 0;
        this.llr = 0;
    }

    public TopKKey(int decade, double llr) {
        this.decade = decade;
        this.llr = llr;
    }

    public void set(int decade, double llr) {
        this.decade = decade;
        this.llr = llr;
    }

    public int getDecade() {
        return decade;
    }

    public double getLlr() {
        return llr;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(decade);
        out.writeDouble(llr);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        decade = in.readInt();
        llr = in.readDouble();
    }

    @Override
    public int compareTo(TopKKey other) {
        // First by decade ASC
        int cmp = Integer.compare(this.decade, other.decade);
        if (cmp != 0) return cmp;

        // Then by LLR DESC (higher LLR first)
        return Double.compare(other.llr, this.llr);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        TopKKey topKKey = (TopKKey) o;
        return decade == topKKey.decade && Double.compare(topKKey.llr, llr) == 0;
    }

    @Override
    public int hashCode() {
        int result = decade;
        long temp = Double.doubleToLongBits(llr);
        result = 31 * result + (int) (temp ^ (temp >>> 32));
        return result;
    }

    @Override
    public String toString() {
        return decade + "\t" + llr;
    }
}
