package org.example;

import org.apache.hadoop.io.WritableComparable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Composite key for joining with N (total word count per decade).
 * Format: (decade, tag)
 * where tag = 0 for N record (comes first), 1 for bigram
 */
public class DecadeKey implements WritableComparable<DecadeKey> {
    private int decade;
    private int tag; // 0 = N record, 1 = bigram

    public DecadeKey() {
        this.decade = 0;
        this.tag = 0;
    }

    public DecadeKey(int decade, int tag) {
        this.decade = decade;
        this.tag = tag;
    }

    public void set(int decade, int tag) {
        this.decade = decade;
        this.tag = tag;
    }

    public int getDecade() {
        return decade;
    }

    public int getTag() {
        return tag;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(decade);
        out.writeInt(tag);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        decade = in.readInt();
        tag = in.readInt();
    }

    @Override
    public int compareTo(DecadeKey other) {
        int cmp = Integer.compare(this.decade, other.decade);
        if (cmp != 0) return cmp;
        return Integer.compare(this.tag, other.tag);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DecadeKey decadeKey = (DecadeKey) o;
        return decade == decadeKey.decade && tag == decadeKey.tag;
    }

    @Override
    public int hashCode() {
        return 31 * decade + tag;
    }

    @Override
    public String toString() {
        return decade + "\t" + tag;
    }
}
