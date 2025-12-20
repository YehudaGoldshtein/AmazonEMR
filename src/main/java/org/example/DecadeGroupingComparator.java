package org.example;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

/**
 * Groups by decade only, ignoring the tag.
 */
public class DecadeGroupingComparator extends WritableComparator {

    protected DecadeGroupingComparator() {
        super(DecadeKey.class, true);
    }

    @Override
    public int compare(WritableComparable a, WritableComparable b) {
        DecadeKey key1 = (DecadeKey) a;
        DecadeKey key2 = (DecadeKey) b;
        return Integer.compare(key1.getDecade(), key2.getDecade());
    }
}
