package org.example;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

/**
 * Groups by decade only for Top-K selection.
 */
public class TopKGroupingComparator extends WritableComparator {

    protected TopKGroupingComparator() {
        super(TopKKey.class, true);
    }

    @Override
    public int compare(WritableComparable a, WritableComparable b) {
        TopKKey key1 = (TopKKey) a;
        TopKKey key2 = (TopKKey) b;
        return Integer.compare(key1.getDecade(), key2.getDecade());
    }
}
