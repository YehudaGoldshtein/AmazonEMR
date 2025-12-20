package org.example;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

/**
 * Groups by (decade, word) only, ignoring the tag.
 * This groups unigram and bigram records together for the same (decade, word).
 */
public class JoinGroupingComparator extends WritableComparator {

    protected JoinGroupingComparator() {
        super(JoinKey.class, true);
    }

    @Override
    public int compare(WritableComparable a, WritableComparable b) {
        JoinKey key1 = (JoinKey) a;
        JoinKey key2 = (JoinKey) b;

        // Compare by decade first
        int cmp = Integer.compare(key1.getDecade(), key2.getDecade());
        if (cmp != 0) return cmp;

        // Then by word only (ignore tag for grouping)
        return key1.getWord().compareTo(key2.getWord());
    }
}
