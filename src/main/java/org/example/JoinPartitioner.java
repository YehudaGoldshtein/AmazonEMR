package org.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Partitions by (decade, word) only, ignoring the tag.
 * This ensures all records for the same (decade, word) go to the same reducer.
 */
public class JoinPartitioner extends Partitioner<JoinKey, Text> {

    @Override
    public int getPartition(JoinKey key, Text value, int numPartitions) {
        // Hash by decade and word only (not tag)
        int hash = 17;
        hash = 31 * hash + key.getDecade();
        hash = 31 * hash + key.getWord().hashCode();
        return (hash & Integer.MAX_VALUE) % numPartitions;
    }
}
