package org.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Partitions by decade only, ignoring the tag.
 */
public class DecadePartitioner extends Partitioner<DecadeKey, Text> {

    @Override
    public int getPartition(DecadeKey key, Text value, int numPartitions) {
        return (key.getDecade() & Integer.MAX_VALUE) % numPartitions;
    }
}
