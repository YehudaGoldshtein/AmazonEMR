package org.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Partitions by decade only for Top-K selection.
 */
public class TopKPartitioner extends Partitioner<TopKKey, Text> {

    @Override
    public int getPartition(TopKKey key, Text value, int numPartitions) {
        return (key.getDecade() & Integer.MAX_VALUE) % numPartitions;
    }
}
