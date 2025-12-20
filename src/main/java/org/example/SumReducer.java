package org.example;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class SumReducer
        extends Reducer<Text, LongWritable, Text, LongWritable> {

    private final LongWritable outVal = new LongWritable();

    @Override
    protected void reduce(Text key,
                          Iterable<LongWritable> values,
                          Context context)
            throws IOException, InterruptedException {

        long sum = 0;
        for (LongWritable v : values) {
            sum += v.get();
        }
        outVal.set(sum);
        context.write(key, outVal);
    }
}
