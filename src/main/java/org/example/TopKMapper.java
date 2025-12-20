package org.example;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper for Top-K selection.
 *
 * Input (from LLR output): decade \t LLR \t w1 \t w2
 *
 * Output key: TopKKey(decade, LLR)
 * Output value: w1 \t w2 \t LLR
 */
public class TopKMapper extends Mapper<LongWritable, Text, TopKKey, Text> {

    private final TopKKey outKey = new TopKKey();
    private final Text outVal = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context ctx)
            throws IOException, InterruptedException {

        String[] parts = value.toString().split("\t");

        if (parts.length >= 4) {
            int decade = Integer.parseInt(parts[0]);
            double llr = Double.parseDouble(parts[1]);
            String w1 = parts[2];
            String w2 = parts[3];

            outKey.set(decade, llr);
            outVal.set(w1 + "\t" + w2 + "\t" + String.format("%.6f", llr));
            ctx.write(outKey, outVal);
        }
    }
}
