package org.example;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper for joining bigrams with unigram counts (c1).
 *
 * Input (from unigram output): decade \t word \t count
 * Input (from bigram output): decade \t w1 \t w2 \t c12
 *
 * Output key: JoinKey(decade, w1, tag) where tag=0 for unigram, tag=1 for bigram
 * Output value:
 *   - For unigram: "U\t{count}"
 *   - For bigram: "B\t{w2}\t{c12}"
 */
public class JoinByW1Mapper extends Mapper<LongWritable, Text, JoinKey, Text> {

    private final JoinKey outKey = new JoinKey();
    private final Text outVal = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context ctx)
            throws IOException, InterruptedException {

        String[] parts = value.toString().split("\t");

        if (parts.length == 3) {
            // Unigram record: decade, word, count
            int decade = Integer.parseInt(parts[0]);
            String word = parts[1];
            String count = parts[2];

            // Skip the special N marker "*"
            if ("*".equals(word)) {
                return;
            }

            outKey.set(decade, word, 0); // tag=0 for unigram (comes first)
            outVal.set("U\t" + count);
            ctx.write(outKey, outVal);

        } else if (parts.length == 4) {
            // Bigram record: decade, w1, w2, c12
            int decade = Integer.parseInt(parts[0]);
            String w1 = parts[1];
            String w2 = parts[2];
            String c12 = parts[3];

            outKey.set(decade, w1, 1); // tag=1 for bigram
            outVal.set("B\t" + w2 + "\t" + c12);
            ctx.write(outKey, outVal);
        }
    }
}
