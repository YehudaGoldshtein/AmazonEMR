package org.example;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper for joining enriched bigrams (with c1) with c2.
 *
 * Input (from unigram output): decade \t word \t count
 * Input (from JoinByW1 output): decade \t w1 \t w2 \t c12 \t c1
 *
 * Output key: JoinKey(decade, w2, tag)
 * Output value:
 *   - For unigram: "U\t{count}"
 *   - For bigram: "B\t{w1}\t{c12}\t{c1}"
 */
public class JoinByW2Mapper extends Mapper<LongWritable, Text, JoinKey, Text> {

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

            outKey.set(decade, word, 0); // tag=0 for unigram
            outVal.set("U\t" + count);
            ctx.write(outKey, outVal);

        } else if (parts.length == 5) {
            // Enriched bigram: decade, w1, w2, c12, c1
            int decade = Integer.parseInt(parts[0]);
            String w1 = parts[1];
            String w2 = parts[2];
            String c12 = parts[3];
            String c1 = parts[4];

            outKey.set(decade, w2, 1); // tag=1 for bigram, key by w2
            outVal.set("B\t" + w1 + "\t" + c12 + "\t" + c1);
            ctx.write(outKey, outVal);
        }
    }
}
