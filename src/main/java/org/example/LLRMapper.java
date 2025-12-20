package org.example;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper for joining enriched bigrams with N (total word count per decade).
 *
 * Input (from unigram output - N records): decade \t * \t N
 * Input (from JoinByW2 output): decade \t w1 \t w2 \t c12 \t c1 \t c2
 *
 * Output key: DecadeKey(decade, tag)
 * Output value:
 *   - For N: "N\t{total}"
 *   - For bigram: "B\t{w1}\t{w2}\t{c12}\t{c1}\t{c2}"
 */
public class LLRMapper extends Mapper<LongWritable, Text, DecadeKey, Text> {

    private final DecadeKey outKey = new DecadeKey();
    private final Text outVal = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context ctx)
            throws IOException, InterruptedException {

        String[] parts = value.toString().split("\t");

        if (parts.length == 3 && "*".equals(parts[1])) {
            // N record: decade, *, N
            int decade = Integer.parseInt(parts[0]);
            String n = parts[2];

            outKey.set(decade, 0); // tag=0 for N (comes first)
            outVal.set("N\t" + n);
            ctx.write(outKey, outVal);

        } else if (parts.length == 6) {
            // Enriched bigram: decade, w1, w2, c12, c1, c2
            int decade = Integer.parseInt(parts[0]);
            String w1 = parts[1];
            String w2 = parts[2];
            String c12 = parts[3];
            String c1 = parts[4];
            String c2 = parts[5];

            outKey.set(decade, 1); // tag=1 for bigram
            outVal.set("B\t" + w1 + "\t" + w2 + "\t" + c12 + "\t" + c1 + "\t" + c2);
            ctx.write(outKey, outVal);
        }
    }
}
