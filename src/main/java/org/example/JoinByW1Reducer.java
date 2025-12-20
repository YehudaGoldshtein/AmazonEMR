package org.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Reducer for joining bigrams with c1 (count of w1).
 *
 * Due to secondary sort, the unigram record (tag=0) comes BEFORE bigram records (tag=1).
 * This allows streaming without storing bigrams in memory.
 *
 * Input key: JoinKey(decade, word, tag)
 * Input values: "U\t{count}" or "B\t{w2}\t{c12}"
 *
 * Output: decade \t w1 \t w2 \t c12 \t c1
 */
public class JoinByW1Reducer extends Reducer<JoinKey, Text, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    protected void reduce(JoinKey key, Iterable<Text> values, Context ctx)
            throws IOException, InterruptedException {

        long c1 = 0;
        boolean foundUnigram = false;
        int decade = key.getDecade();
        String w1 = key.getWord();

        for (Text val : values) {
            String[] parts = val.toString().split("\t");

            if ("U".equals(parts[0])) {
                // Unigram record - should come first due to secondary sort
                c1 = Long.parseLong(parts[1]);
                foundUnigram = true;
            } else if ("B".equals(parts[0]) && foundUnigram) {
                // Bigram record - output enriched with c1
                String w2 = parts[1];
                String c12 = parts[2];

                // Output: decade, w1, w2, c12, c1
                outKey.set(decade + "\t" + w1 + "\t" + w2 + "\t" + c12);
                outVal.set(String.valueOf(c1));
                ctx.write(outKey, outVal);
            }
            // If we see a bigram before unigram, skip it (shouldn't happen with secondary sort)
        }
    }
}
