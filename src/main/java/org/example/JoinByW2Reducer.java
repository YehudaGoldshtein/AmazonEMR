package org.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Reducer for joining bigrams with c2 (count of w2).
 *
 * Due to secondary sort, the unigram record (tag=0) comes BEFORE bigram records (tag=1).
 *
 * Input key: JoinKey(decade, w2, tag)
 * Input values: "U\t{count}" or "B\t{w1}\t{c12}\t{c1}"
 *
 * Output: decade \t w1 \t w2 \t c12 \t c1 \t c2
 */
public class JoinByW2Reducer extends Reducer<JoinKey, Text, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    protected void reduce(JoinKey key, Iterable<Text> values, Context ctx)
            throws IOException, InterruptedException {

        long c2 = 0;
        boolean foundUnigram = false;
        int decade = key.getDecade();
        String w2 = key.getWord();

        for (Text val : values) {
            String[] parts = val.toString().split("\t");

            if ("U".equals(parts[0])) {
                // Unigram record - should come first due to secondary sort
                c2 = Long.parseLong(parts[1]);
                foundUnigram = true;
            } else if ("B".equals(parts[0]) && foundUnigram) {
                // Bigram record - output enriched with c2
                String w1 = parts[1];
                String c12 = parts[2];
                String c1 = parts[3];

                // Output: decade, w1, w2, c12, c1, c2
                outKey.set(decade + "\t" + w1 + "\t" + w2 + "\t" + c12 + "\t" + c1);
                outVal.set(String.valueOf(c2));
                ctx.write(outKey, outVal);
            }
        }
    }
}
