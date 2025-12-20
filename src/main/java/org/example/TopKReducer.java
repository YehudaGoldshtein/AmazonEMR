package org.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Reducer for Top-K selection.
 * Outputs only the first K (default 100) collocations per decade.
 *
 * Due to secondary sort, values come in descending LLR order.
 *
 * Input key: TopKKey(decade, LLR)
 * Input values: w1 \t w2 \t LLR
 *
 * Output: decade \t rank \t w1 \t w2 \t LLR
 */
public class TopKReducer extends Reducer<TopKKey, Text, Text, Text> {

    private static final int DEFAULT_K = 100;
    private final Text outKey = new Text();
    private final Text outVal = new Text();

    private int k;

    @Override
    protected void setup(Context context) {
        k = context.getConfiguration().getInt("topk", DEFAULT_K);
    }

    @Override
    protected void reduce(TopKKey key, Iterable<Text> values, Context ctx)
            throws IOException, InterruptedException {

        int decade = key.getDecade();
        int rank = 0;

        for (Text val : values) {
            rank++;
            if (rank > k) {
                break;
            }

            // Output: decade, rank
            outKey.set(decade + "\t" + rank);
            // Value: w1, w2, LLR
            outVal.set(val.toString());
            ctx.write(outKey, outVal);
        }
    }
}
