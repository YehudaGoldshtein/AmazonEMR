package org.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Reducer that calculates Log-Likelihood Ratio for each bigram.
 *
 * Due to secondary sort, N record (tag=0) comes BEFORE bigram records (tag=1).
 *
 * Input key: DecadeKey(decade, tag)
 * Input values: "N\t{total}" or "B\t{w1}\t{w2}\t{c12}\t{c1}\t{c2}"
 *
 * Output: decade \t LLR \t w1 \t w2 (LLR in key for sorting)
 */
public class LLRReducer extends Reducer<DecadeKey, Text, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    protected void reduce(DecadeKey key, Iterable<Text> values, Context ctx)
            throws IOException, InterruptedException {

        long N = 0;
        boolean foundN = false;
        int decade = key.getDecade();

        for (Text val : values) {
            String[] parts = val.toString().split("\t");

            if ("N".equals(parts[0])) {
                // N record - should come first due to secondary sort
                N = Long.parseLong(parts[1]);
                foundN = true;
            } else if ("B".equals(parts[0]) && foundN) {
                // Bigram record - calculate LLR
                String w1 = parts[1];
                String w2 = parts[2];
                long c12 = Long.parseLong(parts[3]);
                long c1 = Long.parseLong(parts[4]);
                long c2 = Long.parseLong(parts[5]);

                double llr = calculateLLR(c12, c1, c2, N);

                // Skip invalid LLR values
                if (Double.isNaN(llr) || Double.isInfinite(llr) || llr <= 0) {
                    continue;
                }

                // Output: decade, LLR, w1, w2
                // Format LLR with high precision for proper sorting
                outKey.set(String.format("%d\t%.10f", decade, llr));
                outVal.set(w1 + "\t" + w2);
                ctx.write(outKey, outVal);
            }
        }
    }

    /**
     * Calculate Log-Likelihood Ratio.
     *
     * LLR = 2 * [ L(c12, c1, p) + L(c2 - c12, N - c1, p)
     *           - L(c12, c1, p1) - L(c2 - c12, N - c1, p2) ]
     *
     * where:
     *   p  = c2 / N
     *   p1 = c12 / c1
     *   p2 = (c2 - c12) / (N - c1)
     *   L(k, n, x) = k * log(x) + (n - k) * log(1 - x)
     */
    private double calculateLLR(long c12, long c1, long c2, long N) {
        // Handle edge cases
        if (c1 <= 0 || c2 <= 0 || N <= 0 || c12 <= 0) {
            return 0;
        }
        if (c12 > c1 || c12 > c2 || c1 > N || c2 > N) {
            return 0;
        }

        double p = (double) c2 / N;
        double p1 = (double) c12 / c1;
        double p2 = (c2 - c12) > 0 && (N - c1) > 0 ? (double) (c2 - c12) / (N - c1) : 0;

        // Handle edge cases for probabilities
        if (p <= 0 || p >= 1) return 0;
        if (p1 <= 0 || p1 > 1) return 0;
        if (p2 < 0 || p2 > 1) return 0;

        // L(H0) = log-likelihood under null hypothesis (independence)
        double lH0_1 = logL(c12, c1, p);
        double lH0_2 = logL(c2 - c12, N - c1, p);

        // L(H1) = log-likelihood under alternative hypothesis (dependence)
        double lH1_1 = logL(c12, c1, p1);
        double lH1_2 = logL(c2 - c12, N - c1, p2);

        // LLR = 2 * [L(H1) - L(H0)] - higher is more significant collocation
        double llr = 2 * ((lH1_1 + lH1_2) - (lH0_1 + lH0_2));

        return llr;
    }

    /**
     * L(k, n, x) = k * log(x) + (n - k) * log(1 - x)
     * Handles edge cases where k=0, k=n, x=0, or x=1
     */
    private double logL(long k, long n, double x) {
        if (n <= 0) return 0;
        if (x <= 0 || x >= 1) return 0;

        double result = 0;
        if (k > 0) {
            result += k * Math.log(x);
        }
        if (n - k > 0) {
            result += (n - k) * Math.log(1 - x);
        }
        return result;
    }
}
