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
 * Output format depends on configuration:
 * - "text": decade \t rank \t w1 \t w2 \t LLR
 * - "html": HTML table rows
 */
public class TopKReducer extends Reducer<TopKKey, Text, Text, Text> {

    private static final int DEFAULT_K = 100;
    private final Text outKey = new Text();
    private final Text outVal = new Text();

    private int k;
    private String outputFormat;
    private int lastDecade = -1;

    @Override
    protected void setup(Context context) {
        k = context.getConfiguration().getInt("topk", DEFAULT_K);
        outputFormat = context.getConfiguration().get("output.format", "text");
    }

    @Override
    protected void reduce(TopKKey key, Iterable<Text> values, Context ctx)
            throws IOException, InterruptedException {

        int decade = key.getDecade();
        int rank = 0;

        // For HTML: output table header when decade changes
        if ("html".equals(outputFormat) && decade != lastDecade) {
            if (lastDecade != -1) {
                // Close previous table
                outKey.set("");
                outVal.set("</table>\n<br/>\n");
                ctx.write(outKey, outVal);
            }
            // Start new table for this decade
            outKey.set("");
            outVal.set(String.format(
                "<h2>Decade: %d</h2>\n" +
                "<table border=\"1\" cellpadding=\"8\" cellspacing=\"0\" style=\"border-collapse: collapse;\">\n" +
                "<tr style=\"background-color: #4CAF50; color: white;\">\n" +
                "  <th>Rank</th>\n" +
                "  <th>Collocation</th>\n" +
                "  <th>LLR Score</th>\n" +
                "</tr>", decade));
            ctx.write(outKey, outVal);
            lastDecade = decade;
        }

        for (Text val : values) {
            rank++;
            if (rank > k) {
                break;
            }

            String[] parts = val.toString().split("\t");
            String w1 = parts[0];
            String w2 = parts[1];
            String llr = parts[2];

            if ("html".equals(outputFormat)) {
                // HTML table row
                String rowStyle = rank % 2 == 0 ? " style=\"background-color: #f2f2f2;\"" : "";
                outKey.set("");
                outVal.set(String.format(
                    "<tr%s>\n  <td>%d</td>\n  <td><b>%s %s</b></td>\n  <td>%.4f</td>\n</tr>",
                    rowStyle, rank, w1, w2, Double.parseDouble(llr)));
                ctx.write(outKey, outVal);
            } else {
                // Plain text format
                outKey.set(decade + "\t" + rank);
                outVal.set(w1 + "\t" + w2 + "\t" + llr);
                ctx.write(outKey, outVal);
            }
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // Close the last table if HTML format
        if ("html".equals(outputFormat) && lastDecade != -1) {
            outKey.set("");
            outVal.set("</table>");
            context.write(outKey, outVal);
        }
    }
}
