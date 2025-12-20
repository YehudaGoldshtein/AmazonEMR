package org.example;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class UnigramCountMapper
        extends Mapper<LongWritable, Text, Text, LongWritable> {

    private final Text outKey = new Text();
    private final LongWritable outVal = new LongWritable();
    private StopWordsFilter stopWordsFilter;

    @Override
    protected void setup(Context context) throws IOException {
        stopWordsFilter = new StopWordsFilter();
        stopWordsFilter.setup(context.getConfiguration());
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        String[] parts = line.split("\t");
        // Expected: ngram<TAB>year<TAB>match_count<TAB>...

        if (parts.length < 3) {
            return;
        }

        String word = parts[0].trim();
        String yearStr = parts[1];
        String countStr = parts[2];

        // Skip empty words
        if (word.isEmpty()) {
            return;
        }

        int year;
        long count;
        try {
            year = Integer.parseInt(yearStr);
            count = Long.parseLong(countStr);
        } catch (NumberFormatException e) {
            return;
        }

        int decade = (year / 10) * 10;

        // Always emit for N calculation (total word count per decade)
        // Use special marker "*" for N
        outKey.set(decade + "\t*");
        outVal.set(count);
        context.write(outKey, outVal);

        // Skip stop words for individual word counts
        if (stopWordsFilter.isStopWord(word)) {
            return;
        }

        // Emit word count
        outKey.set(decade + "\t" + word);
        outVal.set(count);
        context.write(outKey, outVal);
    }
}
