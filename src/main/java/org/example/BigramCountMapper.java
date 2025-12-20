package org.example;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class BigramCountMapper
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
        // Expected: "w1 w2"<TAB>year<TAB>match_count<TAB>...

        if (parts.length < 3) {
            return;
        }

        String ngram = parts[0];
        String yearStr = parts[1];
        String countStr = parts[2];

        String[] words = ngram.split(" ");
        if (words.length != 2) {
            return;
        }
        String w1 = words[0].trim();
        String w2 = words[1].trim();

        // Skip if either word is empty
        if (w1.isEmpty() || w2.isEmpty()) {
            return;
        }

        // Skip if either word is a stop word
        if (stopWordsFilter.containsStopWord(w1, w2)) {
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

        outKey.set(decade + "\t" + w1 + "\t" + w2);
        outVal.set(count);
        context.write(outKey, outVal);
    }
}
