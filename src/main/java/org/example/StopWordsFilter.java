package org.example;

import org.apache.hadoop.conf.Configuration;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

public class StopWordsFilter {
    private final Set<String> stopWords = new HashSet<>();

    public void setup(Configuration conf) throws IOException {
        String language = conf.get("language", "en");
        String resourceName = "stopwords-" + language + ".txt";

        try (InputStream is = getClass().getClassLoader().getResourceAsStream(resourceName)) {
            if (is == null) {
                throw new IOException("Stop words file not found: " + resourceName);
            }
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(is, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    line = line.trim();
                    if (!line.isEmpty() && !line.startsWith("#")) {
                        stopWords.add(line.toLowerCase());
                    }
                }
            }
        }
    }

    public boolean isStopWord(String word) {
        return stopWords.contains(word.toLowerCase());
    }

    public boolean containsStopWord(String w1, String w2) {
        return isStopWord(w1) || isStopWord(w2);
    }
}
