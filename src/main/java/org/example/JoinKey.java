package org.example;

import org.apache.hadoop.io.WritableComparable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Composite key for secondary sort in join operations.
 * Format: (decade, word, tag)
 * where tag = 0 for unigram (comes first), 1 for bigram
 */
public class JoinKey implements WritableComparable<JoinKey> {
    private int decade;
    private String word;
    private int tag; // 0 = unigram, 1 = bigram

    public JoinKey() {
        this.decade = 0;
        this.word = "";
        this.tag = 0;
    }

    public JoinKey(int decade, String word, int tag) {
        this.decade = decade;
        this.word = word;
        this.tag = tag;
    }

    public void set(int decade, String word, int tag) {
        this.decade = decade;
        this.word = word;
        this.tag = tag;
    }

    public int getDecade() {
        return decade;
    }

    public String getWord() {
        return word;
    }

    public int getTag() {
        return tag;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(decade);
        out.writeUTF(word);
        out.writeInt(tag);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        decade = in.readInt();
        word = in.readUTF();
        tag = in.readInt();
    }

    @Override
    public int compareTo(JoinKey other) {
        // Compare by decade first
        int cmp = Integer.compare(this.decade, other.decade);
        if (cmp != 0) return cmp;

        // Then by word
        cmp = this.word.compareTo(other.word);
        if (cmp != 0) return cmp;

        // Then by tag (unigram=0 before bigram=1)
        return Integer.compare(this.tag, other.tag);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        JoinKey joinKey = (JoinKey) o;
        return decade == joinKey.decade &&
               tag == joinKey.tag &&
               word.equals(joinKey.word);
    }

    @Override
    public int hashCode() {
        int result = decade;
        result = 31 * result + word.hashCode();
        result = 31 * result + tag;
        return result;
    }

    @Override
    public String toString() {
        return decade + "\t" + word + "\t" + tag;
    }
}
