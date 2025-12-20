# MapReduce Pipeline Design for Collocation Extraction

## Overview
We need to calculate log-likelihood ratio (LLR) for all bigrams and extract top-100 per decade.

**Required values for each bigram (decade, w1, w2):**
- `c12` = count of bigram (w1, w2) in decade
- `c1`  = count of w1 in decade
- `c2`  = count of w2 in decade
- `N`   = total word count in decade

## Memory Constraint Challenge
We CANNOT store:
- All word pairs of any decade in memory
- All pairs for a given word in memory
- All unigram counts in memory

**Solution**: Use multiple MapReduce jobs with careful key design to join data.

---

## Pipeline Design (5-6 MapReduce Jobs)

### Job 1: Count Unigrams Per Decade + Calculate N
**Input**: Unigram files (SequenceFile format)
**Output**: `decade \t word \t count` AND `decade \t * \t N`

**Mapper** (`UnigramCountMapper` - needs modification):
- Parse: `word<TAB>year<TAB>count<TAB>...`
- Filter stop words
- Emit: `(decade, word) → count`
- Also emit: `(decade, "*") → count` (for N calculation)

**Combiner + Reducer** (`SumReducer`):
- Sum counts per key
- Output: `decade \t word \t count`

**Status**: ✅ Partially done (need to add N calculation and stop word filtering)

---

### Job 2: Count Bigrams Per Decade
**Input**: Bigram files (SequenceFile format)
**Output**: `decade \t w1 \t w2 \t c12`

**Mapper** (`BigramCountMapper` - needs modification):
- Parse: `w1 w2<TAB>year<TAB>count<TAB>...`
- Filter if w1 OR w2 is a stop word
- Emit: `(decade, w1, w2) → count`

**Combiner + Reducer** (`SumReducer`):
- Sum counts

**Status**: ✅ Partially done (need stop word filtering)

---

### Job 3: Join Bigrams with c1 (count of w1)
**Input**: Output of Job 1 (unigrams) + Output of Job 2 (bigrams)
**Output**: `decade \t w1 \t w2 \t c12 \t c1`

**Key insight**: Use secondary sort. Key on `(decade, w1)` with unigram records ordered BEFORE bigram records.

**Mapper** (`JoinByW1Mapper`):
- Unigram record `decade, w, count` → emit `(decade, w) → ("U", count)`
- Bigram record `decade, w1, w2, c12` → emit `(decade, w1) → ("B", w2, c12)`

**Partitioner**: Partition by `(decade, w1)` only
**Sort Comparator**: Sort by `(decade, w1, tag)` where U < B
**Grouping Comparator**: Group by `(decade, w1)`

**Reducer** (`JoinByW1Reducer`):
- First value is always the unigram count (c1)
- Subsequent values are bigrams to enrich
- Output: `decade \t w1 \t w2 \t c12 \t c1`

**Status**: ⚠️ Started but has memory issue (storing bigrams in ArrayList)

**FIX NEEDED**: Use secondary sort so unigram comes first, then stream bigrams.

---

### Job 4: Join with c2 (count of w2)
**Input**: Output of Job 3 + Output of Job 1 (unigrams again)
**Output**: `decade \t w1 \t w2 \t c12 \t c1 \t c2`

**Mapper** (`JoinByW2Mapper`):
- Unigram record `decade, w, count` → emit `(decade, w) → ("U", count)`
- Enriched bigram `decade, w1, w2, c12, c1` → emit `(decade, w2) → ("B", w1, c12, c1)`

**Same secondary sort strategy as Job 3**

**Reducer** (`JoinByW2Reducer`):
- Get c2 from first record
- Enrich bigrams with c2
- Output: `decade \t w1 \t w2 \t c12 \t c1 \t c2`

**Status**: ❌ Not implemented

---

### Job 5: Join with N + Calculate LLR
**Input**: Output of Job 4 + N records from Job 1 (decade, *, N)
**Output**: `decade \t w1 \t w2 \t LLR`

**Mapper** (`LLRCalculationMapper`):
- N record: emit `(decade) → ("N", N_value)`
- Bigram record: emit `(decade) → ("B", w1, w2, c12, c1, c2)`

**Reducer** (`LLRCalculationReducer`):
- First get N
- For each bigram, calculate LLR using formula
- Output: `decade \t LLR \t w1 \t w2` (LLR for sorting)

**Status**: ❌ Not implemented

---

### Job 6: Top-100 Per Decade
**Input**: Output of Job 5
**Output**: Top 100 collocations per decade, sorted by LLR descending

**Mapper**: Identity (or emit `(decade, -LLR) → (w1, w2, LLR)`)

**Partitioner**: By decade only

**Reducer** (`TopKReducer`):
- Keep only first 100 records per decade (already sorted)
- Output: `decade \t rank \t w1 \t w2 \t LLR`

**Status**: ❌ Not implemented

---

## Alternative Approach: Reduce Job Count

### Optimized Pipeline (4 Jobs)

**Job 1**: Count unigrams (with N) + Count bigrams (two separate outputs)

**Job 2**: Single join step using composite key
- Key: `(decade, word, type, w2?)`
- Can join both c1 and c2 in sequence with careful design

**Job 3**: Calculate LLR (need N distributed via DistributedCache or config)

**Job 4**: Top-100 per decade

---

## Files to Create/Modify

### New Files Needed:
1. `StopWordsFilter.java` - Utility to load and check stop words
2. `JoinByW2Mapper.java` - Join enriched bigrams with c2
3. `JoinByW2Reducer.java` - Produce records with c12, c1, c2
4. `LLRMapper.java` - Prepare for LLR calculation
5. `LLRReducer.java` - Calculate LLR values
6. `TopKMapper.java` - Prepare for top-K selection
7. `TopKReducer.java` - Select top 100 per decade
8. `DecadePartitioner.java` - Partition by decade
9. `CompositeKeyWritable.java` - Custom key for secondary sort (optional)

### Modify Existing:
1. `UnigramCountMapper.java` - Add stop word filter + N counting
2. `BigramCountMapper.java` - Add stop word filter
3. `JoinByW1Reducer.java` - Fix memory issue with secondary sort
4. `CollocationExtraction.java` - Chain all jobs properly

---

## Stop Words Strategy

```java
public class StopWordsFilter {
    private Set<String> stopWords = new HashSet<>();

    public void setup(Context context) {
        // Load from distributed cache or resources
        String lang = context.getConfiguration().get("language", "en");
        // Load appropriate stop words file
    }

    public boolean isStopWord(String word) {
        return stopWords.contains(word.toLowerCase());
    }
}
```

---

## LLR Calculation

```java
public static double calculateLLR(long c12, long c1, long c2, long N) {
    double p = (double) c2 / N;
    double p1 = (double) c12 / c1;
    double p2 = (double) (c2 - c12) / (N - c1);

    // Handle edge cases (p1=0, p2=0, p1=1, p2=1)

    double llr = 2 * (
        logL(c12, c1, p) + logL(c2 - c12, N - c1, p)
        - logL(c12, c1, p1) - logL(c2 - c12, N - c1, p2)
    );

    return llr;
}

private static double logL(long k, long n, double p) {
    if (p == 0 || p == 1) return 0;
    double result = 0;
    if (k > 0) result += k * Math.log(p);
    if (n - k > 0) result += (n - k) * Math.log(1 - p);
    return result;
}
```

---

## Testing Strategy

1. **Create small test data** - A few unigrams/bigrams in the expected format
2. **Test each job independently** - Verify input/output formats
3. **Run locally first** - Use local Hadoop mode
4. **Then test on small S3 subset** - Before full dataset

---

## Key-Value Pair Statistics

To measure mapper → reducer pairs:
- Check Hadoop job counters in logs
- Look for `Map output records` and `Reduce input records`
- Compare runs with/without combiner (local aggregation)
