# Development TODO Checklist

## Current Status Summary

| Component | Status | Notes |
|-----------|--------|-------|
| UnigramCountMapper | ⚠️ Partial | Needs stop words + N counting |
| BigramCountMapper | ⚠️ Partial | Needs stop words |
| SumReducer | ✅ Done | Works for both |
| JoinByW1Mapper | ⚠️ Partial | Works but reducer has memory issue |
| JoinByW1Reducer | ❌ Bug | Stores bigrams in memory - needs fix |
| JoinByW2Mapper | ❌ Missing | Not created |
| JoinByW2Reducer | ❌ Missing | Not created |
| LLR Calculation | ❌ Missing | Not created |
| Top-100 Selection | ❌ Missing | Not created |
| EMR Job Chaining | ❌ Missing | Need to wire all jobs |
| StopWordsFilter | ✅ Done | Utility created |

---

## Phase 1: Fix Existing Code

### [ ] 1.1 Update UnigramCountMapper
- [ ] Add StopWordsFilter
- [ ] Filter stop words before emitting
- [ ] Emit additional `(decade, "*") → count` for N calculation
- [ ] Add configuration for language

### [ ] 1.2 Update BigramCountMapper
- [ ] Add StopWordsFilter
- [ ] Skip bigrams where w1 OR w2 is stop word
- [ ] Add configuration for language

### [ ] 1.3 Fix JoinByW1Reducer Memory Issue
**Problem**: Currently stores all bigrams in ArrayList before outputting

**Solution Options**:
1. **Secondary Sort** (recommended): Ensure unigram record comes first
   - Create custom WritableComparable key
   - Custom partitioner and comparators
   - Stream bigrams without storing

2. **Two-pass approach**: Less elegant but simpler
   - First pass: just join
   - Use Hadoop counters or side files

---

## Phase 2: Implement Missing Jobs

### [ ] 2.1 Create JoinByW2Mapper.java
```java
// Input: unigram records + enriched bigram records (with c1)
// Key by (decade, w2) to join with c2
// Tag: "U" for unigrams, "B" for bigrams
```

### [ ] 2.2 Create JoinByW2Reducer.java
```java
// Same pattern as JoinByW1
// Output: decade, w1, w2, c12, c1, c2
```

### [ ] 2.3 Create LLRMapper.java
```java
// Input: enriched bigrams + N records
// Key by decade to join N with all bigrams in that decade
```

### [ ] 2.4 Create LLRReducer.java
```java
// First get N, then calculate LLR for each bigram
// Output: decade, w1, w2, LLR
```

### [ ] 2.5 Create TopKMapper.java
```java
// Emit with key (decade, -LLR) for descending sort
// Or use InverseMapper pattern
```

### [ ] 2.6 Create TopKReducer.java
```java
// Keep counter per decade, emit only first 100
```

---

## Phase 3: Secondary Sort Infrastructure

### [ ] 3.1 Create CompositeKey.java (WritableComparable)
```java
// Fields: decade, word, tag (U=0, B=1)
// Natural sort: decade ASC, word ASC, tag ASC
```

### [ ] 3.2 Create DecadeWordPartitioner.java
```java
// Partition by (decade, word) only, ignoring tag
```

### [ ] 3.3 Create DecadeWordGroupingComparator.java
```java
// Group by (decade, word) only
```

---

## Phase 4: Wire Jobs in Main

### [ ] 4.1 Update CollocationExtraction.java
- [ ] Define all job configurations
- [ ] Chain jobs with proper input/output paths
- [ ] Handle intermediate directories
- [ ] Add cleanup of intermediate files (optional)

### [ ] 4.2 Create EMR Job Flow
- [ ] Update runEmrJob() with all steps
- [ ] Configure S3 paths
- [ ] Set up proper instance types

---

## Phase 5: Testing

### [ ] 5.1 Create Test Data
- [ ] Small unigram file (10-20 records)
- [ ] Small bigram file (10-20 records)
- [ ] Known expected output

### [ ] 5.2 Local Testing
- [ ] Test each job independently
- [ ] Verify intermediate outputs
- [ ] End-to-end local test

### [ ] 5.3 EMR Testing
- [ ] Test with small S3 subset first
- [ ] Verify output format
- [ ] Check logs for statistics

---

## Phase 6: Statistics & Analysis

### [ ] 6.1 Collect Statistics
- [ ] Run WITHOUT combiner, record map output records
- [ ] Run WITH combiner, record map output records
- [ ] Calculate size reduction

### [ ] 6.2 Manual Analysis
- [ ] Identify 5 good English collocations
- [ ] Identify 5 good Hebrew collocations
- [ ] Identify 5 bad English examples + reasons
- [ ] Identify 5 bad Hebrew examples + reasons

---

## Quick Reference: N-gram File Format

```
# Unigram: word<TAB>year<TAB>match_count<TAB>volume_count
the    1990    1234567    5432

# Bigram: w1 w2<TAB>year<TAB>match_count<TAB>volume_count
crystal clear    1995    4567    234
```

---

## LLR Formula Quick Reference

```
LLR = 2 * [ L(c12, c1, p) + L(c2-c12, N-c1, p)
          - L(c12, c1, p1) - L(c2-c12, N-c1, p2) ]

where:
  p  = c2 / N
  p1 = c12 / c1
  p2 = (c2 - c12) / (N - c1)
  L(k, n, x) = k*log(x) + (n-k)*log(1-x)
```

Handle edge cases: when p1=0, p2=0, p1=1, p2=1, use limits.
