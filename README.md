# Collocation Extraction using Amazon EMR

## Team Members
- Name: ________ | ID: ________ | Username: ________
- Name: ________ | ID: ________ | Username: ________

## Project Overview
This project extracts the top-100 collocations per decade from Google N-grams datasets (English and Hebrew) using log-likelihood ratio (LLR) calculated via Amazon Elastic MapReduce.

## How to Run

### Local Mode (Development/Testing)
```bash
mvn clean package
java -jar target/AmazonEMR-1.0-SNAPSHOT.jar local \
    <unigram-input> <bigram-input> \
    <unigram-output> <bigram-output> \
    [threshold]
```

### EMR Mode (Production)
```bash
java -jar target/AmazonEMR-1.0-SNAPSHOT.jar emr <input-path> <output-path>
```

## Input Datasets

### Full Datasets (Production)
- **English Bigrams**: `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/2gram/data`
- **English Unigrams**: `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/1gram/data`
- **Hebrew Bigrams**: `s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/2gram/data`
- **Hebrew Unigrams**: `s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/1gram/data`

### Smaller Dataset for Testing (Recommended by Meni)
Use the British English dataset - it's smaller and good for testing:
- **English GB Bigrams**: `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/2gram/data`
- **English GB Unigrams**: `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/1gram/data`

## Output
Link to S3 output directory: `s3://your-bucket/output/` (TODO: update after running)

## Implementation Notes

### MapReduce Pipeline
See [PLAN.md](PLAN.md) for detailed pipeline design.

### Log-Likelihood Ratio Formula
```
LLR = 2 * [ L(c12, c1, p) + L(c2 - c12, N - c1, p)
          - L(c12, c1, p1) - L(c2 - c12, N - c1, p2) ]

where:
  L(k, n, x) = k * log(x) + (n - k) * log(1 - x)
  p  = c2 / N
  p1 = c12 / c1
  p2 = (c2 - c12) / (N - c1)
```

### Stop Words
Stop words are filtered to improve collocation quality. Lists located in:
- `src/main/resources/stopwords-en.txt`
- `src/main/resources/stopwords-he.txt`

## Statistics Report
| Metric | Without Local Aggregation | With Local Aggregation |
|--------|---------------------------|------------------------|
| Key-Value pairs (Mapper → Reducer) | TODO | TODO |
| Total size | TODO | TODO |

## Analysis

### Good Examples (True Collocations)

#### English
1. TODO
2. TODO
3. TODO
4. TODO
5. TODO

#### Hebrew
1. TODO
2. TODO
3. TODO
4. TODO
5. TODO

### Bad Examples (False Positives)

#### English
1. TODO - Reason:
2. TODO - Reason:
3. TODO - Reason:
4. TODO - Reason:
5. TODO - Reason:

#### Hebrew
1. TODO - Reason:
2. TODO - Reason:
3. TODO - Reason:
4. TODO - Reason:
5. TODO - Reason:

## Why Wrong Collocations Were Extracted
(Manual analysis to be completed after running)

1. **High-frequency word pairs**: ...
2. **Domain-specific terms**: ...
3. **Stop word edge cases**: ...
