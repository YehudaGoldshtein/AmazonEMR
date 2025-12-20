# Collocation Extraction using Amazon EMR

## Team Members
- Name: ________ | ID: ________ | Username: ________
- Name: ________ | ID: ________ | Username: ________

## Project Overview
This project extracts the top-100 collocations per decade from Google N-grams datasets (English and Hebrew) using log-likelihood ratio (LLR) calculated via Amazon Elastic MapReduce.

---

## Quick Start

### Prerequisites
1. **Java 17+** installed
2. **Maven 3.6+** installed
3. **AWS Account** with EMR permissions
4. **AWS CLI** configured with credentials

### One-Time AWS Setup

#### 1. Configure AWS Credentials
```bash
aws configure
```
Enter your:
- AWS Access Key ID
- AWS Secret Access Key
- Default region: `us-east-1`
- Default output format: `json`

Or manually create `~/.aws/credentials`:
```ini
[default]
aws_access_key_id = YOUR_ACCESS_KEY
aws_secret_access_key = YOUR_SECRET_KEY
```

#### 2. Create S3 Bucket
```bash
aws s3 mb s3://YOUR-BUCKET-NAME --region us-east-1
```

#### 3. Create EMR Default Roles (first time only)
```bash
aws emr create-default-roles
```

---

## How to Run

### Build the Project
```bash
mvn clean package -DskipTests
```
This creates `target/AmazonEMR-1.0-SNAPSHOT.jar`

---

### Option 1: Run on EMR with Google N-grams (Production)

**English (British - smaller dataset):**
```bash
java -jar target/AmazonEMR-1.0-SNAPSHOT.jar emr YOUR-BUCKET-NAME en
```

**Hebrew:**
```bash
java -jar target/AmazonEMR-1.0-SNAPSHOT.jar emr YOUR-BUCKET-NAME he
```

This will:
1. Upload the JAR to `s3://YOUR-BUCKET-NAME/jars/`
2. Create an EMR cluster (3 x m5.xlarge instances)
3. Run the full 6-step MapReduce pipeline
4. Auto-terminate when complete
5. Save results to `s3://YOUR-BUCKET-NAME/output/`

**Monitor your job:**
- Console link is printed after launch
- Or visit: https://console.aws.amazon.com/emr/home?region=us-east-1

---

### Option 2: Run on EMR with Custom Input (Testing)

For testing with your own small files:
```bash
java -jar target/AmazonEMR-1.0-SNAPSHOT.jar emr YOUR-BUCKET-NAME \
    s3://YOUR-BUCKET-NAME/testdata/unigrams.txt \
    s3://YOUR-BUCKET-NAME/testdata/bigrams.txt \
    en
```

This automatically uploads test files from `testdata/` folder if they exist locally.

---

### Option 3: Run Locally (Development)

For local testing without EMR:
```bash
java -jar target/AmazonEMR-1.0-SNAPSHOT.jar local \
    testdata/unigrams.txt \
    testdata/bigrams.txt \
    testdata/output \
    en \
    html
```

**Parameters:**
- `testdata/unigrams.txt` - Path to 1-gram input file
- `testdata/bigrams.txt` - Path to 2-gram input file
- `testdata/output` - Output directory (auto-numbered if exists)
- `en` - Language (`en` or `he`)
- `html` - Output format (`text` or `html`)

**Note for Windows:** You may need to add `-Djava.library.path=...` pointing to Hadoop native libraries.

---

## Command Reference

| Mode | Command | Description |
|------|---------|-------------|
| Local | `local <1gram> <2gram> <output> [lang] [format]` | Run locally with text files |
| EMR | `emr <bucket> <language>` | Run on EMR with Google N-grams |
| EMR Custom | `emr <bucket> <1gram-s3> <2gram-s3> <language>` | Run on EMR with custom S3 paths |

---

## Input Datasets

### Google N-grams on S3 (Public)

| Dataset | 1-grams Path | 2-grams Path |
|---------|--------------|--------------|
| English (GB) - Recommended | `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/1gram/` | `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/2gram/` |
| English (US) - Large | `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/1gram/` | `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/2gram/` |
| Hebrew | `s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/1gram/` | `s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/2gram/` |

**Note:** The `eng-gb-all` (British English) dataset is smaller and recommended for testing.

### Input Format
- **1-grams:** `word \t year \t occurrences \t pages \t books`
- **2-grams:** `word1 word2 \t year \t occurrences \t pages \t books`

---

## Output

### Output Location
- **EMR:** `s3://YOUR-BUCKET-NAME/output/step6-topk/`
- **Local:** `testdata/output/step6-topk/`

### Output Files
- `part-r-00000` - Raw output (text or HTML table rows)
- `collocations.html` - Formatted HTML file (if format=html)

### Output Format (Text)
```
decade    rank    word1    word2    LLR_score
1990      1       new      york     12345.6789
1990      2       ice      cream    9876.5432
```

### Output Format (HTML)
Opens in browser as a styled table with:
- Collocations grouped by decade
- Rank, word pair, and LLR score
- Alternating row colors

---

## Pipeline Architecture

### 6-Step MapReduce Pipeline

```
Step 1: Count Unigrams          Step 2: Count Bigrams
    ↓                               ↓
    └──────────┬────────────────────┘
               ↓
Step 3: Join Bigrams with C1 (count of word1)
               ↓
Step 4: Join with C2 (count of word2)
               ↓
Step 5: Calculate LLR (with N from Step 1)
               ↓
Step 6: Select Top-100 per Decade
```

### Key Features
- **Secondary Sort**: Memory-efficient joins without storing data in memory
- **Stop Words Filtering**: English and Hebrew stop words removed
- **Local Aggregation**: Combiners used to reduce network traffic

---

## Log-Likelihood Ratio Formula

```
LLR = 2 * [ L(c12, c1, p) + L(c2 - c12, N - c1, p)
          - L(c12, c1, p1) - L(c2 - c12, N - c1, p2) ]

where:
  L(k, n, x) = k * log(x) + (n - k) * log(1 - x)
  p  = c2 / N       (probability of word2 in corpus)
  p1 = c12 / c1     (probability of word2 given word1)
  p2 = (c2 - c12) / (N - c1)  (probability of word2 given NOT word1)

  c12 = count of bigram (word1, word2)
  c1  = count of word1
  c2  = count of word2
  N   = total unigram count in decade
```

Higher LLR = stronger collocation (words appear together more than by chance).

---

## Stop Words

Stop words are filtered to improve collocation quality.

**Files:**
- `src/main/resources/stopwords-en.txt` - English stop words
- `src/main/resources/stopwords-he.txt` - Hebrew stop words

---

## Troubleshooting

### EMR Cluster Fails to Start
1. Check IAM roles exist: `aws iam get-role --role-name EMR_DefaultRole`
2. If missing, run: `aws emr create-default-roles`

### "Access Denied" Errors
1. Verify AWS credentials: `aws sts get-caller-identity`
2. Check S3 bucket permissions
3. Ensure bucket is in `us-east-1` region

### Job Fails on EMR
1. Check logs at `s3://YOUR-BUCKET/logs/`
2. Look for `stderr` files in the step logs
3. Common issues:
   - Input path doesn't exist
   - Insufficient cluster memory
   - JAR not found

### Local Mode Issues on Windows
1. Download `winutils.exe` for Hadoop 3.3.6
2. Set `HADOOP_HOME` environment variable
3. Or use `-Djava.library.path=<path-to-hadoop-bin>`

---

## Cost Estimation

| Cluster Size | Instance Type | Approx. Cost/Hour |
|--------------|---------------|-------------------|
| 3 nodes | m5.xlarge | ~$0.60/hour |
| 5 nodes | m5.xlarge | ~$1.00/hour |

**Tips to reduce costs:**
- Use `eng-gb-all` instead of `eng-us-all` (smaller dataset)
- Test locally first before running on EMR
- Cluster auto-terminates when job completes

---

## Statistics Report

| Metric | Without Local Aggregation | With Local Aggregation |
|--------|---------------------------|------------------------|
| Key-Value pairs (Mapper → Reducer) | TODO | TODO |
| Total size | TODO | TODO |

---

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

---

## Why Wrong Collocations Were Extracted

(To be completed after running)

1. **High-frequency word pairs**: ...
2. **Domain-specific terms**: ...
3. **Stop word edge cases**: ...
