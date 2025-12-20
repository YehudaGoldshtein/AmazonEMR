package org.example;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import software.amazon.awssdk.services.emr.EmrClient;
import software.amazon.awssdk.services.emr.model.*;

import java.util.Arrays;

public class CollocationExtraction {

    /**
     * Get next available output directory with numbered suffix.
     * If outputBase exists, tries outputBase_1, outputBase_2, etc.
     */
    private static String getNextAvailableOutputDir(String outputBase) {
        java.io.File dir = new java.io.File(outputBase);
        if (!dir.exists()) {
            return outputBase;
        }

        int n = 1;
        while (true) {
            String candidate = outputBase + "_" + n;
            if (!new java.io.File(candidate).exists()) {
                System.out.println("Output directory exists. Using: " + candidate);
                return candidate;
            }
            n++;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: CollocationExtraction <mode> [args...]");
            System.err.println("Modes:");
            System.err.println("  local <unigramInput> <bigramInput> <outputBase> [language] [format]");
            System.err.println("    - For local testing with plain text files");
            System.err.println("  run <unigramInput> <bigramInput> <outputBase> [language] [format]");
            System.err.println("    - For EMR execution with SequenceFile input (S3 n-grams)");
            System.err.println("  emr <bucket> <language>");
            System.err.println("    - Launch EMR with Google N-grams dataset");
            System.err.println("  emr <bucket> <1gramPath> <2gramPath> <language>");
            System.err.println("    - Launch EMR with custom input paths (for testing)");
            System.exit(1);
        }

        String mode = args[0];

        if ("local".equalsIgnoreCase(mode) || "run".equalsIgnoreCase(mode)) {
            if (args.length < 4) {
                System.err.println("Usage: " + mode + " <unigramInput> <bigramInput> <outputBase> [language] [format]");
                System.err.println("  format: text (default) or html");
                System.exit(1);
            }
            String unigramInput = args[1];
            String bigramInput = args[2];
            String outputBase = args[3];
            String language = args.length > 4 ? args[4] : "en";
            String format = args.length > 5 ? args[5] : "text";

            // "run" mode uses SequenceFileInputFormat (for S3 n-grams)
            // "local" mode uses TextInputFormat (for local text files)
            boolean useSequenceFile = "run".equalsIgnoreCase(mode);

            // Only try numbered directories for local mode
            if (!useSequenceFile) {
                outputBase = getNextAvailableOutputDir(outputBase);
            }

            boolean ok = runPipeline(unigramInput, bigramInput, outputBase, language, format, useSequenceFile);
            System.exit(ok ? 0 : 1);

        } else if ("emr".equalsIgnoreCase(mode)) {
            if (args.length < 2) {
                System.err.println("Usage:");
                System.err.println("  emr <bucket> <language>                         # Google N-grams");
                System.err.println("  emr <bucket> <1gramPath> <2gramPath> <language> # Custom input");
                System.exit(1);
            }
            if (args.length >= 5) {
                // Custom paths: emr <bucket> <1gram> <2gram> <language>
                runEmrJob(args[1], args[2], args[3], args[4]);
            } else {
                // Google N-grams: emr <bucket> <language>
                String bucket = args[1];
                String language = args.length > 2 ? args[2] : "en";
                String unigramPath, bigramPath;
                if ("he".equals(language)) {
                    unigramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/1gram/";
                    bigramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/2gram/";
                } else {
                    unigramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/1gram/";
                    bigramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/2gram/";
                }
                runEmrJob(bucket, unigramPath, bigramPath, language);
            }
        } else {
            System.err.println("Unknown mode: " + mode + " (use 'local', 'run', or 'emr')");
            System.exit(1);
        }
    }

    /**
     * Run the complete pipeline.
     *
     * Pipeline:
     * 1. Count unigrams (with N)
     * 2. Count bigrams
     * 3. Join bigrams with c1
     * 4. Join with c2
     * 5. Calculate LLR
     * 6. Select Top-100
     *
     * @param format "text" or "html"
     * @param useSequenceFile true for S3 SequenceFile input, false for local text files
     */
    public static boolean runPipeline(String unigramInput, String bigramInput,
                                      String outputBase, String language,
                                      String format, boolean useSequenceFile) throws Exception {
        System.out.println("=== Collocation Extraction Pipeline ===");
        System.out.println("Unigram input: " + unigramInput);
        System.out.println("Bigram input: " + bigramInput);
        System.out.println("Output base: " + outputBase);
        System.out.println("Language: " + language);
        System.out.println("Input format: " + (useSequenceFile ? "SequenceFile (S3)" : "Text (local)"));
        System.out.println("Started at: " + java.time.LocalDateTime.now());

        Configuration baseConf = new Configuration();
        baseConf.set("language", language);

        if (!useSequenceFile) {
            // Local mode configuration
            // Workaround for Windows - set dummy HADOOP_HOME if not set
            String hadoopHome = System.getenv("HADOOP_HOME");
            if (hadoopHome == null || hadoopHome.isEmpty()) {
                String tempDir = System.getProperty("java.io.tmpdir") + "/hadoop";
                new java.io.File(tempDir + "/bin").mkdirs();
                System.setProperty("hadoop.home.dir", tempDir);
            }

            baseConf.set("mapreduce.framework.name", "local");
            baseConf.set("mapreduce.jobtracker.address", "local");
            baseConf.set("fs.defaultFS", "file:///");
            baseConf.set("mapreduce.cluster.local.dir",
                System.getProperty("java.io.tmpdir") + "/hadoop-local");
            baseConf.setBoolean("mapreduce.map.speculative", false);
            baseConf.setBoolean("mapreduce.reduce.speculative", false);
            baseConf.setBoolean("io.native.lib.available", false);
        }
        // For EMR/run mode, use default Hadoop configuration from cluster

        // Output paths
        String unigramOutput = outputBase + "/step1-unigrams";
        String bigramOutput = outputBase + "/step2-bigrams";
        String join1Output = outputBase + "/step3-join-c1";
        String join2Output = outputBase + "/step4-join-c2";
        String llrOutput = outputBase + "/step5-llr";
        String topkOutput = outputBase + "/step6-topk";

        // Clean output directories
        FileSystem fs = FileSystem.getLocal(baseConf);
        for (String path : Arrays.asList(unigramOutput, bigramOutput, join1Output,
                                          join2Output, llrOutput, topkOutput)) {
            fs.delete(new Path(path), true);
        }

        // === Step 1: Count Unigrams ===
        System.out.println("\n--- Step 1: Counting Unigrams ---");
        if (!runUnigramCountJob(baseConf, unigramInput, unigramOutput, useSequenceFile)) {
            System.err.println("Step 1 failed!");
            return false;
        }

        // === Step 2: Count Bigrams ===
        System.out.println("\n--- Step 2: Counting Bigrams ---");
        if (!runBigramCountJob(baseConf, bigramInput, bigramOutput, useSequenceFile)) {
            System.err.println("Step 2 failed!");
            return false;
        }

        // === Step 3: Join with c1 ===
        System.out.println("\n--- Step 3: Joining with c1 (count of w1) ---");
        if (!runJoinByW1Job(baseConf, unigramOutput, bigramOutput, join1Output)) {
            System.err.println("Step 3 failed!");
            return false;
        }

        // === Step 4: Join with c2 ===
        System.out.println("\n--- Step 4: Joining with c2 (count of w2) ---");
        if (!runJoinByW2Job(baseConf, unigramOutput, join1Output, join2Output)) {
            System.err.println("Step 4 failed!");
            return false;
        }

        // === Step 5: Calculate LLR ===
        System.out.println("\n--- Step 5: Calculating LLR ---");
        if (!runLLRJob(baseConf, unigramOutput, join2Output, llrOutput)) {
            System.err.println("Step 5 failed!");
            return false;
        }

        // === Step 6: Top-100 ===
        System.out.println("\n--- Step 6: Selecting Top-100 per Decade ---");
        if (!runTopKJob(baseConf, llrOutput, topkOutput, format)) {
            System.err.println("Step 6 failed!");
            return false;
        }

        // If HTML format, create a proper HTML file
        if ("html".equals(format)) {
            createHtmlFile(topkOutput, language);
        }

        System.out.println("\n=== Pipeline Complete ===");
        System.out.println("Final output: " + topkOutput);
        System.out.println("Finished at: " + java.time.LocalDateTime.now());
        return true;
    }

    /**
     * Wraps the MapReduce HTML output in a proper HTML document.
     */
    private static void createHtmlFile(String topkOutput, String language) {
        try {
            java.io.File outputDir = new java.io.File(topkOutput);
            java.io.File partFile = new java.io.File(outputDir, "part-r-00000");
            java.io.File htmlFile = new java.io.File(outputDir, "collocations.html");

            if (!partFile.exists()) return;

            String content = new String(java.nio.file.Files.readAllBytes(partFile.toPath()));

            String langName = "en".equals(language) ? "English" : "Hebrew";
            String direction = "he".equals(language) ? " dir=\"rtl\"" : "";

            String html = "<!DOCTYPE html>\n" +
                "<html" + direction + ">\n" +
                "<head>\n" +
                "  <meta charset=\"UTF-8\">\n" +
                "  <title>Top Collocations - " + langName + "</title>\n" +
                "  <style>\n" +
                "    body { font-family: Arial, sans-serif; margin: 40px; }\n" +
                "    h1 { color: #333; }\n" +
                "    h2 { color: #4CAF50; margin-top: 30px; }\n" +
                "    table { margin: 10px 0; min-width: 500px; }\n" +
                "    th, td { text-align: left; padding: 8px; }\n" +
                "    tr:hover { background-color: #ddd; }\n" +
                "  </style>\n" +
                "</head>\n" +
                "<body>\n" +
                "<h1>Top-100 Collocations per Decade (" + langName + ")</h1>\n" +
                "<p>Extracted using Log-Likelihood Ratio (LLR)</p>\n" +
                content.replace("\t", "") +
                "\n</body>\n</html>";

            java.nio.file.Files.write(htmlFile.toPath(), html.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            System.out.println("HTML file created: " + htmlFile.getAbsolutePath());
        } catch (Exception e) {
            System.err.println("Warning: Could not create HTML file: " + e.getMessage());
        }
    }

    // === Step 1: Unigram Count Job ===
    private static boolean runUnigramCountJob(Configuration baseConf,
                                               String input, String output,
                                               boolean useSequenceFile) throws Exception {
        Configuration conf = new Configuration(baseConf);
        Job job = Job.getInstance(conf, "step1-unigram-count");
        job.setJarByClass(CollocationExtraction.class);

        // Use SequenceFileInputFormat for S3 n-grams, TextInputFormat for local files
        if (useSequenceFile) {
            job.setInputFormatClass(SequenceFileInputFormat.class);
        } else {
            job.setInputFormatClass(TextInputFormat.class);
        }

        job.setMapperClass(UnigramCountMapper.class);
        job.setCombinerClass(SumReducer.class);
        job.setReducerClass(SumReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        return job.waitForCompletion(true);
    }

    // === Step 2: Bigram Count Job ===
    private static boolean runBigramCountJob(Configuration baseConf,
                                              String input, String output,
                                              boolean useSequenceFile) throws Exception {
        Configuration conf = new Configuration(baseConf);
        Job job = Job.getInstance(conf, "step2-bigram-count");
        job.setJarByClass(CollocationExtraction.class);

        // Use SequenceFileInputFormat for S3 n-grams, TextInputFormat for local files
        if (useSequenceFile) {
            job.setInputFormatClass(SequenceFileInputFormat.class);
        } else {
            job.setInputFormatClass(TextInputFormat.class);
        }

        job.setMapperClass(BigramCountMapper.class);
        job.setCombinerClass(SumReducer.class);
        job.setReducerClass(SumReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        return job.waitForCompletion(true);
    }

    // === Step 3: Join by W1 ===
    private static boolean runJoinByW1Job(Configuration baseConf,
                                           String unigramOutput, String bigramOutput,
                                           String output) throws Exception {
        Configuration conf = new Configuration(baseConf);
        Job job = Job.getInstance(conf, "step3-join-c1");
        job.setJarByClass(CollocationExtraction.class);

        // Multiple inputs: unigram output + bigram output
        MultipleInputs.addInputPath(job, new Path(unigramOutput),
                                    TextInputFormat.class, JoinByW1Mapper.class);
        MultipleInputs.addInputPath(job, new Path(bigramOutput),
                                    TextInputFormat.class, JoinByW1Mapper.class);

        job.setReducerClass(JoinByW1Reducer.class);

        // Secondary sort configuration
        job.setMapOutputKeyClass(JoinKey.class);
        job.setMapOutputValueClass(Text.class);
        job.setPartitionerClass(JoinPartitioner.class);
        job.setGroupingComparatorClass(JoinGroupingComparator.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileOutputFormat.setOutputPath(job, new Path(output));

        return job.waitForCompletion(true);
    }

    // === Step 4: Join by W2 ===
    private static boolean runJoinByW2Job(Configuration baseConf,
                                           String unigramOutput, String join1Output,
                                           String output) throws Exception {
        Configuration conf = new Configuration(baseConf);
        Job job = Job.getInstance(conf, "step4-join-c2");
        job.setJarByClass(CollocationExtraction.class);

        // Multiple inputs: unigram output + join1 output
        MultipleInputs.addInputPath(job, new Path(unigramOutput),
                                    TextInputFormat.class, JoinByW2Mapper.class);
        MultipleInputs.addInputPath(job, new Path(join1Output),
                                    TextInputFormat.class, JoinByW2Mapper.class);

        job.setReducerClass(JoinByW2Reducer.class);

        // Secondary sort configuration
        job.setMapOutputKeyClass(JoinKey.class);
        job.setMapOutputValueClass(Text.class);
        job.setPartitionerClass(JoinPartitioner.class);
        job.setGroupingComparatorClass(JoinGroupingComparator.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileOutputFormat.setOutputPath(job, new Path(output));

        return job.waitForCompletion(true);
    }

    // === Step 5: Calculate LLR ===
    private static boolean runLLRJob(Configuration baseConf,
                                      String unigramOutput, String join2Output,
                                      String output) throws Exception {
        Configuration conf = new Configuration(baseConf);
        Job job = Job.getInstance(conf, "step5-llr");
        job.setJarByClass(CollocationExtraction.class);

        // Multiple inputs: unigram output (for N) + join2 output
        MultipleInputs.addInputPath(job, new Path(unigramOutput),
                                    TextInputFormat.class, LLRMapper.class);
        MultipleInputs.addInputPath(job, new Path(join2Output),
                                    TextInputFormat.class, LLRMapper.class);

        job.setReducerClass(LLRReducer.class);

        // Secondary sort configuration for decade
        job.setMapOutputKeyClass(DecadeKey.class);
        job.setMapOutputValueClass(Text.class);
        job.setPartitionerClass(DecadePartitioner.class);
        job.setGroupingComparatorClass(DecadeGroupingComparator.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileOutputFormat.setOutputPath(job, new Path(output));

        return job.waitForCompletion(true);
    }

    // === Step 6: Top-K Selection ===
    private static boolean runTopKJob(Configuration baseConf,
                                       String llrOutput, String output,
                                       String outputFormat) throws Exception {
        Configuration conf = new Configuration(baseConf);
        conf.setInt("topk", 100);
        conf.set("output.format", outputFormat);

        Job job = Job.getInstance(conf, "step6-topk");
        job.setJarByClass(CollocationExtraction.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setMapperClass(TopKMapper.class);
        job.setReducerClass(TopKReducer.class);

        // Secondary sort configuration
        job.setMapOutputKeyClass(TopKKey.class);
        job.setMapOutputValueClass(Text.class);
        job.setPartitionerClass(TopKPartitioner.class);
        job.setGroupingComparatorClass(TopKGroupingComparator.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(llrOutput));
        FileOutputFormat.setOutputPath(job, new Path(output));

        return job.waitForCompletion(true);
    }

    // === EMR Job Flow ===
    public static void runEmrJob(String bucket, String unigramInput, String bigramInput, String language) throws Exception {
        System.out.println("=== Launching EMR Collocation Extraction ===");
        System.out.println("Bucket: " + bucket);
        System.out.println("Language: " + language);

        // Detect if using Google N-grams (SequenceFile) or custom text files
        boolean isGoogleNgrams = unigramInput.contains("datasets.elasticmapreduce");
        String runMode = isGoogleNgrams ? "run" : "local";

        String outputPath = "s3://" + bucket + "/output";
        String jarPath = "s3://" + bucket + "/jars/AmazonEMR-1.0-SNAPSHOT.jar";
        String logPath = "s3://" + bucket + "/logs/";

        System.out.println("Unigram input: " + unigramInput);
        System.out.println("Bigram input: " + bigramInput);
        System.out.println("Input format: " + (isGoogleNgrams ? "SequenceFile (Google N-grams)" : "Text"));
        System.out.println("Output: " + outputPath);
        System.out.println("JAR: " + jarPath);

        // First, upload JAR to S3
        System.out.println("\nUploading JAR to S3...");
        uploadJarToS3(bucket);

        // If using custom test files from our bucket, upload them first
        if (!isGoogleNgrams && unigramInput.contains(bucket)) {
            System.out.println("\nUploading test files to S3...");
            uploadTestFilesToS3(bucket);
        }

        EmrClient emr = EmrClient.builder()
                .region(software.amazon.awssdk.regions.Region.US_EAST_1)
                .build();

        // Single step that runs the full pipeline
        // Use "run" for SequenceFile (Google N-grams), "local" for text files
        HadoopJarStepConfig jarStep = HadoopJarStepConfig.builder()
                .jar(jarPath)
                .mainClass("org.example.CollocationExtraction")
                .args(runMode, unigramInput, bigramInput, outputPath, language, "html")
                .build();

        StepConfig step = StepConfig.builder()
                .name("CollocationExtraction-Full-Pipeline")
                .hadoopJarStep(jarStep)
                .actionOnFailure("TERMINATE_JOB_FLOW")
                .build();

        // Cluster configuration
        JobFlowInstancesConfig instances = JobFlowInstancesConfig.builder()
                .instanceCount(3)  // 1 master + 2 workers
                .masterInstanceType("m5.xlarge")
                .slaveInstanceType("m5.xlarge")
                .keepJobFlowAliveWhenNoSteps(false)  // Auto-terminate when done
                .build();

        RunJobFlowRequest runFlowRequest = RunJobFlowRequest.builder()
                .name("CollocationExtraction-" + language + "-" + System.currentTimeMillis())
                .instances(instances)
                .steps(step)
                .releaseLabel("emr-6.15.0")
                .applications(Application.builder().name("Hadoop").build())
                .logUri(logPath)
                .serviceRole("EMR_DefaultRole")
                .jobFlowRole("EMR_EC2_DefaultRole")
                .visibleToAllUsers(true)
                .build();

        System.out.println("\nCreating EMR cluster...");
        RunJobFlowResponse response = emr.runJobFlow(runFlowRequest);
        String clusterId = response.jobFlowId();
        System.out.println("Cluster launched: " + clusterId);
        System.out.println("\nMonitor at: https://console.aws.amazon.com/emr/home?region=us-east-1#/clusterDetails/" + clusterId);
        System.out.println("Logs at: " + logPath);
        System.out.println("Output will be at: " + outputPath);

        emr.close();
    }

    /**
     * Upload the JAR file to S3.
     */
    private static void uploadJarToS3(String bucket) throws Exception {
        software.amazon.awssdk.services.s3.S3Client s3 = software.amazon.awssdk.services.s3.S3Client.builder()
                .region(software.amazon.awssdk.regions.Region.US_EAST_1)
                .build();

        java.io.File jarFile = new java.io.File("target/AmazonEMR-1.0-SNAPSHOT.jar");
        if (!jarFile.exists()) {
            // Try current directory
            jarFile = new java.io.File("AmazonEMR-1.0-SNAPSHOT.jar");
        }
        if (!jarFile.exists()) {
            throw new RuntimeException("JAR file not found! Run 'mvn package' first.");
        }

        String key = "jars/AmazonEMR-1.0-SNAPSHOT.jar";
        System.out.println("Uploading " + jarFile.getAbsolutePath() + " to s3://" + bucket + "/" + key);

        s3.putObject(
            software.amazon.awssdk.services.s3.model.PutObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .build(),
            jarFile.toPath()
        );

        System.out.println("Upload complete.");
        s3.close();
    }

    /**
     * Upload test data files to S3.
     */
    private static void uploadTestFilesToS3(String bucket) throws Exception {
        software.amazon.awssdk.services.s3.S3Client s3 = software.amazon.awssdk.services.s3.S3Client.builder()
                .region(software.amazon.awssdk.regions.Region.US_EAST_1)
                .build();

        // Find test files
        String[] testPaths = {
            "testdata/unigrams.txt",
            "testdata/bigrams.txt"
        };
        String[] s3Keys = {
            "testdata/unigrams.txt",
            "testdata/bigrams.txt"
        };

        for (int i = 0; i < testPaths.length; i++) {
            java.io.File file = new java.io.File(testPaths[i]);
            if (!file.exists()) {
                System.out.println("Warning: Test file not found: " + testPaths[i]);
                continue;
            }

            System.out.println("Uploading " + file.getName() + " to s3://" + bucket + "/" + s3Keys[i]);
            s3.putObject(
                software.amazon.awssdk.services.s3.model.PutObjectRequest.builder()
                    .bucket(bucket)
                    .key(s3Keys[i])
                    .build(),
                file.toPath()
            );
        }

        System.out.println("Test files uploaded.");
        s3.close();
    }
}
