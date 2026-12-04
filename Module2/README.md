# Module 2 – Hadoop MapReduce

## Overview
This module covers distributed data processing using Hadoop MapReduce.

## Experiment 3: Department-wise Assignment Data

### Input files
- `cse_assignment.txt`
- `ise_assignment.txt`
- `ece_assignment.txt`
- `mechanical_assignment.txt`
- `civil_assignment.txt`

Add the exact processing objective and MapReduce steps used in this experiment.

## Experiment 4: Social Media Hashtag Analysis

### Objective
To extract hashtags from social media posts and count their occurrences using MapReduce.

### Files
- `HashtagCount.java`
- `posts.txt`
- `hashtagcount.jar` (if generated)

### Main operations
1. Read social media posts.
2. Extract and normalize hashtags.
3. Emit hashtag/count pairs from the Mapper.
4. Aggregate counts in the Reducer.
5. Save the results.

## Experiment 5: Telecom Dropped Call Analysis

### Objective
To analyze telecom call-detail records and aggregate dropped-call counts using MapReduce and tower-based partitioning.

### Files
- `DropMapper.java`
- `DropReducer.java`
- `TowerPartitioner.java`
- `DropCallDriver.java`
- `cdr_20261001.log`
- `telecomcdr.jar` (if generated)

### Main operations
1. Read call-detail records.
2. Identify dropped-call records.
3. Partition records using tower information.
4. Aggregate dropped-call counts.
5. Generate the output.

### Technologies
- Java
- Apache Hadoop
- HDFS
- MapReduce
