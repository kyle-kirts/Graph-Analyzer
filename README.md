# Graph Analyzer (Introduction to Apache Spark)

This is a batch job application implemented in Java using Apache Spark. It computes statistics on a large undirected graph, connected or disconnected. These metrics include the total node and edge counts, average clustering coefficient, number of triangles and the fraction of closed triangles. It identifies individual components in the graph via label propagation and reports the largest component's node/edge counts and diameter.

## Application Output


## How It Works

### Input Cleaning

### Identifying Connected Components With Label Propagation

### Clustering Metrics

### Diameter


## Spark Concepts

### SparkConf and JavaSparkContext

### Transformations vs Actions

### Pair RDDs and Joins

### HashPartitioner

### Persist/Unpersist

## Running The Application
Requirements: Java 17, Maven, Spark 4.1.1

Build: ``` mvn package ```

Run: ``` spark-submit --class com.colostate.app.App --master "local[*]" \
  target/SparkPA1-1.0-SNAPSHOT.jar test_data/dblp_data.txt ```

Input Format: