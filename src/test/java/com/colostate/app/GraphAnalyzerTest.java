package com.colostate.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.spark.HashPartitioner;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import scala.Tuple2;

/** Unit test for simple GraphAnalyzer. */
public class GraphAnalyzerTest {

    private static SparkSession spark;
    private static JavaSparkContext jsc;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .master("local[1]")
                .appName("GraphAnalyzerTest")
                .config("spark.ui.enabled", "false")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");
        jsc = JavaSparkContext.fromSparkContext(spark.sparkContext());
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    private static JavaPairRDD<Long, Long> loadEdges(String path) {
        JavaRDD<String> lines = spark.sparkContext().textFile(path, 2).toJavaRDD();
        JavaPairRDD<Long, Long> undirected = GraphAnalyzer.filterInput(lines);
        return undirected
                .union(undirected.mapToPair(Tuple2::swap))
                .partitionBy(new HashPartitioner(GraphAnalyzer.NUM_PARTITIONS))
                .cache();
    }

    // (u, u) for every node in the edges
    private static JavaPairRDD<Long, Long> initialLabels(JavaPairRDD<Long, Long> edges) {
        return edges.mapToPair(e -> new Tuple2<>(e._1(), e._1()))
                .reduceByKey((a, b) -> a, GraphAnalyzer.NUM_PARTITIONS);
    }

    /** Rigorous Test :-) */
    @Test
    public void shouldAnswerWithTrue() {
        assertTrue(true);
    }

    @Test
    public void testInputFilteringComments() {
        JavaRDD<String> lines =
                spark.sparkContext().textFile("test_data/comments.txt", 2).toJavaRDD();
        JavaPairRDD<Long, Long> output = GraphAnalyzer.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void testInputFilteringAlreadyFiltered() {
        JavaRDD<String> lines = spark.sparkContext()
                .textFile("test_data/alreadyFiltered.txt", 2)
                .toJavaRDD();
        JavaPairRDD<Long, Long> output = GraphAnalyzer.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void testInputFilteringSelfLoops() {
        JavaRDD<String> lines =
                spark.sparkContext().textFile("test_data/selfLoops.txt", 2).toJavaRDD();
        JavaPairRDD<Long, Long> output = GraphAnalyzer.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void testInputFilteringDuplicates() {
        JavaRDD<String> lines =
                spark.sparkContext().textFile("test_data/duplicates.txt", 2).toJavaRDD();
        JavaPairRDD<Long, Long> output = GraphAnalyzer.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void labelPropSingleGraph() {
        JavaPairRDD<Long, Long> edges = loadEdges("test_data/test_labels_single.txt");
        Map<Long, Long> result = new HashMap<>(
                GraphAnalyzer.labelNodes(initialLabels(edges), edges).collectAsMap());
        assertEquals(Map.of(1L, 1L, 3L, 1L, 5L, 1L, 7L, 1L, 8L, 1L, 9L, 1L), result);
    }

    @Test
    public void labelPropDisconnectedGraph() {
        JavaPairRDD<Long, Long> edges = loadEdges("test_data/test_labels_disconnected.txt");
        Map<Long, Long> result = new HashMap<>(
                GraphAnalyzer.labelNodes(initialLabels(edges), edges).collectAsMap());
        assertEquals(Map.of(1L, 1L, 2L, 1L, 3L, 1L, 10L, 10L, 11L, 10L, 20L, 20L, 21L, 20L, 22L, 20L), result);
    }

    @Test
    public void onePassBFSTreeGraph() {
        Tuple2<Long, Long> result = GraphAnalyzer.bfs(1L, jsc, loadEdges("test_data/tree.txt"));
        assertEquals(3L, result._1());
        assertEquals(6L, result._2());
    }

    @Test
    public void twoPassBFSTreeGraph() {
        JavaPairRDD<Long, Long> edges = loadEdges("test_data/tree.txt");
        long diameter = GraphAnalyzer.doubleBFS(jsc, initialLabels(edges), edges);
        assertEquals(5L, diameter);
    }

    @Test
    public void twoPassBFSCompleteGraph() {
        JavaPairRDD<Long, Long> edges = loadEdges("test_data/complete.txt");
        assertEquals(1L, GraphAnalyzer.doubleBFS(jsc, initialLabels(edges), edges));
    }

    @Test
    public void twoPassBFSSingleNode() {
        JavaPairRDD<Long, Long> component = jsc.parallelizePairs(Arrays.asList(new Tuple2<>(7L, 7L)));
        JavaPairRDD<Long, Long> noEdges = JavaPairRDD.fromJavaRDD(jsc.<Tuple2<Long, Long>>emptyRDD());
        assertEquals(0L, GraphAnalyzer.doubleBFS(jsc, component, noEdges));
    }
}
