package com.mycompany.app;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Unit test for simple App.
 */
public class AppTest {

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .master("local[1]")
                .appName("AppTest")
                .config("spark.ui.enabled", "false")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    /**
     * Rigorous Test :-)
     */
    @Test
    public void shouldAnswerWithTrue() {
        assertTrue(true);
    }

    @Test 
    public void testInputFilteringComments() {
        Dataset<String> lines = spark.read().textFile("data/comments.txt");
        JavaPairRDD<Long, Long> output = App.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void testInputFilteringAlreadyFiltered() {
        Dataset<String> lines = spark.read().textFile("data/alreadyFiltered.txt");
        JavaPairRDD<Long, Long> output = App.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void testInputFilteringSelfLoops() {
        Dataset<String> lines = spark.read().textFile("data/selfLoops.txt");
        JavaPairRDD<Long, Long> output = App.filterInput(lines);

        assertTrue(output.count() == 5);

    }

    @Test 
    public void testInputFilteringDuplicates() {
        Dataset<String> lines = spark.read().textFile("data/duplicates.txt");
        JavaPairRDD<Long, Long> output = App.filterInput(lines);

        assertTrue(output.count() == 5);
    }

}
