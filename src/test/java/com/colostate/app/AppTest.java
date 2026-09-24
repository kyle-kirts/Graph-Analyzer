package com.colostate.app;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.colostate.app.App;

/** Unit test for simple App. */
public class AppTest {

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark =
                SparkSession.builder()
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

    /** Rigorous Test :-) */
    @Test
    public void shouldAnswerWithTrue() {
        assertTrue(true);
    }

    @Test
    public void testInputFilteringComments() {
        JavaRDD<String> lines =
                spark.sparkContext().textFile("test_data/comments.txt", 2).toJavaRDD();
        JavaPairRDD<Long, Long> output = App.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void testInputFilteringAlreadyFiltered() {
        JavaRDD<String> lines =
                spark.sparkContext().textFile("test_data/alreadyFiltered.txt", 2).toJavaRDD();
        JavaPairRDD<Long, Long> output = App.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void testInputFilteringSelfLoops() {
        JavaRDD<String> lines =
                spark.sparkContext().textFile("test_data/selfLoops.txt", 2).toJavaRDD();
        JavaPairRDD<Long, Long> output = App.filterInput(lines);

        assertTrue(output.count() == 5);
    }

    @Test
    public void testInputFilteringDuplicates() {
        JavaRDD<String> lines =
                spark.sparkContext().textFile("test_data/duplicates.txt", 2).toJavaRDD();
        JavaPairRDD<Long, Long> output = App.filterInput(lines);

        assertTrue(output.count() == 5);
    }
}
