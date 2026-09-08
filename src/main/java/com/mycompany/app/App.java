package com.mycompany.app;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;

import scala.Tuple2;



public final class App {
    public static void main(String[] args) {
        
        SparkSession spark = SparkSession
            .builder()
            .appName("App")
            .master("local")
            .getOrCreate();

        Dataset<String> lines = spark.read().textFile("com-dblp.ungraph.txt");
        JavaRDD<String> data = lines.javaRDD().filter(line -> line.startsWith("#"));
        JavaPairRDD<String> edgePairs = data.mapToPair(line -> new Tuple2<>());
        edgePairs.saveAsTextFile("/edge_pairs");

    }
}
