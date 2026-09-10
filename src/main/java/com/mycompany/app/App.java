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


        spark.sparkContext().setLogLevel("WARN");

        Dataset<String> lines = spark.read().textFile("data/com-dblp.ungraph.txt");
        JavaRDD<String> data = lines.javaRDD().filter(line -> !line.startsWith("#"));
        JavaPairRDD<String, String> edgePairs = data.map(line -> line.split("\\s+")).mapToPair(line -> new Tuple2<>(line[0], line[1]));
        
        System.out.println(lines.getClass());

        System.out.println(data.getClass());
        data.take(5).forEach(System.out::println);

        System.out.println(edgePairs.getClass());
        edgePairs.take(5).forEach(t -> System.out.println(t._1() + " -> " + t._2()));

    }
}
