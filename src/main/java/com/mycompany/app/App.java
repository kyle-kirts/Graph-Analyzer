package com.mycompany.app;

import java.util.Arrays;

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
            .master("local[*]")
            .getOrCreate();


        spark.sparkContext().setLogLevel("WARN");

        Dataset<String> lines = spark.read().textFile("data/com-dblp.ungraph.txt");
        JavaPairRDD<Long, Long> finalPairs = filterInput(lines);

        // The number of unique nodes and edges.
        JavaRDD<Long> temp = finalPairs.flatMap(pair -> Arrays.asList(pair._1(), pair._2()).iterator());
        long nodeCount = temp.distinct().count();

        long edgeCount = finalPairs.count();

        System.out.println(nodeCount);
        System.out.println(edgeCount);
        // The  total  number  of  nodes  that  belong  to  the  single  largest  interconnected  group  (Weakly Connected Component) in this network graphc.
        // The  total  number  of  edges  that  belong  to  the  single  largest  interconnected  group  (Weakly Connected Component) in this network graphd.
        // Average clustering coefficiente.
        // The count of triangles
        // Fraction of closed triangles
        // Calculate and report the diameter (longest shortest path) of this network

        spark.stop();

    }

    public static JavaPairRDD<Long, Long> filterInput(Dataset<String> lines) {
        JavaRDD<String> data = lines.javaRDD().filter(line -> !line.startsWith("#"));
        JavaPairRDD<Long, Long> edgePairs = data.map(line -> line.split("\\s+")).mapToPair(line -> {
            long node_a = Long.parseLong(line[0]);
            long node_b = Long.parseLong(line[1]);
            return node_a < node_b ? new Tuple2<>(node_a, node_b) : new Tuple2<>(node_b, node_a);
        }).filter(pair -> !pair._1().equals(pair._2())).distinct();
        
        return edgePairs;
    }
}
