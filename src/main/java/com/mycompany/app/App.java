package com.mycompany.app;

import java.util.Arrays;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;

import scala.Tuple2;



public final class App {
    
    public static void main(String[] args) {
        SparkSession spark = SparkSession
            .builder()
            .appName("App")
            .master("local[*]")
            .getOrCreate();

        JavaSparkContext sc = JavaSparkContext.fromSparkContext(spark.sparkContext());
        sc.setLogLevel("WARN");

        JavaRDD<String> lines = sc.textFile("data/com-dblp.ungraph.txt", 2);
        JavaPairRDD<Long, Long> finalPairs = filterInput(lines);

        // The number of unique nodes and edges.
        JavaRDD<Long> nodeMembers = finalPairs.flatMap(pair -> Arrays.asList(pair._1(), pair._2()).iterator());
        long nodeCount = nodeMembers.distinct().count();

        long edgeCount = finalPairs.count();

        System.out.println("The number of unique nodes is: " + nodeCount);
        System.out.println("The number of unique edges is: " + edgeCount);

        // Create bi-directional edges RDD for Label Propogation
        // Persist it to save on compute for future operations
        JavaPairRDD<Long, Long> reversedEdges = finalPairs.mapToPair(pair -> new Tuple2<>(pair._2(), pair._1()));
        JavaPairRDD<Long, Long> allEdges = finalPairs.union(reversedEdges);
        allEdges.persist(StorageLevel.MEMORY_ONLY());

        // Algorithm 1 Label Propagation 
        // Require: The edges of the graph must be bidirectional.
        // 1:Initialize each vertex with its own unique ID as its label.
        // 2:changed ← True
        // 3:while changed = True do
        // 4:Each vertex passes its current label to its neighbors.
        // 5:Each vertex collects the labels from its neighbors.
        // 6:Each vertex updates its label to the minimum value among its neigh-bors and itself.
        // 7:if any vertex label was updated then
        // 8:changed ← True
        // 9:else
        // 10:changed ← False
        // 11:end if
        // 12:end while
        // 13:Count the frequency of each label.
        // 14:return the label with the highest count.




        
        // Average clustering coefficiente.
        // The count of triangles
        // Fraction of closed triangles
        // Calculate and report the diameter (longest shortest path) of this network
        //      - Dikjstra algorithm but modified somehow

        spark.stop();
    }

    public static JavaPairRDD<Long, Long> filterInput(JavaRDD<String> lines) {
        JavaRDD<String> data = lines.filter(line -> !line.startsWith("#"));
        JavaPairRDD<Long, Long> edgePairs = data.map(line -> line.split("\\s+")).mapToPair(line -> {
            long node_a = Long.parseLong(line[0]);
            long node_b = Long.parseLong(line[1]);
            return node_a < node_b ? new Tuple2<>(node_a, node_b) : new Tuple2<>(node_b, node_a);
        }).filter(pair -> !pair._1().equals(pair._2())).distinct();
        
        return edgePairs;
    }
}
