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
        SparkSession spark = SparkSession.builder().appName("App").master("local[*]").getOrCreate();

        JavaSparkContext sc = JavaSparkContext.fromSparkContext(spark.sparkContext());
        sc.setLogLevel("WARN");

        JavaRDD<String> lines = sc.textFile("data/com-dblp.ungraph.txt", 8);
        JavaPairRDD<Long, Long> finalPairs = filterInput(lines).persist(StorageLevel.MEMORY_ONLY());

        JavaRDD<Long> nodeMembers =
                finalPairs.flatMap(pair -> Arrays.asList(pair._1(), pair._2()).iterator());
        long nodeCount = nodeMembers.distinct().count();

        long edgeCount = finalPairs.count();

        System.out.println("The number of unique nodes is: " + nodeCount);
        System.out.println("The number of unique edges is: " + edgeCount);

        JavaPairRDD<Long, Long> reversedEdges =
                finalPairs.mapToPair(pair -> new Tuple2<>(pair._2(), pair._1()));
        JavaPairRDD<Long, Long> allEdges =
                finalPairs.union(reversedEdges).persist(StorageLevel.MEMORY_ONLY());

        JavaPairRDD<Long, Long> labels =
                allEdges.keys()
                        .distinct()
                        .mapToPair(node_1 -> new Tuple2<>(node_1, node_1))
                        .persist(StorageLevel.MEMORY_ONLY());

        boolean changed = true;
        while (changed) {
            JavaPairRDD<Long, Tuple2<Long, Long>> passedLabels = allEdges.join(labels);

            JavaPairRDD<Long, Long> newLabels =
                    passedLabels
                            .mapToPair(tuple -> new Tuple2<>(tuple._2._1(), tuple._2._2()))
                            .union(labels)
                            .reduceByKey(Math::min, 16)
                            .persist(StorageLevel.MEMORY_ONLY());

            if (!checkChanged(labels, newLabels)) {
                labels.unpersist();
                labels = newLabels;
                changed = true;
            } else {
                changed = false;
            }
        }

        labels.take(5).forEach(label -> System.out.println(label));

        // 13:Count the frequency of each label.
        // JavaPairRDD<Long, Long> frequencyCounts = labels.mapToPair();
        // 14:return the label with the highest count.

        //

        // d(v):the degree of v
        // Average clustering coefficiente.
        // The count of triangles
        // Fraction of closed triangles
        // Calculate and report the diameter (longest shortest path) of this network
        //      - Dikjstra algorithm but modified somehow

        finalPairs.unpersist();
        labels.unpersist();
        allEdges.unpersist();

        spark.stop();
    }

    public static JavaPairRDD<Long, Long> filterInput(JavaRDD<String> lines) {
        JavaRDD<String> data = lines.filter(line -> !line.startsWith("#"));
        JavaPairRDD<Long, Long> edgePairs =
                data.map(line -> line.split("\\s+"))
                        .mapToPair(
                                line -> {
                                    long node_a = Long.parseLong(line[0]);
                                    long node_b = Long.parseLong(line[1]);
                                    return node_a < node_b
                                            ? new Tuple2<>(node_a, node_b)
                                            : new Tuple2<>(node_b, node_a);
                                })
                        .filter(pair -> !pair._1().equals(pair._2()))
                        .distinct();

        return edgePairs;
    }

    public static boolean checkChanged(JavaPairRDD<Long, Long> rdd1, JavaPairRDD<Long, Long> rdd2) {
        return rdd1.join(rdd2).filter(t -> !t._2()._1().equals(t._2()._2())).isEmpty();
    }
}
