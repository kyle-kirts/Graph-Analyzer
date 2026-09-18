package com.mycompany.app;

import java.util.Arrays;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;

public final class App {
    // OPTIMIZATIONS
    // How should I partition my data? How many partitions?
    // co-partitoning to help improve shuffles when performing joins/reduceByKey etc.

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder().appName("App").getOrCreate();
        JavaSparkContext sc = JavaSparkContext.fromSparkContext(spark.sparkContext());
        sc.setLogLevel("WARN");

        JavaRDD<String> lines = sc.textFile("data/com-dblp.ungraph.txt", 8);

        JavaPairRDD<Long, Long> undirectedEdges =
                filterInput(lines).persist(StorageLevel.MEMORY_ONLY());
        JavaRDD<Long> nodes =
                undirectedEdges
                        .flatMap(pair -> Arrays.asList(pair._1(), pair._2()).iterator())
                        .distinct(); // Shuffle

        long nodeCount = nodes.count();
        long edgeCount = undirectedEdges.count();

        System.out.println("The number of unique nodes is: " + nodeCount);
        System.out.println("The number of unique edges is: " + edgeCount);

        JavaPairRDD<Long, Long> reversedEdges =
                undirectedEdges.mapToPair(pair -> new Tuple2<>(pair._2(), pair._1()));
        JavaPairRDD<Long, Long> bidirectionalEdges =
                undirectedEdges.union(reversedEdges).persist(StorageLevel.MEMORY_ONLY());

        JavaPairRDD<Long, Long> labels =
                bidirectionalEdges
                        .keys()
                        .distinct() // Shuffle
                        .mapToPair(node_1 -> new Tuple2<>(node_1, node_1))
                        .persist(StorageLevel.MEMORY_ONLY());

        boolean changed = true;
        while (changed) {
            JavaPairRDD<Long, Tuple2<Long, Long>> passedLabels = bidirectionalEdges.join(labels);

            JavaPairRDD<Long, Long> newLabels =
                    passedLabels
                            .mapToPair(tuple -> new Tuple2<>(tuple._2._1(), tuple._2._2()))
                            .union(labels)
                            .reduceByKey(Math::min, 16)
                            .persist(StorageLevel.MEMORY_ONLY());

            if (hasChanged(labels, newLabels)) {
                labels.unpersist();
                labels = newLabels;
                changed = true;
            } else {
                changed = false;
                newLabels.unpersist();
            }
        }

        JavaPairRDD<Long, Long> labelFrequencies =
                labels.mapToPair(tuple -> new Tuple2<>(tuple._2(), 1L)).reduceByKey(Long::sum, 16);
        // (label, count)
        Tuple2<Long, Long> mostFrequent =
                labelFrequencies.reduce(
                        (tuple1, tuple2) -> tuple1._2() >= tuple2._2() ? tuple1 : tuple2);

        JavaPairRDD<Long, Long> largestComponent =
                labels.filter(tuple -> tuple._2().equals(mostFrequent._1()));

        Long mostFrequentNodeCount = mostFrequent._2();
        Long mostFrequentEdgeCount = undirectedEdges.join(largestComponent).count();

        System.out.println("The number of nodes in largest component: " + mostFrequentNodeCount);
        System.out.println("The number of edges in largest component: " + mostFrequentEdgeCount);

        // RETREIVING LARGEST COMPONENT INFO
        // labelFrequencies - create (label, frequency) pair and reduceByKey to sum. Both
        // transformations, with shuffle
        // mostFrequent - get the most frequent label with action reduce() getting a single tuple
        // containing (label, number of nodes) ACTION
        // largestComponent - transformation

        // RETREIVING 2 VALUES NEEDED FOR REMAINING TASK 2

        // COMPUTING AVG. CLUSTERING COEFICIENT

        // COUNTING NUMBER OF TRIANGLES

        // FRACTION OF CLOSED TRIANGLES

        // First compute:
        // d(v):the degree of v
        JavaPairRDD<Long, Long> edgeDegrees =
                bidirectionalEdges
                        .mapToPair(edge -> new Tuple2<>(edge._1(), 1L))
                        .reduceByKey(Long::sum, 16);
        edgeDegrees.take(5).forEach(tuple -> System.out.println(tuple));
        // t(v):the number of pairs of v's neighbors that are also connected
        // - Find all edge nodes of v

        // - Go through and determine which edge nodes are pairs

        // Average clustering coefficiente.
        // The count of triangles
        // Fraction of closed triangles

        // Calculate and report the diameter (longest shortest path) of this network
        //      - Dikjstra algorithm but modified somehow

        undirectedEdges.unpersist();
        labels.unpersist();
        bidirectionalEdges.unpersist();

        spark.stop();
    }

    public static JavaPairRDD<Long, Long> filterInput(JavaRDD<String> lines) {
        JavaRDD<String> data = lines.filter(line -> !line.startsWith("#"));
        JavaPairRDD<Long, Long> edgePairs =
                data.map(line -> line.split("\\s+"))
                        .mapToPair(App::orderNodes)
                        .filter(pair -> !pair._1().equals(pair._2()))
                        .distinct(); // Shuffle

        return edgePairs;
    }

    public static boolean hasChanged(
            JavaPairRDD<Long, Long> labels, JavaPairRDD<Long, Long> newLabels) {
        JavaPairRDD<Long, Tuple2<Long, Long>> joinedLabels = labels.join(newLabels);
        JavaPairRDD<Long, Tuple2<Long, Long>> changedLabels =
                joinedLabels.filter(t -> !t._2()._1().equals(t._2()._2()));
        return !changedLabels.isEmpty();
    }

    public static Tuple2<Long, Long> orderNodes(String[] line) {
        long node_a = Long.parseLong(line[0]);
        long node_b = Long.parseLong(line[1]);
        return node_a < node_b ? new Tuple2<>(node_a, node_b) : new Tuple2<>(node_b, node_a);
    }
}
