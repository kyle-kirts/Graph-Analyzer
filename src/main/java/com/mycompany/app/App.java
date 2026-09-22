package com.mycompany.app;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.Optional;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;

public final class App {
        // OPTIMIZATIONS
        // Set up timing
        // Number of partitions, should keys be hashed to certain partitions?
        // Improve variable naming in Task 2


        public static void main(String[] args) {
                SparkSession spark = SparkSession.builder().appName("App").getOrCreate();
                JavaSparkContext sc = JavaSparkContext.fromSparkContext(spark.sparkContext());
                sc.setLogLevel("ERROR");

                long startTime = System.nanoTime();

                String filePath = args.length > 0 ? args[0] : "/PA1/data/dblp_data.txt";

                JavaRDD<String> lines = sc.textFile(filePath, 16);

                JavaPairRDD<Long, Long> undirectedEdges = filterInput(lines).persist(StorageLevel.MEMORY_ONLY());
                JavaRDD<Long> nodes = undirectedEdges
                                .flatMap(pair -> Arrays.asList(pair._1(), pair._2()).iterator())
                                .distinct();

                long nodeCount = nodes.count();
                long edgeCount = undirectedEdges.count();

                System.out.println("The number of unique nodes is: " + nodeCount);
                System.out.println("The number of unique edges is: " + edgeCount);

                JavaPairRDD<Long, Long> reversedEdges = undirectedEdges
                                .mapToPair(pair -> new Tuple2<>(pair._2(), pair._1()));
                JavaPairRDD<Long, Long> bidirectionalEdges = undirectedEdges.union(reversedEdges)
                                .persist(StorageLevel.MEMORY_ONLY());

                JavaPairRDD<Long, Long> labels = bidirectionalEdges
                                .keys()
                                .distinct()
                                .mapToPair(node_1 -> new Tuple2<>(node_1, node_1))
                                .persist(StorageLevel.MEMORY_ONLY());

                boolean changed = true;
                while (changed) {
                        JavaPairRDD<Long, Tuple2<Long, Long>> passedLabels = bidirectionalEdges.join(labels);

                        JavaPairRDD<Long, Long> newLabels = passedLabels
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

                JavaPairRDD<Long, Long> labelFrequencies = labels.mapToPair(tuple -> new Tuple2<>(tuple._2(), 1L))
                                .reduceByKey(Long::sum, 16);
                Tuple2<Long, Long> mostFrequent = labelFrequencies.reduce(
                                (tuple1, tuple2) -> tuple1._2() >= tuple2._2() ? tuple1 : tuple2);

                JavaPairRDD<Long, Long> largestComponent = labels.filter(tuple -> tuple._2().equals(mostFrequent._1()));

                Long mostFrequentNodeCount = mostFrequent._2();
                Long mostFrequentEdgeCount = undirectedEdges.join(largestComponent).count();

                labels.unpersist();

                System.out.println("The number of nodes in largest component: " + mostFrequentNodeCount);
                System.out.println("The number of edges in largest component: " + mostFrequentEdgeCount);

                // d(v):the degree of v -> Stored in edgeDegrees -> (v, d(v))
                JavaPairRDD<Long, Long> edgeDegrees = bidirectionalEdges
                                .mapToPair(edge -> new Tuple2<>(edge._1(), 1L))
                                .reduceByKey(Long::sum, 16)
                                .persist(StorageLevel.MEMORY_ONLY());

                // t(v):the number of pairs of v's neighbors that are also connected -> Stored in openTriads -> (v, t(v))
                JavaPairRDD<Long, Iterable<Long>> nodeNeighbors = bidirectionalEdges.groupByKey(16);
                JavaPairRDD<Tuple2<Long, Long>, Long> openTriads = nodeNeighbors
                                .flatMapToPair(tuple -> generateCandidates(tuple));
                JavaPairRDD<Tuple2<Long, Long>, Long> edgeSet = undirectedEdges
                                .mapToPair(edge -> new Tuple2<>(edge, 1L));
                JavaPairRDD<Long, Long> tv = openTriads
                                .join(edgeSet)
                                .mapToPair(tuple -> new Tuple2<>(tuple._2()._1(), 1L))
                                .reduceByKey(Long::sum, 16)
                                .persist(StorageLevel.MEMORY_ONLY());

                // COMPUTING AVG. CLUSTERING COEFICIENT
                JavaPairRDD<Long, Tuple2<Long, Optional<Long>>> joined = edgeDegrees.leftOuterJoin(tv);
                double sumCv = joined.mapToDouble(tuple -> computeClusteringCoef(tuple)).sum();
                double avgCv = sumCv / nodeCount;
                System.out.println("Average Clustering Coefficient = " + avgCv);

                // COUNTING NUMBER OF TRIANGLES
                long closedTriads = tv.values().reduce(Long::sum);
                long numTriangles = closedTriads / 3;
                System.out.println("Number of Triangles = " + numTriangles);

                // FRACTION OF CLOSED TRIANGLES
                long totalTriads = edgeDegrees.values().map(degree -> degree * (degree - 1) / 2).reduce(Long::sum);
                long openTriadsCount = totalTriads - closedTriads;
                double fractionClosedTriangles = (double) numTriangles / (numTriangles + openTriadsCount);
                System.out.println("Fraction of Closed Triangles = " + fractionClosedTriangles);
                
                long endTime = System.nanoTime();
                long durationInNanoseconds = endTime - startTime;
                long durationInMilliseconds = durationInNanoseconds / 1_000_000;
                System.out.println("Execution time: " + durationInMilliseconds + " ms");
                
                spark.stop();
        }

        public static JavaPairRDD<Long, Long> filterInput(JavaRDD<String> lines) {
                JavaRDD<String> data = lines.filter(line -> !line.startsWith("#"));
                JavaPairRDD<Long, Long> edgePairs = data.map(line -> line.split("\\s+"))
                                .mapToPair(App::orderNodes)
                                .filter(pair -> !pair._1().equals(pair._2()))
                                .distinct();

                return edgePairs;
        }

        public static boolean hasChanged(
                        JavaPairRDD<Long, Long> labels, JavaPairRDD<Long, Long> newLabels) {
                JavaPairRDD<Long, Tuple2<Long, Long>> joinedLabels = labels.join(newLabels);
                JavaPairRDD<Long, Tuple2<Long, Long>> changedLabels = joinedLabels
                                .filter(t -> !t._2()._1().equals(t._2()._2()));
                return !changedLabels.isEmpty();
        }

        public static Tuple2<Long, Long> orderNodes(String[] line) {
                long node_a = Long.parseLong(line[0]);
                long node_b = Long.parseLong(line[1]);
                return node_a < node_b ? new Tuple2<>(node_a, node_b) : new Tuple2<>(node_b, node_a);
        }

        public static Iterator<Tuple2<Tuple2<Long, Long>, Long>> generateCandidates(
                        Tuple2<Long, Iterable<Long>> tuple) {
                List<Long> neighbors = new ArrayList<>();
                tuple._2().forEach(neighbors::add);
                Collections.sort(neighbors);
                List<Tuple2<Tuple2<Long, Long>, Long>> candidateOpenTriads = new ArrayList<>();

                for (int i = 0; i < neighbors.size(); i++) {
                        for (int j = i + 1; j < neighbors.size(); j++) {
                                candidateOpenTriads.add(
                                                new Tuple2<>(new Tuple2<>(neighbors.get(i), neighbors.get(j)),
                                                                tuple._1()));
                        }
                }

                return candidateOpenTriads.iterator();
        }

        // Takes in tuples consisting of (node, (d(v), t(v)))
        public static double computeClusteringCoef(Tuple2<Long, Tuple2<Long, Optional<Long>>> tuple) {
                long tv = tuple._2()._2().orElse(0L);
                long dv = tuple._2()._1();
                return dv < 2 ? 0.0 : (2.0 * tv) / (dv * (dv - 1));
        }
}
