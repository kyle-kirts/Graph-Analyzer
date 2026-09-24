package com.colostate.app;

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

        public static final int NUM_PARTITIONS = 16;

        public static void main(String[] args) {
                SparkSession spark = SparkSession.builder().appName("SparkPA1").getOrCreate();
                JavaSparkContext sc = JavaSparkContext.fromSparkContext(spark.sparkContext());
                sc.setLogLevel("ERROR");
                
                long startTime = System.nanoTime();

                String filePath = args.length > 0 ? args[0] : "/PA1/data/dblp_data.txt";

                JavaRDD<String> raw = sc.textFile(filePath, NUM_PARTITIONS);

                // (u,v)
                JavaPairRDD<Long, Long> undirectedEdges = filterInput(raw).persist(StorageLevel.MEMORY_ONLY());
                JavaPairRDD<Long, Long> reversedEdges = undirectedEdges
                                .mapToPair(pair -> new Tuple2<>(pair._2(), pair._1()));
                // (u,v)(v,u)
                JavaPairRDD<Long, Long> bidirectionalEdges = undirectedEdges.union(reversedEdges)
                                .persist(StorageLevel.MEMORY_ONLY());
                // (u,u)
                JavaPairRDD<Long, Long> initialLabels = bidirectionalEdges
                                .mapToPair(edge -> new Tuple2<>(edge._1(), edge._1()))
                                .reduceByKey((a,b) -> a, NUM_PARTITIONS)
                                .persist(StorageLevel.MEMORY_ONLY());

                long edgeCount = undirectedEdges.count();
                long nodeCount = initialLabels.count();

                System.out.println("The number of unique nodes is: " + nodeCount);
                System.out.println("The number of unique edges is: " + edgeCount);

                // (node, component_label)
                JavaPairRDD<Long, Long> labeledComponents = labelNodes(initialLabels, bidirectionalEdges);
                // (label, frequency)
                JavaPairRDD<Long, Long> labelFrequencies = labeledComponents.mapToPair(tuple -> new Tuple2<>(tuple._2(), 1L))
                                .reduceByKey(Long::sum, NUM_PARTITIONS);
                // (label, frequency)
                Tuple2<Long, Long> mostFrequentLabel = labelFrequencies.reduce(
                                (tuple1, tuple2) -> tuple1._2() >= tuple2._2() ? tuple1 : tuple2);
                
                // (node, label)
                JavaPairRDD<Long, Long> largestConnectedComponent = labeledComponents.filter(tuple -> tuple._2().equals(mostFrequentLabel._1()));
                Long largestComponentEdgeCount = undirectedEdges.join(largestConnectedComponent).count();
                Long largestComponentNodeCount = mostFrequentLabel._2();

                System.out.println("The number of nodes in largest component: " + largestComponentNodeCount);
                System.out.println("The number of edges in largest component: " + largestComponentEdgeCount);
                
                // d(v)  ->  (node, degree)
                JavaPairRDD<Long, Long> degrees = bidirectionalEdges
                                .mapValues(value -> 1L)
                                .reduceByKey(Long::sum, NUM_PARTITIONS);
                
                // C(d(v), 2) = d(v)(d(v) - 1) / 2  ->  (node, number of triples at v)
                JavaPairRDD<Long, Long> triplesAtV = degrees
                                .mapValues(App::triplesAt)
                                .persist(StorageLevel.MEMORY_ONLY());
                
                // (node, (neighbor1, ... , neighborN))
                JavaPairRDD<Long, Iterable<Long>> nodeNeighbors = bidirectionalEdges.groupByKey(); //
                // ((neighbor1, neighbor2), node)
                JavaPairRDD<Tuple2<Long, Long>, Long> candidatePairs = nodeNeighbors
                                .flatMapToPair(tuple -> generateCandidates(tuple));
                // ((u,v), 1)
                JavaPairRDD<Tuple2<Long, Long>, Long> edgeSet = undirectedEdges
                                .mapToPair(edge -> new Tuple2<>(edge, 1L));
                // t(v)  ->  (node, sum)
                JavaPairRDD<Long, Long> numNeighborsConnected = candidatePairs
                                .join(edgeSet)
                                .mapToPair(tuple -> new Tuple2<>(tuple._2()._1(), tuple._2()._2()))
                                .reduceByKey(Long::sum, NUM_PARTITIONS)
                                .persist(StorageLevel.MEMORY_ONLY());
                
                long totalTriples = triplesAtV.values().reduce(Long::sum);
                long totalClosedTriples = numNeighborsConnected.values().reduce(Long::sum);

                double avgCv = computerAvgClusteringCoef(triplesAtV, numNeighborsConnected, nodeCount);
                long numTriangles = countTriangles(totalClosedTriples);
                double fractionClosedTriangles = computeFractionClosedTriangles(totalTriples, totalClosedTriples, numTriangles);

                System.out.println("Average Clustering Coefficient = " + avgCv);
                System.out.println("Number of Triangles = " + numTriangles);
                System.out.println("Fraction of Closed Triangles = " + fractionClosedTriangles);
                
                // (diameter, furthest_node)
                Tuple2<Long, Long> result1 = bfs(mostFrequentLabel._1(), sc, bidirectionalEdges);
                Tuple2<Long, Long> result2 = bfs(result1._2(), sc, bidirectionalEdges);
                
                System.out.println("This networks diameter (longest shortest path) = " + result2._1());
                
                long endTime = System.nanoTime();
                long durationInNanoseconds = endTime - startTime;
                long durationInMilliseconds = durationInNanoseconds / 1_000_000;
                System.out.println("Execution time: " + durationInMilliseconds + " ms");

                spark.stop();
        }

        public static JavaPairRDD<Long, Long> filterInput(JavaRDD<String> raw) {
                JavaRDD<String> data = raw.filter(line -> !line.startsWith("#"));
                JavaPairRDD<Long, Long> edgePairs = data.map(line -> line.split("\\s+"))
                                .mapToPair(App::orderNodes)
                                .distinct()
                                .filter(pair -> !pair._1().equals(pair._2()));

                return edgePairs;
        }

        public static Tuple2<Long, Long> orderNodes(String[] pair) {
                long node_a = Long.parseLong(pair[0]);
                long node_b = Long.parseLong(pair[1]);
                return node_a < node_b ? new Tuple2<>(node_a, node_b) : new Tuple2<>(node_b, node_a);
        }

        public static JavaPairRDD<Long, Long> labelNodes(JavaPairRDD<Long, Long> labels, JavaPairRDD<Long, Long> edges) {
                boolean changed = true;
                while (changed) {
                        JavaPairRDD<Long, Tuple2<Long, Long>> passedLabels = edges.join(labels);
                
                        JavaPairRDD<Long, Long> newLabels = passedLabels
                                        .mapToPair(tuple -> new Tuple2<>(tuple._2._1(), tuple._2._2()))
                                        .union(labels)
                                        .reduceByKey(Math::min, NUM_PARTITIONS)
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

                return labels;
        }

        public static boolean hasChanged(JavaPairRDD<Long, Long> labels, JavaPairRDD<Long, Long> newLabels) {
                JavaPairRDD<Long, Tuple2<Long, Long>> joinedLabels = labels.join(newLabels);
                JavaPairRDD<Long, Tuple2<Long, Long>> changedLabels = joinedLabels
                                .filter(t -> !t._2()._1().equals(t._2()._2()));
                return !changedLabels.isEmpty();
        }

        public static long triplesAt(long degree) {
                return degree * (degree -1) / 2;
        }

        public static Iterator<Tuple2<Tuple2<Long, Long>, Long>> generateCandidates(Tuple2<Long, Iterable<Long>> tuple) {
                List<Long> neighbors = new ArrayList<>();
                tuple._2().forEach(neighbors::add);
                Collections.sort(neighbors);
                List<Tuple2<Tuple2<Long, Long>, Long>> candidatePairs = new ArrayList<>();

                for (int i = 0; i < neighbors.size(); i++) {
                        for (int j = i + 1; j < neighbors.size(); j++) {
                                candidatePairs.add(
                                                new Tuple2<>(new Tuple2<>(neighbors.get(i), neighbors.get(j)),
                                                                tuple._1()));
                        }
                }

                return candidatePairs.iterator();
        }

        public static double computerAvgClusteringCoef(JavaPairRDD<Long, Long> triplesAtV, JavaPairRDD<Long, Long> numNeighborsConnected, Long nodeCount) {
                // (node, (C(dv), 2), t(v))
                JavaPairRDD<Long, Tuple2<Long, Optional<Long>>> joinedVariables = triplesAtV.leftOuterJoin(numNeighborsConnected);
                double sumCv = joinedVariables.mapToDouble(tuple -> computeClusteringCoef(tuple)).sum();
                return sumCv / nodeCount;
        }

        public static double computeClusteringCoef(Tuple2<Long, Tuple2<Long, Optional<Long>>> tuple) {
                long t_v = tuple._2()._2().orElse(0L);
                long triples = tuple._2()._1();
                return triples == 0 ? 0.0 : (double) t_v / triples;
        }

        public static long countTriangles(Long totalClosedTriples) {
                return totalClosedTriples / 3;
        }

        public static double computeFractionClosedTriangles(long totalTriples, Long totalClosedTriples, long numTriangles) {
                long totalOpenTriples = totalTriples - totalClosedTriples;
                return (double) numTriangles / (numTriangles + totalOpenTriples);
        }

        public static Tuple2<Long, Long> bfs(Long startingNode, JavaSparkContext sc, JavaPairRDD<Long, Long> edges) {
                List<Tuple2<Long, Long>> initial_row = Arrays.asList(new Tuple2<>(startingNode, 0L));
                JavaPairRDD<Long, Long> visited = sc.parallelizePairs(initial_row);
                JavaPairRDD<Long, Long> current = sc.parallelizePairs(initial_row);
                long level = 0;
                boolean searching = true;

                while (searching) {
                        JavaPairRDD<Long, Long> passedNeighbors = current.join(edges)
                                        .mapToPair(tuple -> new Tuple2<>(tuple._2()._2(), tuple._2()._1()))
                                        .distinct(NUM_PARTITIONS)
                                        .subtractByKey(visited);

                        if (!passedNeighbors.isEmpty()) {
                                level += 1;
                                final long currentLevel = level;
                                visited = visited.union(passedNeighbors.mapValues(oldLevel -> currentLevel));
                                current = passedNeighbors;
                        }
                        else {
                                break;
                        }
                }
                Long furthestNode = current.first()._1();
                return new Tuple2<Long, Long>(level, furthestNode);
        }
}
