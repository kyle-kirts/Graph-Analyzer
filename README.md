# Graph Analyzer (Introduction to Apache Spark)

This is a batch job application implemented in Java using Apache Spark. It computes statistics on a large undirected graph, connected or disconnected. Computed metrics include the total node and edge counts, the average clustering coefficient, the number of triangles and the fraction of closed triangles. It identifies individual components in the graph via a label propagation algorithm and reports the largest component's node/edge counts and diameter.

## Application Output
 
Output after running the application on the [DBLP co-authorship graph](https://snap.stanford.edu/data/com-DBLP.html). This is a large single connected component graph that maps a network of authors and papers they have co-authored.

```text
The number of unique nodes is: 317080
The number of unique edges is: 1049866
The number of nodes in largest component: 317080
The number of edges in largest component: 1049866
Average Clustering Coefficient = 0.6324308280637662
Number of Triangles = 2224385
Fraction of Closed Triangles = 0.3063766130023435
Largest connected component diameter (longest shortest path) = 23
Execution time: 105188 ms
```

## Running The Application
**Requirements:** Java 17, Maven, Spark 4.1.1

**Build:** 
```bash
mvn package 
```

**Run:** 
```bash
spark-submit --class com.colostate.app.GraphAnalyzer --master "local[*]" \
  target/graph-analyzer-1.0-SNAPSHOT.jar test_data/dblp_data.txt 
```

**Input Format:**

The application expects input files to be made up of rows where a row represents an edge pair separated by a whitespace delimiter. E.g row '1 2' indicating an edge between node 1 and node 2. Below is an example of a valid input representing a single connected component in a tree shape.

```text
#       1
#      / \
#     2   3
#    /     \
#   4       5
#            \
#             6
1 2
1 3
2 4
3 5
5 6
```