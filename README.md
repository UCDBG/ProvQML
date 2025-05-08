# eRaSQL on Spark 1.6.1 with Hive Support
## Reproduction

----
*Paper Link: * 


This work is a reproduction of the above publication (eRaSQL)

 
---
## eRaSQL
**eRaSQL**  is a system that extends **SparkSQL** with recursive aggregation enabling it to parse recursive SQL queries, 
especially useful for machine learning algorithms, graph algorithms and data mining. 
The implementation is based on the Algorithm, described in the paper. Furthermore, it leverages the advantages of PreM aggregation functions in order to reduce the size of
the intermediate data by applying the aggregation in a non-stratified way.

This is a forked repository of BigDatalog + a RaSQL extension. 
BigDatalog is a very similar tool designed to execute Datalog queries over distributed datasets while RaSQL supports recursion in aggregation in a Spark distributed platform.


 ## Build
Before building for the first time, run the following to install the front-end compiler into the maven's local repository. This is required in order to build BigDatalog:

    $ build/mvn install:install-file -Dfile=datalog/lib/DeALS-0.6.jar -DgroupId=DeALS -DartifactId=DeALS -Dversion=0.6 -Dpackaging=jar

Then build Spark with Hive Support (see ["Building Spark"](https://archive.apache.org/dist/spark/docs/1.6.0/building-spark.html)). i.e. run

    $ build/mvn -Pyarn -Phadoop-2.4 -Dhadoop.version=2.4.0 -Phive -Phive-thriftserver -DskipTests package
    

## Execution

You can execute a machine learning algorithm using eRaSQL by running

    $ bin/spark-submit --master < spark-master >  --class org.apache.spark.examples.sql.rasql.RaSQLExperiments  examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.2.0.jar  -g /path/to/graph  -q < query> 
    
In more details the available flags are the following:

- -g path/to/graph: specify the path to the input graph
- -p P: to re-partition your data (optional)
- -v V: to specify the id of the initial vertex (in case of SSSP, REACH, etc) (optional, default=1)
- -q QUERY: to specify the input query, for instance  

        -q "WITH recursive cpaths (Dst, sum() AS Cnt) AS (SELECT 1, 1) \
            UNION (SELECT edge.Dst, cpaths.Cnt FROM cpaths, edge \
            WHERE cpaths.Dst = edge.Src) SELECT Dst, Cnt FROM cpaths"
            
    - Some pre-defined queries are 
        
        - `-q CC`: for counting the connected components 
        - `-q SSSP`: for Single-Source Shortest Paths
        - `-q REACH`: for REACH

Using the same flags you can execute the GraphX by running 
    
    $ bin/spark-submit --master < spark-master >  --class org.apache.spark.examples.sql.rasql.GraphXExperiments  examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.2.0.jar  -g /path/to/graph  -q < query> 


## Performance

In order to evaluate the performance of my implementation of RaSQL, I compared it with BigDatalog and GraphX which is component
of Spark for parallel graph computations. For input datasets, I generated graphs using the [PaRMAT](https://github.com/farkhor/PaRMAT) graph generator, containing
millions of vertices and edges. As queries I examined three very popular graph algorithms

- Connected Components (CC): Finds all the connected components of a graph
- Single-Source Shortest Paths (SSSP): Finds the shortest paths to all reachable vertices given an input source
- REACH: Finds the reachable nodes from a given source (performs a Depth First Search)

The results are presented in the following Figure. As you can see RaSQL outperforms most of the time its competitors.


![alt text](https://github.com/GiorgosMandi/RaSQL-Reproduction/blob/master/results.png)
 