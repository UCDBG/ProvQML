## mlSQLProv  on Spark 1.6.1 with Hive Support
## Reproduction

----
*Paper Link: *


This work is a reproduction of the above publication (mlSQLProv)

 
---
## mlSQLProv
**mlSQLProv**  is a system that extends **SparkSQL** with recursive aggregation enabling it to parse recursive SQL queries,
especially useful for machine learning algorithms, graph algorithms and data mining.
The implementation is based on the Algorithm, described in the paper. Furthermore, it leverages the advantages of PreM aggregation functions in order to reduce the size of
the intermediate data by applying the aggregation in a non-stratified way.

This is a forked repository of RaSQL+ a mlSQLProv extension.
RaSQL supports recursion in aggregation in a Spark distributed platform which is a forked repository of BigDatalog, while mlSQLProv has configs to support machine learning queries

## Set SPARK_HOME
Ensure that SPARK_HOME is set to the path of the mlsqlprov directory.

## Build
If building for the first time, run the code below to install the front-end compiler into the maven's local repository. This is required in order to build BigDatalog:

    $ build/mvn install:install-file -Dfile=datalog/lib/DeALS-0.6.jar -DgroupId=DeALS -DartifactId=DeALS -Dversion=0.6 -Dpackaging=jar

Next, build Spark with Hive Support (see ["Building Spark"](https://archive.apache.org/dist/spark/docs/1.6.0/building-spark.html)). i.e. run

    $ build/mvn -Pyarn -Phadoop-2.4 -Dhadoop.version=2.4.0 -Phive -Phive-thriftserver -DskipTests package


## Execution
You can execute a machine learning algorithm using mlSQLProv by running

# run to make bash script executable
    chmod +x mlsqlprov.sh 
    chmod +x run-tests.sh 

# execute bash script
    ./run-tests.sh

# script contains the executable command
    $ bin/spark-submit --master < spark-master >  --class org.apache.spark.examples.sql.rasql.RaSQLExperiments  examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.2.0.jar  -g /path/to/graph  -q < query> 


**In more details the available flags are the following:**

for multiple input file path
- **-t filename1=path to file/filename1.csv -t filename2=path to file/filename2.csv**
  bin/spark-submit --master local --class org.apache.spark.examples.sql.rasql.RaSQLExperiments
- /Users/username/Documents/mlsqlprov-b/examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.4.0.jar
- -t edge=/Users/username/Documents/mlsqlprov-b/graphx/data/edge.csv  -
- t initial_data=/Users/nkechiakinwale/Documents/mlsqlprov-b/graphx/data/initial_data.csv
- -q  "WITH RECURSIVE cpaths (Dst, Dstt, mmax AS Cnt) AS (SELECT Dst, Dstt, Cnt FROM initial_data) UNION (SELECT edge.Dst, edge.Dstt, cpaths.Cnt FROM cpaths, edge WHERE cpaths.Dst = edge.Src) SELECT Dst, Dstt, Cnt FROM cpaths"


- -g path/to/graph: single input file path
- -p P: to re-partition your data (optional)
- -v V: to specify the id of the initial vertex (in case of SSSP, REACH, etc) (optional, default=1)
- -q QUERY: to specify the input query, for instance

              Sample Input Queries: 
              -q "WITH recursive cpaths (Dst, Dstt, mlatest AS p, mmax AS Max) AS (SELECT Dst, Dstt, p, Max FROM initial_data2) \
                  UNION (SELECT edge3.Dst, edge3.Dstt, cpaths.p+1, cpaths.Max+1 FROM cpaths, edge3 WHERE cpaths.Dst = edge3.Src AND cpaths.Max < 5) SELECT Dst, Dstt, p, Max FROM cpaths"

              -q "WITH recursive cpaths (Dst, Dstt, mlatest AS p, mmax AS Max) AS (SELECT Dst, Dstt, p, Max FROM initial_data) \
                  UNION (SELECT i.Dst, i.Dstt, i.p+1, i.Max+1 FROM (WITH trainv AS (SELECT edge.Dst, edge.Dstt, cpaths.p, cpaths.Max FROM cpaths, edge WHERE cpaths.Dst = edge.Src AND cpaths.Max < 5.0),\
                  predictProv AS (SELECT trainv.Dst, trainv.Dstt, trainv.p, trainv.Max FROM trainv), gradientProv AS (SELECT predictProv.Dst, predictProv.Dstt, predictProv.p, predictProv.Max FROM predictProv),\
                  gradient AS (SELECT Dst, Dstt, p, Max FROM gradientProv) SELECT Dst, Dstt, p, Max FROM gradient) i) \
                  SELECT Dst, Dstt, p, Max FROM cpaths

                -q "WITH recursive cpaths (Dst, mmax AS Cnt) AS (SELECT 1, 1) \
                    UNION (SELECT edge.Dst, cpaths.Cnt FROM cpaths, edge \
                    WHERE cpaths.Dst = edge.Src) SELECT Dst AS DistanceX, Cnt AS CountX FROM cpaths" 


              -q "WITH recursive cpaths (Dst, mmax AS Cnt) AS (SELECT 1, 1) \ 
                  UNION (SELECT z.Dst, z.Cnt FROM \
                  (WITH e AS (SELECT edge.Dst, cpaths.Cnt FROM cpaths, edge WHERE cpaths.Dst = edge.Src), \
                  f AS (SELECT Dst, Cnt from e), g AS (SELECT Dst, Cnt from f), \
                  h AS (SELECT Dst, Cnt from g) SELECT Dst, Cnt FROM h)\
                  z) \
                  SELECT Dst AS DistanceX, Cnt AS CountX FROM cpaths WHERE Dst > 1 ORDER BY Dst"
    

               -q  "WITH recursive cpaths (Dst, Dummy, mmax AS Cnt) AS (SELECT 1,1,1) \
                    UNION (SELECT edge.Dst, edge.Dummy, cpaths.Cnt FROM cpaths, edge WHERE cpaths.Dst = edge.Src) \
                    SELECT Dst AS DistanceX, Dummy AS DummyX, Cnt AS CountX FROM cpaths" 



    - Some pre-defined queries are 
        - `-q CC`: for counting the connected components 
        - `-q SSSP`: for Single-Source Shortest Paths
        - `-q REACH`: for REACH

Using the same flags you can execute the GraphX by running

    $ bin/spark-submit --master < spark-master >  --class org.apache.spark.examples.sql.rasql.GraphXExperiments  examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.2.0.jar  -g /path/to/graph  -q < query> 
