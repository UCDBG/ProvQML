## ProvQML  on Spark with Hive Support
## Reproduction

----
*Paper Link: *


This work is a reproduction of the above publication (ProvQML)

 
---
## ProvQML
**ProvQML**  is a system that extends **SparkSQL** with recursive aggregation enabling it to parse recursive SQL queries,
especially useful for machine learning algorithms.
The implementation is based on the Algorithm, described in the paper. Furthermore, it leverages the advantages of PreM aggregation functions in order to reduce the size of
the intermediate data by applying the aggregation in a non-stratified way.

This is a forked repository of RaSQL+ a ProvSQL extension.
RaSQL supports recursion in aggregation in a Spark distributed platform which is a forked repository of BigDatalog, while provqml has configs to support machine learning queries.

## Set SPARK_HOME
Ensure that SPARK_HOME is set to the path of the provqml directory.

## Build
If building for the first time, run the code below to install the front-end compiler into the maven's local repository. This is required in order to build BigDatalog:

    $ build/mvn install:install-file -Dfile=datalog/lib/DeALS-0.6.jar -DgroupId=DeALS -DartifactId=DeALS -Dversion=0.6 -Dpackaging=jar

Next, build Spark with Hive Support (see ["Building Spark"](https://archive.apache.org/dist/spark/docs/1.6.0/building-spark.html)). i.e. run

    $ build/mvn -Pyarn -Phadoop-2.4 -Dhadoop.version=2.4.0 -Phive -Phive-thriftserver -DskipTests package

-q 'WITH recursive model (c, cf, mlatest as YP, mlatest as GI, mlatest as gradient, mlatest AS p, mmax AS j) AS (SELECT c, cf, YP, GI, gradient, p, j FROM initial_model
) UNION (SELECT x.c, x.cf, x.YP, x.GI, x.gradient, x.p-0.1*gradient/6, x.j+1 FROM (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.YP, model.GI, model.gradient, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < 2), predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY j, i, cf) AS YP FROM trainvp) SELECT c, cf, p, j, i, v, y, YP, 2*(YP-y)*v AS GI, SUM(2*(YP - y)*v) OVER (PARTITION BY j, c, cf) AS gradient FROM predictProv) x) SELECT c, cf, YP, GI, gradient, p, j FROM model'



## Execution
You can execute a machine learning algorithm using ProvQML by running

# run to make bash script executable
    chmod +x mlsqlprov.sh 
    chmod +x run-tests.sh 

# execute bash script
    ./run-tests.sh

# script contains the executable command
    $ bin/spark-submit --master < spark-master >  --class org.apache.spark.examples.sql.rasql.RaSQLExperiments  examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.2.0.jar  -g /path/to/graph  -q < query> 

# example to run
bin/spark-submit --master local --class org.apache.spark.examples.sql.rasql.RaSQLExperiments 
-q 'WITH recursive model (c, cf, mlatest as YP, mlatest as G0, mlatest as gradient, mlatest AS p, mmax AS j) AS (SELECT c, cf, YP,G0, gradient, p, j FROM initial_model) 
UNION (SELECT x.c, x.cf, x.YP, x.G0, x.gradient, x.p-0.1*gradient/6, x.j+1 FROM 
(WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.YP, model.G0, model.gradient, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf 
WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < 2), 
predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY j, i, cf) AS YP FROM trainvp) 
SELECT c, cf, p, j, i, v, y, YP, 2*(YP-y)*v AS G0, SUM(2*(YP - y)*v) OVER (PARTITION BY j, c, cf) AS gradient FROM predictProv) x) 
SELECT c, cf, YP, G0, gradient, p, j FROM model'


**In more details the available flags are the following:**

for multiple input file path
- **-t filename1=path to file/filename1.csv -t filename2=path to file/filename2.csv**
  bin/spark-submit --master local --class org.apache.spark.examples.sql.rasql.RaSQLExperiments
- /Users/username/Documents/provqml/examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.4.0.jar
- -t edge=/Users/username/Documents/provqml/graphx/data/edge.csv  -
- t initial_data=/Users/username/Documents/provqml/graphx/data/initial_data.csv
- -q  "WITH RECURSIVE cpaths (Dst, Dstt, mmax AS Cnt) AS (SELECT Dst, Dstt, Cnt FROM initial_data) UNION (SELECT edge.Dst, edge.Dstt, cpaths.Cnt FROM cpaths, edge WHERE cpaths.Dst = edge.Src) SELECT Dst, Dstt, Cnt FROM cpaths"


- -g path/to/graph: single input file path
- -p P: to re-partition your data (optional)
  - -v V: to specify the id of the initial vertex (in case of SSSP, REACH, etc) (optional, default=1)
    - -q QUERY: to specify the input query, for instance


    - Some pre-defined queries are 
        - `-q CC`: for counting the connected components 
        - `-q SSSP`: for Single-Source Shortest Paths
        - `-q REACH`: for REACH
