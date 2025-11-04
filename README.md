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
- t initial_data=/Users/username/Documents/mlsqlprov-b/graphx/data/initial_data.csv
- -q  "WITH RECURSIVE cpaths (Dst, Dstt, mmax AS Cnt) AS (SELECT Dst, Dstt, Cnt FROM initial_data) UNION (SELECT edge.Dst, edge.Dstt, cpaths.Cnt FROM cpaths, edge WHERE cpaths.Dst = edge.Src) SELECT Dst, Dstt, Cnt FROM cpaths"


- -g path/to/graph: single input file path
- -p P: to re-partition your data (optional)
  - -v V: to specify the id of the initial vertex (in case of SSSP, REACH, etc) (optional, default=1)
    - -q QUERY: to specify the input query, for instance

                Sample Input Queries: 
    
                Linear Regression
                 -q "WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) \
                  UNION (SELECT i.c, i.cf, i.p-0.1*gradient/n.0, i.j+1 \
                  FROM (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < 2), \
                  predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY i, cf) AS YP FROM trainvp), \
                  gradientProv AS (SELECT c, cf, p, j, i, v, y, 2*(YP-y)*v AS G0 FROM predictProv), \
                  gradient AS (SELECT c, cf, p, j, i, v, y, G0, SUM(G0) OVER (PARTITION BY j, c, cf) AS gradient FROM gradientProv) \
                  SELECT c, cf, p, j, i, v, y, G0, gradient FROM gradient) i) \
                  SELECT c, cf, p, j FROM model"


              Lasso Regression 1.0 *SIGN(p) -> regularization
              Ridge Regression 1.0*p -> regularization
                                      Has Regularization
                 -q "WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) \
                  UNION (SELECT i.c, i.cf, i.p-0.1*((gradient/6.0) + regularization), i.j+1 \
                  FROM (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < 2), \
                  predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY i, cf) AS YP FROM trainvp), \
                  gradientProv AS (SELECT c, cf, p, j, i, v, y, 2*(YP-y)*v AS G0 FROM predictProv), \
                  gradient AS (SELECT c, cf, p, j, i, v, y, G0, SUM(G0) OVER (PARTITION BY j, c, cf) AS gradient FROM gradientProv) \
                  SELECT c, cf, p, j, i, v, y, G0, gradient FROM gradient) i) \
                  SELECT c, cf, p, j FROM model"
    

                Logistic Regression - Predict and Gradient computations changed
                    bin/spark-submit --master local --class org.apache.spark.examples.sql.rasql.RaSQLExperiments\
                    /Users/username/Documents/mlsqlprov/examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.4.0.jar \ 
                    -t initial_model=/Users/username/Documents/mlsqlprov/graphx/data/initmodelcredit.csv \
                    -t trainvcf=/Users/username/Documents/mlsqlprov/graphx/data/trainvcfcredit \
                    -q 'WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION \
                    (SELECT i.c, i.cf, i.p-0.1*gradient/n.0, i.j+1 FROM (WITH trainvp AS \
                    (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < 33), \
                    predictProv AS (SELECT c, cf, p, j, i, v, y, 1.0 / (1.0 + EXP(-LEAST(GREATEST(SUM(v * p) OVER (PARTITION BY i, cf), -250), 250))) AS YP FROM trainvp), \
                    gradientProv AS (SELECT c, cf, p, j, i, v, y, (YP - y)*v AS G0 FROM predictProv), \
                    gradient AS (SELECT c, cf, p, j, i, v, y, G0, SUM(G0) OVER (PARTITION BY j, c, cf) AS gradient FROM gradientProv) \
                    SELECT c, cf, p, j, i, v, y, G0, gradient FROM gradient) i) \
                    SELECT c, cf, p, j FROM model'

                SVM (regularization λ+p -> 1.0+p)
                        Has Regularization
                        Gradient computation changed
                   -q 'WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION \
                    (SELECT i.c, i.cf, i.p-0.1*((gradient/n.0) + 1.0*p), i.j+1 FROM (WITH trainvp AS \
                    (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < 10), \
                    predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY i, cf) AS YP  FROM trainvp), \
                    gradientProv AS (SELECT c, cf, p, j, i, v, y, CASE WHEN y * YP < 1 THEN -y * v ELSE 0 END AS G0 FROM predictProv), \
                    gradient AS (SELECT c, cf, p, j, i, v, y, G0, SUM(G0) OVER (PARTITION BY j, c, cf) AS gradient FROM gradientProv) \
                    SELECT c, cf, p, j, i, v, y, G0, gradient FROM gradient) i) \
                    SELECT c, cf, p, j FROM model'



              

                  Others
                  -q "WITH recursive cpaths (Dst, Dstt, mlatest AS p, mmax AS Max) AS (SELECT Dst, Dstt, p, Max FROM initial_data2) \
                      UNION (SELECT edge3.Dst, edge3.Dstt, cpaths.p+1, cpaths.Max+1 FROM cpaths, edge3 WHERE cpaths.Dst = edge3.Src AND cpaths.Max < 5) SELECT Dst, Dstt, p, Max FROM cpaths"

                    -q "WITH recursive cpaths (Dst, mmax AS Cnt) AS (SELECT 1, 1) \
                        UNION (SELECT edge.Dst, cpaths.Cnt FROM cpaths, edge \
                        WHERE cpaths.Dst = edge.Src) SELECT Dst AS DistanceX, Cnt AS CountX FROM cpaths" 



    - Some pre-defined queries are 
        - `-q CC`: for counting the connected components 
        - `-q SSSP`: for Single-Source Shortest Paths
        - `-q REACH`: for REACH

Using the same flags you can execute the GraphX by running

    $ bin/spark-submit --master < spark-master >  --class org.apache.spark.examples.sql.rasql.GraphXExperiments  examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.2.0.jar  -g /path/to/graph  -q < query> 
