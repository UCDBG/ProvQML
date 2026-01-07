#!/bin/bash

# Source zsh profile to load environment variables
#source ~/.zshrc

# number of features
echo $1
echo $2
echo $3
echo $4
echo $5

initmodel=$1
traindata=$2
numTuple=$3
j=$4
model=$5

warmup="true"
MLSQLPROV="/Users/shek21/ResearchApps/mlsqlprov"

# Spark Configuration
JAR_PATH="${MLSQLPROV}/examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.4.0.jar" #jar path

MAIN_CLASS="org.apache.spark.examples.sql.rasql.RaSQLExperiments"

# File paths
#INITIAL_MODEL="${MLSQLPROV}/graphx/data/${initmodel}.csv" #update file path
#TRAIN_V="${MLSQLPROV}/graphx/data/${traindata}.csv"  #update file path
INITIAL_MODEL="${MLSQLPROV}/graphx/data/${initmodel}"
TRAIN_V="${MLSQLPROV}/graphx/data/${traindata}"

#NUM_EXECUTORS=35
#EXECUTOR_MEMORY="32G"
#EXECUTOR_CORES=4

echo "modeldata = ${INITIAL_MODEL}"
echo "data = ${TRAIN_V}"
echo "model = ${model}"

bgdlr="WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION (SELECT i.c, i.cf, i.p-0.01*gradient/${numTuple}.0, i.j+1 FROM (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM /*+ BROADCAST(model) */ model, trainvcf WHERE model.c = trainvcf.c AND model.cf = trainvcf.cf AND model.j < ${j}), predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY i, cf) AS YP FROM trainvp), gradientProv AS (SELECT c, cf, p, j, i, v, y, 2*(YP-y)*v AS G0 FROM predictProv), gradient AS (SELECT c, cf, p, j, i, v, y, G0, SUM(G0) OVER (PARTITION BY j, c, cf) AS gradient FROM gradientProv) SELECT c, cf, p, j, i, v, y, G0, gradient FROM gradient) i) SELECT c, cf, p, j FROM model"

bgdlrsimp="WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION (SELECT i.c, i.cf, i.p-0.01*gradient/${numTuple}, i.j+1 FROM (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < ${j}), predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY i, cf) AS YP FROM trainvp) SELECT c, cf, p, j, i, v, y, 2*(YP-y)*v AS G0, SUM(2*(YP-y)*v) OVER (PARTITION BY j, c, cf) AS gradient FROM predictProv) i) SELECT c, cf, p, j FROM model"

bgdlrsimp2="WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION (SELECT i.c, i.cf, i.p-0.01*gradient/${numTuple}, i.j+1 FROM (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y, SUM(trainvcf.v * model.p) OVER (PARTITION BY trainvcf.i, trainvcf.cf) AS YP FROM /*+ BROADCAST(model) */ model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < ${j}) SELECT c, cf, p, j, i, v, y, 2*(YP-y)*v AS G0, SUM(2*(YP-y)*v) OVER (PARTITION BY j, c, cf) AS gradient FROM trainvp) i) SELECT c, cf, p, j FROM model"

bgdlrsimp3="WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION (SELECT i.c, i.cf, i.p-0.01*gradient/${numTuple}, i.j+1 FROM (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y, SUM(trainvcf.v * model.p) OVER (PARTITION BY trainvcf.i, trainvcf.cf) AS YP FROM /*+ BROADCAST(model) */ model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < ${j}) SELECT c, cf, p, j, SUM(2*(YP-y)*v) AS gradient FROM trainvp GROUP BY c, cf, p, j) i) SELECT c, cf, p, j FROM model"

bgdlrsimpopt="WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION (SELECT i.c, i.cf, i.p-0.01*(2*(i.p*i.A-i.B))/${numTuple}, i.j+1 FROM (WITH trainv AS (SELECT c, cf, SUM(v * v) AS A, SUM(y * v) AS B FROM trainvcf GROUP BY c, cf) SELECT model.c, model.cf, model.j, model.p, trainv.A, trainv.B FROM model, trainv WHERE model.c = trainv.c AND model.cf = trainv.cf AND model.j < ${j}) i) SELECT c, cf, p, j FROM model"

bgdlrsimpopttest="WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION (SELECT i.c, i.cf, i.p-0.01*gradient/${numTuple}, i.j+1 FROM (WITH trainvp AS (SELECT model.c, model.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < ${j}), predict AS (SELECT i, SUM(v*p) AS YP FROM trainvp GROUP BY i) SELECT c, cf, p, j, 2*(YP-y)*v AS G0, SUM(2*(YP-y)*v) OVER (PARTITION BY j, c, cf) AS gradient FROM trainvp, predict WHERE trainvp.i = predict.i) i) SELECT c, cf, p, j FROM model"

bgdlrsimpopttest2="WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION (SELECT i.c, i.cf, i.p-0.01*gradient/${numTuple}, i.j+1 FROM (WITH trainvp AS (SELECT model.c, model.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < ${j}), predict AS (SELECT i, MAX(j) AS mj, SUM(v*p) AS YP FROM trainvp GROUP BY i) SELECT c, cf, j, MAX(p) AS p, SUM(2*(YP-y)*v) AS gradient FROM trainvp, predict WHERE trainvp.i = predict.i AND trainvp.j = predict.mj GROUP BY c, cf, j) i) SELECT c, cf, p, j FROM model"

bgdlrsimpopttest3="WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model) UNION (SELECT i.c, i.cf, i.p-0.01*gradient/${numTuple}.0, i.j+1 FROM (WITH trainvp AS (SELECT /*+ BROADCAST(model) */ trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < ${j}), predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY i, cf) AS YP FROM trainvp) SELECT c, cf, j, MAX(p) AS p, SUM(2*(YP-y)*v) AS gradient FROM predictProv GROUP BY c, cf, j) i) SELECT c, cf, p, j FROM model"


# Execute Spark submit
# for cluster --master yarn
# for local --master local
  bin/spark-submit \
  --master local \
  --class ${MAIN_CLASS} \
  --conf spark.locality.wait=0s \
  --conf spark.ui.showConsoleProgress=false \
  --conf spark.driver.maxResultSize=16g \
  --conf spark.driver.memory=30g \
  --conf spark.executor.memory=30g \
  ${JAR_PATH} \
  --warmup \
  -t initial_model=${INITIAL_MODEL} \
  -t trainvcf=${TRAIN_V} \
  -m "${model}" \
  -q "${!model}"

echo "Spark job completed"
