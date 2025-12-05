#!/bin/bash

# Source zsh profile to load environment variables
#source ~/.zshrc

# number of features
echo $1
echo $2
echo $3
echo $4

numFeat=$1
numTuple=$2
j=$3
model=$4

warmup="true"
MLSQLPROV="/home/hadoop/mlsqlprov"

# Spark Configuration
JAR_PATH="${MLSQLPROV}/examples/target/scala-2.10/spark-examples-1.6.1-hadoop2.4.0.jar" #jar path

MAIN_CLASS="org.apache.spark.examples.sql.rasql.RaSQLExperiments"

# File paths
INITIAL_MODEL="/user/hadoop/data/hourinitmodel${numFeat}.csv"
TRAIN_VCF="/user/hadoop/data/hourtrainvcf"${numFeat}

#NUM_EXECUTORS=35
#EXECUTOR_MEMORY="32G"
#EXECUTOR_CORES=4

NUM_EXECUTORS=35
EXECUTOR_MEMORY="32G"
EXECUTOR_CORES=4

#echo "bin/spark-submit --master yarn --deploy-mode client --num-executors ${NUM_EXECUTORS} --executor-memory ${EXECUTOR_MEMORY}
#  --executor-cores ${EXECUTOR_CORES} --class ${MAIN_CLASS} ${JAR_PATH} --warmup -t initial_model=${INITIAL_MODEL} -t trainvcf=${TRAIN_VCF}
#  -q 'WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model)
#  UNION (SELECT i.c, i.cf, i.p-0.1*gradient/${numTuple}.0, i.j+1 FROM
#  (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf
#  WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < ${j}),
#  predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY i, cf) AS YP FROM trainvp),
#  gradientProv AS (SELECT c, cf, p, j, i, v, y, 2*(YP-y)*v AS G0 FROM predictProv),
#  gradient AS (SELECT c, cf, p, j, i, v, y, G0, SUM(G0) OVER (PARTITION BY j, c, cf) AS gradient FROM gradientProv)
#  SELECT c, cf, p, j, i, v, y, G0, gradient FROM gradient) i) SELECT c, cf, p, j FROM model'"

echo "modeldata = ${INITIAL_MODEL}"
echo "data = ${TRAIN_VCF}"
echo "model = ${model}"

# Execute Spark submit
# for cluster --master yarn
# for local --master local
  bin/spark-submit \
  --master yarn \
  --deploy-mode client \
  --num-executors ${NUM_EXECUTORS} \
  --executor-memory ${EXECUTOR_MEMORY} \
  --executor-cores ${EXECUTOR_CORES} \
  --class "${MAIN_CLASS}" \
  ${JAR_PATH} \
  --warmup \
  -t initial_model="${INITIAL_MODEL}" \
  -t trainvcf="${TRAIN_VCF}" \
  -m "${model}" \
  -q "WITH recursive model (c, cf, mlatest AS p, mmax AS j) AS (SELECT c, cf, p, j FROM initial_model)
  UNION (SELECT i.c, i.cf, i.p-0.1*gradient/${numTuple}.0, i.j+1 FROM
  (WITH trainvp AS (SELECT trainvcf.c, trainvcf.cf, model.p, model.j, trainvcf.i, trainvcf.v, trainvcf.y FROM model, trainvcf
  WHERE trainvcf.c = model.c AND trainvcf.cf = model.cf AND model.j < ${j}),
  predictProv AS (SELECT c, cf, p, j, i, v, y, SUM(v * p) OVER (PARTITION BY i, cf) AS YP FROM trainvp),
  gradientProv AS (SELECT c, cf, p, j, i, v, y, 2*(YP-y)*v AS G0 FROM predictProv),
  gradient AS (SELECT c, cf, p, j, i, v, y, G0, SUM(G0) OVER (PARTITION BY j, c, cf) AS gradient FROM gradientProv)
  SELECT c, cf, p, j, i, v, y, G0, gradient FROM gradient) i) SELECT c, cf, p, j FROM model"

#bin/spark-submit --master yarn --deploy-mode client --num-executors 35 --executor-memory 32G --executor-cores 4

echo "Spark job completed"
