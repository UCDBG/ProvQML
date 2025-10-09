#!/usr/bin/env bash

for numFeat in "3F" "6F" "9F" "12F"; do 
    echo "Evaluation for $numFeat begins"
        ./mlsqlprov.sh $numFeat
    echo "$numFeat completed"
done


