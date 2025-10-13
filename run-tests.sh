#!/usr/bin/env bash

#numFeats=("2F" "3F")
#numTuples=(6 12)

numFeats=("3F" "6F" "9F" "12F" "13F")
numTuples=("52137" "104274" "156411" "208548" "225927")

# Iterate through indices
for i in "${!numFeats[@]}"; do #get all indices
    numFeat="${numFeats[i]}"
    numTuple="${numTuples[i]}"

    echo "Evaluation for $numFeat with $numTuple tuples begins"
    ./mlsqlprov.sh "$numFeat" "$numTuple"
    echo "$numFeat with $numTuple tuples completed"
done
