#!/usr/bin/env bash

#numFeats=("3F" "6F" "9F") #"12F" "13F")
#numTuples=("52137" "104274" "156411") #"208548" "225927")

numFeats=("3F") #"6F" "9F" "12F")
numTuples=("52137") #"104274" "156411" "208548")
jiter=("10" "50")

# Iterate through indices
for i in "${!numFeats[@]}"; 
do #get all indices
    numFeat="${numFeats[i]}"
    numTuple="${numTuples[i]}"

    for j in "${jiter[@]}";
    do
        echo "Evaluation for ${numFeat} with J < ${j} and ${numTuple} tuples begin"
        ./mlsqlprov.sh "$numFeat" "$numTuple" "${j}"
        echo "$numFeat with J < ${j} and ${numTuple} tuples completed"

        #echo "Cleaning up Spark/YARN temporary resources..."
        # Remove Spark temp directories
        #rm -rf /tmp/spark-* /tmp/hive /tmp/*spark*
        #sleep 5

        # Kill any lingering YARN apps
        #yarn application -list 2>/dev/null | grep "application_" | awk '{print $1}' | xargs -r yarn application -kill
        #echo "Cleanup complete for $numFeat"
    done

    #if i < ${#numFeats[@]} - 1:
    #then
    #stop-yarn.sh
    #sleep 3
    #start-yarn.sh
    #echo "YARN has been restarted."
    #fi

done
