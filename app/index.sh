#!/bin/bash
# index.sh

INPUT_DIR=${1:-/input/data}

# Call MapReduce 
bash create_index.sh $INPUT_DIR

# Calling the load into the database
bash store_index.sh
