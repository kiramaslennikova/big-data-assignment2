#!/bin/bash
# app.sh

# Start ssh server
service ssh restart 

# Start the services
bash start-services.sh

sleep 30

# Creating a virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install any packages
pip install -r requirements.txt  

# Package the virtual env.
venv-pack -o .venv.tar.gz

# Collect data
bash prepare_data.sh

sleep 30

# Run the indexer
bash index.sh

sleep 30

# Run the ranker
bash search.sh "is a song written by"
