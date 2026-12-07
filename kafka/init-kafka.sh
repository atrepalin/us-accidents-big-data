#!/bin/bash

/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic data_stream \
  --partitions 3 \
  --replication-factor 1