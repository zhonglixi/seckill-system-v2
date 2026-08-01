#!/bin/bash


echo "waiting kafka..."


sleep 10


echo "creating topic"


/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--create \
--if-not-exists \
--topic order-topic \
--partitions 4 \
--replication-factor 1



/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--create \
--if-not-exists \
--topic order-retry-topic \
--partitions 4 \
--replication-factor 1



/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--create \
--if-not-exists \
--topic order-dlq-topic \
--partitions 1 \
--replication-factor 1



echo "verify topic"


/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--list