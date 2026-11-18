#!/bin/bash
set -e

echo "Waiting for Kafka..."
sleep 30

cat >/tmp/admin.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="${KAFKA_ADMIN_PASSWORD}";
EOF

cd /opt/kafka

# consumer: read every topic, use any consumer group
bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --command-config /tmp/admin.properties \
  --add \
  --allow-principal User:consumer \
  --operation READ \
  --group '*'

bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --command-config /tmp/admin.properties \
  --add \
  --allow-principal User:consumer \
  --operation DESCRIBE \
  --operation CREATE \
  --cluster

bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --command-config /tmp/admin.properties \
  --add \
  --allow-principal User:consumer \
  --operation DESCRIBE \
  --operation READ \
  --topic '*'

# publisher (the Aegean DPP VOs): create topics and write to aegean-product-* topics
bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --command-config /tmp/admin.properties \
  --add \
  --allow-principal User:publisher \
  --operation DESCRIBE \
  --operation CREATE \
  --cluster

bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --command-config /tmp/admin.properties \
  --add \
  --allow-principal User:publisher \
  --operation DESCRIBE \
  --operation WRITE \
  --topic 'aegean-product-' \
  --resource-pattern-type PREFIXED

echo "ACLs created"
