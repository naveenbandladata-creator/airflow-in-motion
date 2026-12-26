#!/bin/sh
# send_match.sh 2026-05-31 : puts one message in the letterbox "matches"
echo "{\"day\": \"$1\"}" | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic matches && echo "sent: $1"
