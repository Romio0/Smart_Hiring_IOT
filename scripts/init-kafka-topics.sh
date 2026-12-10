set -e

BOOTSTRAP_SERVER="${1:-localhost:9092}"

KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

echo "Initializing Kafka topics..."

create_topic() {
    local topic_name=$1
    local partitions=$2

    echo "Creating topic: $topic_name"

    docker compose --env-file .env -f infra/docker-compose.yml exec -T kafka \
        "$KAFKA_TOPICS" \
        --create \
        --if-not-exists \
        --topic "$topic_name" \
        --partitions "$partitions" \
        --replication-factor 1 \
        --bootstrap-server kafka:29092
}

create_topic applications 24
create_topic rescore 1

echo ""
echo "Kafka topics initialized successfully!"

docker compose --env-file .env -f infra/docker-compose.yml exec -T kafka \
    "$KAFKA_TOPICS" \
    --list \
    --bootstrap-server kafka:29092
