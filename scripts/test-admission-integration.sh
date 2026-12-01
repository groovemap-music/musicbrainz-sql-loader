#!/usr/bin/env bash
set -euo pipefail

postgres_image="postgres:19-alpine@sha256:cac45fb483caee3668946088a1c0532db89d5285c28dbfeac889b4068296e06f"
rabbitmq_image="${RABBITMQ_INTEGRATION_IMAGE:-rabbitmq:4-management@sha256:c200fd496482cda18c412be4e6f244830e1e75949b8cf5f0e887cea9ea456109}"
postgres_container="musicbrainz-admission-postgres-$$"
rabbitmq_container="musicbrainz-admission-rabbitmq-$$"
config_dir="$(mktemp -d)"

# Runs on success and failure. `--volumes` takes the anonymous volumes the PostgreSQL and
# RabbitMQ images declare with each container; without it every run leaves two behind.
# Only volumes mounted on this script's own containers are named, checked and removed.
cleanup() {
    local owned_volumes leaked_volumes volume
    owned_volumes="$(docker inspect \
        -f '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{end}}{{end}}' \
        "${postgres_container}" "${rabbitmq_container}" 2>/dev/null || true)"
    docker rm --force --volumes "${postgres_container}" "${rabbitmq_container}" >/dev/null 2>&1 || true
    rm -rf "${config_dir}"

    # Check: none of the volumes this run owned may survive the run.
    leaked_volumes=""
    for volume in ${owned_volumes}; do
        if docker volume inspect "${volume}" >/dev/null 2>&1; then
            leaked_volumes="${leaked_volumes} ${volume}"
        fi
    done
    if [[ -n "${leaked_volumes}" ]]; then
        echo "Admission lane left anonymous volumes behind:${leaked_volumes}" >&2
        exit 1
    fi
}
trap cleanup EXIT

if ! command -v docker >/dev/null 2>&1; then
    echo "Docker is required for the owned admission integration lane" >&2
    exit 1
fi

# Deny global QoS in the disposable broker so any accidental global QoS call fails.
cat >"${config_dir}/rabbitmq.conf" <<'EOF'
deprecated_features.permit.global_qos = false
EOF

docker run --detach \
    --name "${postgres_container}" \
    --env POSTGRES_PASSWORD=integration-test \
    --publish 127.0.0.1::5432 \
    --rm \
    "${postgres_image}" >/dev/null

docker create \
    --name "${rabbitmq_container}" \
    --publish 127.0.0.1::5672 \
    "${rabbitmq_image}" >/dev/null
docker cp "${config_dir}/rabbitmq.conf" "${rabbitmq_container}:/etc/rabbitmq/rabbitmq.conf"
docker start "${rabbitmq_container}" >/dev/null

ready="false"
for _attempt in $(seq 1 60); do
    if docker exec "${postgres_container}" pg_isready --quiet --username postgres && \
       docker exec --user rabbitmq "${rabbitmq_container}" rabbitmq-diagnostics -q ping && \
       docker exec --user rabbitmq "${rabbitmq_container}" rabbitmq-diagnostics -q check_port_listener 5672 >/dev/null 2>&1; then
        ready="true"
        break
    fi
    sleep 1
done
if [[ "${ready}" != "true" ]]; then
    docker logs "${rabbitmq_container}" >&2 || true
    docker logs "${postgres_container}" >&2 || true
    echo "Owned RabbitMQ/PostgreSQL fixtures did not become ready" >&2
    exit 1
fi

postgres_port="$(docker port "${postgres_container}" 5432/tcp)"
rabbitmq_port="$(docker port "${rabbitmq_container}" 5672/tcp)"
export TEST_DATABASE_URL="postgresql://postgres:integration-test@${postgres_port}/postgres"
export TEST_RABBITMQ_URL="amqp://guest:guest@${rabbitmq_port}/"

if ! uv run pytest -m "integration and not parity" tests/integration/test_write_admission_rabbitmq.py tests/integration/test_requeue_pacing_rabbitmq.py -q; then
    docker logs "${rabbitmq_container}" >&2 || true
    exit 1
fi
