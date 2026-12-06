# Deployment and follow-up

## Deploy the chart to an existing k3s VPS

VPS deployment is not yet measured. The same application chart and autoscaling chain were exercised on local kind. These steps assume you already have a k3s cluster, a trusted kubeconfig for it, an image accessible from the cluster, and reachable TLS-enabled PostgreSQL and Redis. Use a PostgreSQL role that can run Flyway on startup. Set the variables below using your approved secret workflow.

```sh
export KUBECONFIG=/path/to/your/k3s-kubeconfig
export RELAY_IMAGE=registry.example.com/webhook-relay:1.0.0
export RELAY_HOST=relay.example.com
: "${DB_URL:?set a TLS PostgreSQL JDBC URL}"
: "${DB_USER:?set the PostgreSQL role}"
: "${DB_PASSWORD:?set the PostgreSQL password}"
: "${REDIS_URL:?set a rediss URL}"
: "${RELAY_TENANT_KEYS:?set tenant=key pairs}"
: "${RELAY_ADMIN_KEY:?set the admin key}"

kubectl create namespace relay-system --dry-run=client -o yaml | kubectl apply -f -
kubectl -n relay-system create secret generic webhook-relay-config \
  --from-literal=DB_URL="$DB_URL" --from-literal=DB_USER="$DB_USER" \
  --from-literal=DB_PASSWORD="$DB_PASSWORD" --from-literal=REDIS_URL="$REDIS_URL" \
  --from-literal=RELAY_TENANT_KEYS="$RELAY_TENANT_KEYS" \
  --from-literal=RELAY_ADMIN_KEY="$RELAY_ADMIN_KEY" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n relay-system apply -f deploy/kind/prometheus.yaml
helm upgrade --install relay-adapter prometheus-adapter -n relay-system \
  --repo https://prometheus-community.github.io/helm-charts --version 5.4.2 \
  -f deploy/kind/adapter-values.yaml --wait --timeout 5m
helm upgrade --install relay deploy/helm/webhook-relay -n relay-system \
  --set-string image.repository="${RELAY_IMAGE%:*}" \
  --set-string image.tag="${RELAY_IMAGE##*:}" --wait --timeout 5m
kubectl -n relay-system get deployment,hpa
kubectl get --raw '/apis/external.metrics.k8s.io/v1beta1/namespaces/relay-system/relay_queue_depth?labelSelector=relay_instance%3Drelay'
```

The included Prometheus config scrapes release `relay` in namespace `relay-system`. The sample Prometheus has ephemeral storage. Use a persistent Prometheus instance if you need monitoring history. If the cluster already has an external metrics API, merge the provided adapter rule into its existing configuration. Kafka is optional. Enable `api.kafkaEnabled`, set `KAFKA_BOOTSTRAP` in the API Secret and use `api.extraEnv` with secret references for broker authentication and other Spring Kafka properties.

Point DNS for `RELAY_HOST` at the VPS. Install a TLS Secret named `relay-tls` in `relay-system` with a certificate covering that hostname. The following uses the Traefik Ingress class from a standard k3s installation.

```sh
cat <<EOF_INGRESS | kubectl -n relay-system apply -f -
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: relay
  annotations:
    traefik.ingress.kubernetes.io/router.entrypoints: websecure
spec:
  ingressClassName: traefik
  tls:
    - hosts: ["${RELAY_HOST}"]
      secretName: relay-tls
  rules:
    - host: "${RELAY_HOST}"
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: relay-api
                port:
                  number: 8080
EOF_INGRESS

curl -fsS "https://${RELAY_HOST}/v3/api-docs" >/dev/null
curl -fsS -H "X-API-Key: ${RELAY_ADMIN_KEY}" "https://${RELAY_HOST}/deliveries?limit=1"
```

Before a live rollout, use a public HTTPS test receiver under your control. Set `RELAY_SMOKE_TENANT` to a tenant name and `RELAY_SMOKE_RECEIVER` to that receiver URL. These commands require `jq`.

```sh
run="smoke-$(date +%s)"
jq -n --arg url "$RELAY_SMOKE_RECEIVER" --arg run "$run" \
  '{url:$url, enabled:true, ratePerSecond:10, subscriptions:[$run]}' |
  curl -fsS "https://${RELAY_HOST}/endpoints?tenant=${RELAY_SMOKE_TENANT}" \
    -H "X-API-Key: ${RELAY_ADMIN_KEY}" -H 'Content-Type: application/json' --data-binary @-
event_id=$(jq -n --arg tenant "$RELAY_SMOKE_TENANT" --arg run "$run" \
  '{tenant:$tenant, eventType:$run, payload:{smoke:true}}' |
  curl -fsS "https://${RELAY_HOST}/events" -H "X-API-Key: ${RELAY_ADMIN_KEY}" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: $run" --data-binary @- | jq -er .id)
curl -fsS "https://${RELAY_HOST}/deliveries?eventId=$event_id" -H "X-API-Key: ${RELAY_ADMIN_KEY}"
```

Repeat the final GET until the delivery is terminal. Check its attempt history and the receipt on the test receiver, then delete the smoke subscription with `DELETE /endpoints/{id}?tenant=...`. Keep ports for DB, Redis, and Actuator private.

## Deploy ECS and RDS when authorized

AWS deployment, cost, and failover are not yet measured. The project currently uses offline Terraform checks against the locked AWS provider. The following commands are for an authorized deployment in a separate session, using a private state backend configured for that deployment. Supply an existing image built from this project’s Dockerfile for Linux x86-64 Fargate, an ACM certificate ARN in the region, and an existing Secrets Manager JSON secret with `tenantKeys` and `adminKey`. Use the AWS-managed Secrets Manager encryption key or add execution-role KMS access before using a customer-managed key.

```sh
export TF_VAR_region=us-west-2
export TF_VAR_image=REGISTRY/REPOSITORY:TAG
export TF_VAR_certificate_arn=arn:aws:acm:REGION:ACCOUNT:certificate/ID
export TF_VAR_api_keys_secret_arn=arn:aws:secretsmanager:REGION:ACCOUNT:secret:NAME-SUFFIX
terraform -chdir=infra/aws init
terraform -chdir=infra/aws plan -out=relay.tfplan
terraform -chdir=infra/aws apply relay.tfplan
terraform -chdir=infra/aws output
```

Create a DNS alias to the printed ALB endpoint for the certificate hostname. Use the same HTTPS API smoke commands as for k3s. RDS is deletion protected. Plan a final snapshot and confirm its name before a later decommission. The image includes the [AWS RDS trust bundle](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html) used by JDBC `sslmode=verify-full`. Keep it current with the public download below and rebuild the image when AWS changes trust roots. Split Flyway and runtime privileges, scope task egress, add stronger key and signing-secret rotation, and add ECS scrape/alert wiring before a customer rollout. The reference stack uses one NAT gateway and RDS in a single availability zone. Test managed-service failure and recovery before choosing a customer service-level objective.

Update the public certificate bundle and check the AWS configuration locally.

```sh
curl -fsSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o infra/aws/rds-ca.pem
terraform -chdir=infra/aws init -backend=false -input=false -lockfile=readonly
terraform -chdir=infra/aws test
```

## Measure longer runs and failure modes

Maximum sustained delivery rate, overnight backlog behavior, and cloud receiver latency are not yet measured. Run each rate separately with a clean local environment. Verify the latency distribution, database terminal state, receiver request count, and queue drain together. The 30-second checks in [RESULTS.md](RESULTS.md) establish short-run behavior.

```sh
docker compose up --build --wait
python3 scripts/load.py --rate 100 --seconds 900 --drain-timeout 180
python3 scripts/load.py --rate 300 --seconds 300 --drain-timeout 180
curl -fsS http://localhost:8081/actuator/prometheus
curl -fsS http://localhost:8082/actuator/prometheus
docker compose exec -T postgres psql -U relay -d relay -c \
  "SELECT state, count(*) FROM delivery GROUP BY state ORDER BY state"
```

To exercise a Redis outage locally while publishing, stop Redis in a separate shell with `docker compose stop redis`, then restart it with `docker compose start redis`. Inspect logs, queue depth, and attempt history while the backlog drains. The full duration of a day-long receiver outage is not yet measured. Model it with the receiver's `?status=500` route and a low-rate healthy subscription beside it, recording each subscription's delivery latency and final states.

Before sizing production, add retention for event payloads and attempts, test long-lived parked queues, and instrument oldest due age and parked counts. Define a hold-and-repair procedure for malformed Kafka messages, including who can advance an offset when a record is irrecoverable.

## Close the Spring Framework audit findings

The project uses Spring Boot 3 as specified in the brief. Before a customer rollout, plan either an upgrade to a Boot release that supplies a patched Spring Framework 7 or a licensed patch for Spring Framework 6.2. After updating the platform, run the dependency and application checks below. Recheck the browser's CSRF-protected replay and the generated OpenAPI because the Boot major upgrade also changes the web stack.

```sh
scripts/audit-dependencies.sh
scripts/test.sh
actionlint
```

The current scanned paths and advisory links are in the [review findings](REVIEW_GUIDE.md#review-findings).
