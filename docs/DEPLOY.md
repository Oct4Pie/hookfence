# Deploy

## k3s

Start with an existing cluster, a trusted kubeconfig, a reachable image, and TLS-enabled PostgreSQL and Redis. Give the PostgreSQL role Flyway permissions. The chart and autoscaler were tested on local kind. A VPS deployment remains unverified.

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

The bundled Prometheus scrapes release `relay` in `relay-system` and uses ephemeral storage. Merge the adapter rule into any existing external metrics API. For Kafka, enable `api.kafkaEnabled`, set `KAFKA_BOOTSTRAP` in the API Secret, and use `api.extraEnv` for broker authentication and Spring Kafka settings.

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

For the smoke test, set `RELAY_SMOKE_TENANT` and `RELAY_SMOKE_RECEIVER` to a tenant and a public HTTPS receiver you control. Install `jq`.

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

Poll until terminal, check attempts and the receiver receipt, then delete the endpoint with `DELETE /endpoints/{id}?tenant=...`. Keep ports for DB, Redis, and Actuator private.

## AWS ECS

Use a private Terraform state backend, a Linux x86-64 image built from this repo, an ACM certificate, and a Secrets Manager JSON secret with `tenantKeys` and `adminKey`. A customer-managed encryption key needs execution-role KMS access. AWS deployment, cost, and failover remain unverified.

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

Point the certificate hostname at the ALB and repeat the HTTPS smoke test. RDS is deletion protected. Plan a final snapshot before teardown. JDBC uses `sslmode=verify-full`. Refresh the public CA bundle and rebuild the image when AWS rotates its roots. Run the offline Terraform test as follows.

```sh
curl -fsSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o infra/aws/rds-ca.pem
terraform -chdir=infra/aws init -backend=false -input=false -lockfile=readonly
terraform -chdir=infra/aws test
```
