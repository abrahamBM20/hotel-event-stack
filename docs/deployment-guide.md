# Deployment guide: Hotel Event Stack on the shared EC2

This guide deploys Kafka and the Node.js consumers from this repository. The
BFF and `ms-hotel-rooms` remain in their own repositories and deploy to the
**same EC2 instance** using their existing GitHub Actions workflows.

## 1. End-to-end request and event flow

```text
React on Vercel
  -> API Gateway URL (HTTPS, Cognito authorizer, CORS)
  -> EC2 BFF on port 8080
       -> ms-hotel-rooms at http://localhost:80
       -> SNS/SQS for reservation writes
       -> Kafka at localhost:29092 for audit/payment events
            -> four consumer groups invoke their corresponding Lambdas
```

The frontend must use the API Gateway URL in its Vercel environment variables.
It must **not** call `http://<EC2-IP>:8080` directly. Port `8080` is the
API Gateway's backend integration target.

The BFF and rooms application deploy separately from this stack. The current
BFF workflow runs the BFF with host networking on port `8080` and configures
`ROOMS_SERVICE_URL=http://localhost:80`. The existing rooms workflow maps EC2
port `80` to container port `8080`; this guide does not change that mapping or
the BFF-to-rooms communication.

## 2. EC2 prerequisites

Use one Ubuntu EC2 instance with Docker Engine installed. The deploy workflow
checks for Docker Compose v2 and attempts to install the `docker-compose-v2`
or `docker-compose-plugin` apt package if it is missing. Allow enough memory
and EBS root-disk space for Kafka, Docker images, the BFF and both Spring Boot
services. A small root volume can fill during image pulls/builds. The optional
Kafka UI is excluded from normal deployment to reduce disk use.

Attach an EC2 instance profile that permits the event consumer to invoke only:

- `audit-trail-logger`
- `payment-charge`
- `payment-confirm`
- `metric-aggregator`

The template is `infra/ec2-lambda-invoke-policy.json`. Replace `ACCOUNT_ID`
and adjust the region if necessary before attaching the policy to the instance
role. In Learner Lab, verify that the role attached to the EC2 actually has
these permissions. The consumers use the instance profile; **do not** put AWS
access keys in Docker Compose or on the EC2 host.

Create the required AWS resources before deploying application code:

- Lambda functions, execution roles and their environment variables.
- SNS topic, reservation SQS queues, subscriptions and event-source mappings.
- DynamoDB table `hotel-event-audit`.
- Supabase schema for reservations and payments, and a verified SES sender.

The Lambda repository's setup scripts and guide handle the SNS/SQS and table
setup. GitHub Actions updates function code; it does not create all these AWS
resources on first deployment.

## 3. Port and Security Group plan

| Port | Use | Security Group |
|---:|---|---|
| `22` | GitHub Actions SSH deployment | Required by current workflows; restrict where practical |
| `8080` | BFF, API Gateway integration | Required for a direct public HTTP integration; see security note below |
| `80` | Rooms host port mapped to container `8080` | Preserve the existing Security Group rule; access depends on that rule |
| `29092` | Kafka host listener, bound to `127.0.0.1` | Do not open |
| `8081–8083`, `8085` | Consumer health endpoints, loopback only | Do not open |
| `8084` | Optional Kafka UI, loopback only | Do not open |

### API Gateway to BFF connectivity

For a Learner Lab/demo setup using a public HTTP integration, configure API
Gateway to forward requests to:

```text
http://<EC2-public-IP-or-stable-DNS>:8080
```

The EC2 Security Group must then permit inbound TCP `8080` from public sources
(commonly `0.0.0.0/0` for IPv4). A public API Gateway does not give you a simple,
fixed source address to allowlist in an EC2 Security Group. This exposes the
BFF port at the network layer, so treat this as a course/demo compromise, not
the production boundary. Keep Cognito
authorization enabled, configure API Gateway to inject `X-Secret-Gateway`,
and make the BFF validate both the JWT and that secret. Never put that secret
in Vercel.

For a production design, avoid exposing the BFF port directly: put the BFF
behind a private load balancer and connect API Gateway with a VPC Link. This
requires additional AWS networking resources and may not be available in every
Learner Lab.

Use a stable EC2 address/DNS for the integration and GitHub variables. If the
instance public IP changes, update the API Gateway integration and the
`TARGET_HOST_IP`/`EC2_HOST` variables in GitHub.

## 4. Configure GitHub Actions

Add values under each repository's **Settings → Secrets and variables →
Actions**. Secrets and variables are configured per repository; the same SSH
key can be added to multiple repositories.

### New `hotel-event-stack` repository

**Variables**

| Name | Value |
|---|---|
| `EC2_HOST` | Stable EC2 public IP or DNS |
| `EC2_USER` | `ubuntu` for the Ubuntu instance |
| `AWS_REGION` | Lambda region, usually `us-east-1` |
| `AUDIT_LAMBDA_FUNCTION_NAME` | `audit-trail-logger` |
| `PAYMENT_CHARGE_LAMBDA_FUNCTION_NAME` | `payment-charge` |
| `PAYMENT_CONFIRM_LAMBDA_FUNCTION_NAME` | `payment-confirm` |
| `KPI_METRICS_LAMBDA_FUNCTION_NAME` | `metric-aggregator` |

**Secret**

| Name | Value |
|---|---|
| `EC2_SSH_KEY` | Private SSH key whose public key is installed for `EC2_USER` |

No AWS access-key secrets are needed by this workflow. The consumer obtains
runtime AWS credentials from the EC2 instance profile.

### `cloud-hotel-bff` repository

The current workflow uses a different host variable name from this repository.

**Variable:** `TARGET_HOST_IP` — the same EC2 address as `EC2_HOST`.

**Secrets:** `EC2_SSH_KEY`, `GH_CR_PAT`, `COGNITO_ISSUER_URI`,
`API_GATEWAY_SECRET`, `AWS_REGION`, `SNS_RESERVATION_TOPIC_ARN`.

**Variable (optional):** `KPI_TABLE_NAME`, default `hotel-kpi-dashboard`. The EC2 instance
profile used by the BFF must have `dynamodb:GetItem` and `dynamodb:Query` on that table; the
least-privilege policy template is in the BFF repository at
`infra/ec2-dashboard-dynamodb-read-policy.json`.

`GH_CR_PAT` needs permission to pull the BFF image from GHCR. The EC2 role also
needs permission to publish to the reservation SNS topic. The workflow sets
the BFF to port `8080`, Kafka to `localhost:29092`, and rooms to
`http://localhost:80`.

### `ms-hotel-rooms` repository

**Variable:** `TARGET_HOST_IP` — the same EC2 address as above.

**Secrets:** `EC2_SSH_KEY`, `GH_CR_PAT`, `SUPABASE_DB_USER`,
`SUPABASE_DB_PASSWORD`.

`GH_CR_PAT` needs permission to pull the rooms image from GHCR. The current
workflow uses `SUPABASE_DB_USER` and `SUPABASE_DB_PASSWORD`; its JDBC URL is
currently configured in that workflow. This stack does not alter the rooms
deployment settings.

### `cloud-hotel-lambda` repository

The Lambda workflows currently expect these **secrets**:

`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `DATABASE_URL`,
`DATABASE_SSL`, `SES_FROM_EMAIL`, `LAMBDA_RECORDER_FUNCTION_NAME`,
`LAMBDA_STATUS_FUNCTION_NAME`, `PAYMENT_CHARGE_FUNCTION_NAME`,
`PAYMENT_CONFIRM_FUNCTION_NAME`, `AUDIT_LAMBDA_FUNCTION_NAME`,
`RESERVATIONS_QUERY_TOKEN`.

Also add the Actions **variable** `AUDIT_TABLE_NAME`, normally
`hotel-event-audit`, plus `KPI_TABLE_NAME=hotel-kpi-dashboard` and
`KPI_METRICS_LAMBDA_FUNCTION_NAME=metric-aggregator`. Use the function names
already created in AWS. The Lambda roles separately need permissions for SQS,
SES, DynamoDB and Lambda invocation as appropriate.

**Learner Lab warning:** the Lambda workflows use AWS access keys for deployment.
Learner Lab credentials expire when the lab session ends, so deployments will
fail until the Actions secrets are updated with valid credentials. Do not treat
these temporary credentials as permanent. For a normal AWS account, prefer
GitHub OIDC with a narrowly scoped deployment role.

### Frontend on Vercel

Set these Vercel environment variables; these are public client configuration,
not AWS credentials:

```text
VITE_COGNITO_AUTHORITY=https://cognito-idp.<region>.amazonaws.com/<user-pool-id>
VITE_COGNITO_CLIENT_ID=<app-client-id>
VITE_API_URL=https://<api-id>.execute-api.<region>.amazonaws.com/<stage>
VITE_API_BASE=https://<api-id>.execute-api.<region>.amazonaws.com/<stage>
```

Do not configure `API_GATEWAY_SECRET`, AWS credentials, database credentials,
or a direct EC2 URL in Vercel.

## 5. Deploy in this order

1. Prepare the EC2 instance, Docker Compose, stable public address, instance
   profile, and Security Group.
2. Create AWS resources, database schema, Lambda functions and triggers.
3. Configure GitHub Actions secrets/variables in all four backend repositories.
4. Push the `hotel-event-stack` files to your new GitHub repository's `main`
   branch. Its workflow tests the consumers and Compose file, copies the stack
   to `~/hotel-event-stack`, builds and starts it, then probes health endpoints.
5. Push to `main` in `ms-hotel-rooms` and `cloud-hotel-bff` to deploy their
   containers to the same EC2.
6. Push Lambda changes to `main` in `cloud-hotel-lambda`.
7. Configure API Gateway's Cognito authorizer, CORS for the Vercel origin,
   routes and integration to EC2 port `8080`. Configure the integration to
   supply `X-Secret-Gateway`.
8. Configure Vercel with the API Gateway URL and Cognito client settings.
9. Test health, rooms CRUD, reservation creation, email, simulated payments
   and DynamoDB audit records and dashboard KPIs.

The `hotel-event-stack` workflow triggers on changes to `docker-compose.yml`,
`services/event-consumer/**` or its workflow file on `main`; it also supports
manual execution from GitHub Actions. Changes to the BFF, rooms service and
Lambdas trigger their own repositories' workflows.

## 6. Verify on EC2

```bash
cd ~/hotel-event-stack
sudo docker compose ps
sudo docker compose logs --tail 100 event-consumer
curl -fsS http://127.0.0.1:8081/health
curl -fsS http://127.0.0.1:8082/health
curl -fsS http://127.0.0.1:8083/health
curl -fsS http://127.0.0.1:8085/health
curl -i http://127.0.0.1:8080/api/health
curl -i http://127.0.0.1:80/api/health
```

The consumer health checks and Kafka UI are local diagnostics only. If needed,
start the UI only when disk space permits:

```bash
sudo docker compose --profile diagnostics up -d kafka-ui
```

Inspect it from an SSH tunnel rather than opening port `8084` publicly.

## 7. Operational notes

- Kafka data persists in the `kafka-data` Docker volume. Do not remove that
  volume when updating images unless you intentionally want to erase broker
  data.
- The deploy workflow reports Docker storage and prunes only build cache and
  dangling images before rebuilding. It does not prune volumes or images used
  by running containers. It requires at least 3 GiB free in the filesystem
  containing Docker's data directory; if the check fails after an EBS resize,
  grow the root partition/filesystem before retrying.
- The consumers use separate group IDs so each group receives its own copy of
  relevant events.
- Reservation writes still use SNS/SQS; Kafka is the parallel event stream for
  audit and simulated payment processing.
- A successful HTTP `202` for a payment means it was accepted for asynchronous
  processing, not that both Lambda stages have completed.
- The payment flow is simulated; do not send card data or real payment
  credentials.
