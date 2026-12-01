# Hotel Event Stack

Kafka and the Node.js event consumers for Hotel Boutique 360. This repository is
designed to run on the **same EC2 instance** as `cloud-hotel-bff` and
`ms-hotel-rooms`; it does not contain copies of those applications.

## Architecture

```text
Vercel frontend
    │ HTTPS: API Gateway URL (Cognito authorizer)
    ▼
API Gateway ── HTTP integration to EC2:8080 ── cloud-hotel-bff
                                                   ├── localhost:80 ── ms-hotel-rooms
                                                   ├── localhost:29092 ── Kafka
                                                   └── SNS ── SQS ── reservation Lambdas

Kafka hotel-events
    ├── hotel-audit group ── audit-trail-logger Lambda ── DynamoDB
    ├── payment-charge group ── payment-charge Lambda
    │                              └── publishes payment.charge.completed
    ├── payment-confirm group ── payment-confirm Lambda ── Supabase
    │                            └── publishes payment.confirmed
    └── hotel-kpi-analytics group ── metric-aggregator Lambda ── DynamoDB KPI
```

The browser calls **API Gateway**, not EC2 port `8080`. Port `8080` is the
API Gateway integration target and the BFF's listening port.

## What this repository deploys

- Kafka in KRaft mode with a persistent Docker volume.
- One Node.js container running four Kafka consumer groups.
- An optional Kafka UI diagnostics profile, disabled during normal deployment to save disk.
- A GitHub Actions workflow that tests, copies and deploys this stack to EC2.

The BFF and rooms microservice remain in their own repositories and keep their
own deployment workflows. They must use the same EC2 host and the port settings
in [the deployment guide](docs/deployment-guide.md).

## Port allocation

| EC2 port | Service | Reachability |
|---:|---|---|
| `8080` | BFF | API Gateway integration; do not configure Vercel to call this port |
| `80` | ms-hotel-rooms host mapping to container `8080` | BFF calls `http://localhost:80`; external reachability depends on the existing Security Group |
| `29092` | Kafka host listener | Loopback only; BFF and consumers connect locally |
| `8081–8083`, `8085` | Consumer health checks | Loopback only |
| `8084` | Optional Kafka UI | Loopback only; not started by default |
| `22` | SSH deployment | Restrict access; see deployment guide |

Do not open Kafka, consumer health-check or Kafka UI ports in the EC2 Security
Group. This stack does not change the existing BFF-to-rooms URL or the rooms
port mapping.

To start the optional UI manually when disk space permits, run
`sudo docker compose --profile diagnostics up -d kafka-ui` on EC2.

## Create your GitHub repository

Create a new repository under your own GitHub account, for example
`hotel-event-stack`, then upload the contents of this folder. Do not push to the
professor's `ec2-stack` repository. The detailed first deployment, required
GitHub Actions secrets/variables, API Gateway integration and verification
steps are in [docs/deployment-guide.md](docs/deployment-guide.md).

To publish this folder from a terminal after creating an empty GitHub repository:

```bash
git init -b main
git add .
git commit -m "Initial hotel event stack"
git remote add origin https://github.com/<your-user>/hotel-event-stack.git
git push -u origin main
```

The workflow runs automatically on pushes to `main` that change the Compose
file, consumer source, or workflow. It can also be started manually from the
Actions tab.
