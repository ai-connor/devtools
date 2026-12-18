---
title: "Run on local, Azure, or AWS"
description: "Run the Strands Factory agent on your machine with Docker Compose, on Azure Container Apps, or on AWS AgentCore, and what each platform supports."
---

# Run on local, Azure, or AWS

The agent runtime, its tools and its prompt are the same on every platform. `STRANDLY_PLATFORM` (`aws`, `local`, `azure`; default `aws`) picks the backends underneath. This page covers the two non-AWS platforms. For AWS, see [Deploy your own](deploy.md).

| Concern | `aws` | `local` (Docker Compose) | `azure` (Container Apps) |
|---|---|---|---|
| Agent runtime | AgentCore Runtime (code zip) | `agent` container | Container App, external ingress |
| Runtime auth | SigV4 | Bearer token (`STRANDLY_RUNTIME_TOKEN`) | Bearer token |
| Sandbox | AgentCore sandbox runtime, a VM per session | `sandbox` container, a directory per session | Container App, internal ingress, Azure Files workspace |
| Session store | S3 | SeaweedFS (S3 API) | Blob Storage |
| Run ledger, work products | DynamoDB | FerretDB (Mongo API) | Cosmos DB for NoSQL (serverless) |
| Config and secrets | Secrets Manager | `.env` file | Key Vault (`strandly-config` secret) |
| Models | Bedrock | Any harness model string: `anthropic/`, `openai/`, `ollama/` | Any harness model string, for example `openai/` against an Azure OpenAI endpoint |
| Long-term memory, transcript | AgentCore Memory | Off | Off |
| Scheduler | EventBridge Scheduler + invoker Lambda | `scheduler` container: a tick loop over the jobs table | Container Apps Job on a one-minute cron: a tick over the jobs table |
| Scheduled-jobs table | DynamoDB | FerretDB (Mongo API) | Cosmos DB |
| Web portal | CloudFront + Cognito | `portal` container on loopback, no sign-in | Not yet |
| Ingress surfaces (GitHub poller, Slack) | Yes | Not yet | Not yet |

"Off" and "Not yet" are real gaps: those features need AWS today. Memory fails open, so the agent still runs without it, but a session keeps only its snapshot, and session search falls back to keywords. The GitHub mention poller and Slack are AWS Lambda services; on the other platforms you call the runtime directly (below) or from your own ingress.

## Sandbox isolation is weaker off AWS

On AWS each session gets its own VM and volume. On `local` and `azure` the sandbox is one container, and sessions are separate directories and process groups inside it. A command in one session runs as the same unprivileged user as every other session and can see their files if it knows the path. Treat all sessions on one sandbox container as one trust domain: run one deployment per team, give the sandbox only the `Contents`-scoped git token, and add network policy if you need egress control. The sandbox container never holds the runtime token, the model key, or the config secret.

## Local: Docker Compose

You need Docker with Compose v2 and a model credential.

```bash
cd strands-factory
cp deploy/local/env.example deploy/local/.env
# fill in STRANDLY_RUNTIME_TOKEN, STRANDLY_SANDBOX_TOKEN (openssl rand -hex 32) and ANTHROPIC_API_KEY
docker compose -f deploy/local/compose.yaml --env-file deploy/local/.env up --build
```

The sandbox image builds on `sandbox/Dockerfile.sandbox-lite`, a multi-arch image (Container Apps runs amd64). `init` creates the S3 bucket (FerretDB creates its collections on first use), then the agent starts on `127.0.0.1:8080`. Send a message and stream the reply:

```bash
curl -N -H "Authorization: Bearer $STRANDLY_RUNTIME_TOKEN" -H 'Content-Type: application/json' \
  -d '{"prompt":"List the files in your workspace","sessionId":"demo-session-0001","mode":"stream"}' \
  http://localhost:8080/invocations
```

Without `"mode":"stream"` the call returns `{"status":"accepted","taskId":...}` at once. Poll with `{"action":"poll","taskId":...,"sessionId":...}`. `deploy/local/.env` is read by the agent as its config, so any `STRANDLY_*` key from [Deploy your own](deploy.md#configure-integrations) works there. To use a local model, set `STRANDLY_MODEL=ollama/<model>`, or for any OpenAI-compatible server that serves the Responses API set `STRANDLY_MODEL=openai/<model-id>`, `OPENAI_API_KEY` and `OPENAI_BASE_URL=http://<host>:<port>/v1`. Containers cannot resolve host-only names such as Tailscale MagicDNS short names; use the IP.

### Web portal (visibility)

Build the web bundle once (`python build.py web`, needs node), then `docker compose ... up --build` also starts the **Maintainer Portal** at <http://localhost:8081>: the same web app as on AWS, with sessions, full transcripts (model text, tool calls and results), live streaming and the chat. A `portal` container serves the built bundle and runs the dashboard API's `route()` against FerretDB, and talks to the agent over HTTP.

There is no sign-in. The portal holds the runtime token, so it is published on loopback (`127.0.0.1:8081`) only; do not expose it. The Schedules tab works (see Scheduler below); the Issues/PRs/Today tabs need a GitHub token (Settings). Set `STRANDLY_PORTAL_GITHUB_ORGS`, `STRANDLY_PORTAL_AGENT_LOGIN` and `STRANDLY_PORTAL_MAINTAINERS_ORG`/`_TEAM` in `.env` to scope them.

The local stack keeps documents in **FerretDB** (Apache 2.0, Go; the MongoDB wire protocol over Postgres with Microsoft's MIT-licensed DocumentDB extension) and sessions in **SeaweedFS** (Apache 2.0, Go; S3 API), both persisted in named volumes (`postgres-data`, `s3-data`) and about 250 MiB together with Postgres. Select the document backend with `STRANDLY_TABLE_BACKEND=mongo` and `STRANDLY_MONGO_URI` (`STRANDLY_MONGO_DATABASE`, default `strandly`); the same adapter should work with Cosmos DB for MongoDB vCore and Amazon DocumentDB, which speak the same protocol (not tested). FerretDB does not roll back multi-document transactions, so the scheduler writes a job with a conditional write first and its revision second; a crash between the two can leave a gap in the revision history but never fires a job twice. The S3 side uses the standard `AWS_ENDPOINT_URL_S3` override, so no AWS account is involved.

### Scheduler

AWS runs each scheduled job as an EventBridge Scheduler schedule that invokes a Lambda. Neither Compose nor Azure has that, so the jobs table is the only schedule and a periodic **tick** (`python -m strandly.ops.schedules.tick`) fires what is due through the same `ScheduleService.fire()` the Lambda uses. A fire window is claimed per occurrence, so an overlapping or repeated tick never runs a job twice. Create jobs from the portal's Schedules tab (the portal acts as the operator) or, from a verified team request, with the agent's `schedule` tool.

- **Local:** the `scheduler` service ticks every 30 seconds and a job fires within about that of its time.
- **Azure:** a Container Apps Job (`<name>-scheduler`, one-minute cron, `tick --once`) fires jobs from the Cosmos `strandly-schedules` container, so fires are at one-minute granularity. Set `schedulerEnabled=false` to skip it.

Limits are the AWS ones (recurring jobs at least an hour apart). Check jobs (`schedule` tool's watch/check kind) need the AWS check-runner Lambda and report an error on these platforms. A raw `/invocations` call carries no verified requester, so the agent's `schedule` tool is read-only there, exactly as on AWS.

## Azure: Container Apps

`deploy/azure/main.bicep` creates a Container Apps environment with the agent and sandbox apps, a storage account (session blobs and the sandbox workspace share), a serverless Cosmos DB account, a Key Vault holding the config secret, and one user-assigned identity. That identity has the Key Vault Secrets User, Storage Blob Data Contributor and Cosmos DB data contributor roles, and AcrPull on the registry you name. Cosmos local auth is disabled, so only the identity can read the data.

```bash
# 1. Build and push both images (from strands-factory/)
az acr build -r <acr> -t strandly-agent:latest   -f deploy/Dockerfile.agent .
az acr build -r <acr> -t strandly-sandbox-base:latest -f sandbox/Dockerfile.sandbox-lite sandbox
az acr build -r <acr> -t strandly-sandbox:latest \
  --build-arg SANDBOX_BASE_IMAGE=<acr>.azurecr.io/strandly-sandbox-base:latest -f sandbox/Dockerfile.sandbox-http sandbox

# 2. Deploy
az group create -n strandly-rg -l eastus2
az deployment group create -g strandly-rg -f deploy/azure/main.bicep -p \
  agentImage=<acr>.azurecr.io/strandly-agent:latest \
  sandboxImage=<acr>.azurecr.io/strandly-sandbox:latest \
  registryServer=<acr>.azurecr.io registryId=$(az acr show -n <acr> --query id -o tsv) \
  runtimeToken=$(openssl rand -hex 32) sandboxToken=$(openssl rand -hex 32) \
  configJson=@config.json model=anthropic/claude-sonnet-5-5
```

`config.json` is the JSON object a Secrets Manager config secret holds, for example `{"ANTHROPIC_API_KEY": "...", "STRANDLY_GITHUB_TOKEN": "...", "STRANDLY_ALLOWED_OWNERS": "your-org"}`. For Azure OpenAI, use `"model": "openai/<deployment>"` with `OPENAI_API_KEY` and `OPENAI_BASE_URL=https://<resource>.openai.azure.com/openai/v1/` in the config. The deployment prints `agentUrl`; call it exactly like the local example, with the runtime token.

The agent app is externally reachable, and the bearer token is its only gate. The runtime refuses to start on a non-AWS platform without `STRANDLY_RUNTIME_TOKEN`. Rotate the token by redeploying with a new value, and put Front Door or an IP restriction in front of it if the caller set is small.

## Pointing other callers at a non-AWS runtime

Everything that invokes the runtime takes a runtime ARN. On any platform, an `http://` or `https://` value is treated as the runtime's base URL and called over HTTP with `STRANDLY_RUNTIME_TOKEN`, so `STRANDLY_RUNTIME_ARN=https://<agentUrl>` works for the poller, schedules and portal code paths that already exist.

## Tests

The platform layer is covered by `tests/platform` and `tests/sandbox`. Run them with `uv run --no-sync pytest tests/platform tests/sandbox -q`. They run against SQLite, an in-memory Cosmos fake and an in-process sandbox server, so they need neither Docker nor a cloud account. The Compose stack and the Bicep template are verified by hand: `docker compose config` and `az bicep build`.
