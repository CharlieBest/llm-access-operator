# llm-access-operator

**Self-service LLM access for teams on Kubernetes.** A team asks for models and a budget in YAML. The operator gives them a key, a gateway enforces the limits, and `kubectl` shows what they've spent. The real provider key never leaves the platform namespace.

```yaml
apiVersion: ai.nousia.uk/v1alpha1
kind: ModelAccess
metadata: { name: assistant, namespace: bookings }
spec:
  models: [small]
  monthlyBudgetUSD: "50"
  requestsPerMinute: 120
  rotateEvery: 720h
```
```
$ kubectl get modelaccess -n team
NAME   READY   MODELS      SPENT     BUDGET   IN BUDGET
app    True    ["small"]   0.00002   1        True
tier   True    ["small"]   0.00006   1        True
```
The team mounts the Secret `assistant-llm-key` with `envFrom`. It holds `OPENAI_API_KEY` and `OPENAI_BASE_URL`, which OpenAI SDKs read by themselves, so application code doesn't change.

## Why
The usual start is one provider key pasted into ten deployments. Nobody knows which team spent what, a leaked key means changing everything at once, and one loop in a dev namespace can use up the month's money. This makes model access work like any other platform resource: requested in Git, limited, visible and revocable.

## How it works
```
 team namespace                       llm-system
┌──────────────────┐   watches   ┌──────────┐  writes config  ┌─────────┐      ┌──────────┐
│ ModelAccess      │────────────►│ operator │────(Secret)────►│ gateway │─────►│ provider │
│ Secret (their key)◄────────────│          │◄───spend────────│         │ real │          │
└────────┬─────────┘  issues     └──────────┘                 └────▲────┘ key  └──────────┘
         └──────────────── app calls the gateway with its own key ─┘
```
- **`Model`** (platform team): address, credential, price, and which namespaces may use it.
- **`ModelAccess`** (one per app): models, monthly budget, rate limit, key rotation.
- **Gateway**: OpenAI-compatible, streaming included. Works with any compatible API, or [`llm-router`](https://github.com/CharlieBest/llm-router) in front of Anthropic.

## Things it gets right
| Situation | What happens |
|---|---|
| 50 requests arrive at once with budget left for 8 | 8 go through. Each request reserves the most it could cost before it's sent |
| Budget used up | HTTP 402. SDKs retry 429, and retrying wouldn't help |
| A key leaks | Delete the Secret. A new key is issued and the old one stops |
| Planned rotation | The old key works for one more hour, so nothing breaks |
| Someone edits the Secret to pick their own key | It's replaced. The hash in `status` decides which key is real, not the Secret |
| A Secret with that name already exists | It's left alone, and the status says why |
| Gateway restarts | Spend carries on from what's recorded in `status` |
| One of three requested models isn't allowed | The other two still work, and the status names the refused one |
| Access is deleted | The key stops working. There's no cleanup code to fail: the config is rebuilt from what exists |

## Tested on a real API server
`go test` starts a real `kube-apiserver` and `etcd`, applies the actual manifests with `kubectl`, and runs the operator **as its own service account**, so a missing RBAC permission fails the test. The scenarios above are tested there or in the gateway's own tests, using real HTTP requests against a fake provider.

This has already paid off: the API server rejected one of my validation rules for calling a function that doesn't exist, which a fake client would have accepted.

```bash
curl -sSL https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-v1.34.1/envtest-v1.34.1-linux-amd64.tar.gz | tar -xz
export KUBEBUILDER_ASSETS=$PWD/controller-tools/envtest
go test ./...
```

## Install
No image is published yet, so build and push your own, then set it in `config/deploy.yaml`:
```bash
docker build -t <registry>/llm-access-operator:v0.1.0 . && docker push <registry>/llm-access-operator:v0.1.0
kubectl apply -k config
kubectl -n llm-system create secret generic openai --from-literal=api-key=...
kubectl apply -f examples/platform.yaml   # models
kubectl apply -f examples/team.yaml       # a team's access
```
**Who may create what matters.** Anyone who can edit a `ModelAccess` can set their own budget. Give teams read access, and have changes go through a pull request that the platform team approves.

## Security notes
- The gateway has no Kubernetes credentials. It reads one mounted file.
- Keys are 256-bit random. Only their SHA-256 hash is in `status` and the gateway config.
- The operator can read and write Secrets in every namespace, because that's where teams need them. It keeps only its own in memory, but treat its service account as highly privileged.
- Containers run as non-root with a read-only filesystem and no capabilities, in a namespace set to the `restricted` pod security level.

## Limitations
- **One gateway replica.** Budgets are counted in memory. More replicas need a shared counter such as Redis; until then, restarting it means a short outage.
- If the gateway is killed without warning, up to 15 seconds of spend isn't recorded.
- Kubernetes can take up to a minute or so to update a mounted Secret, so new keys, revocations and changes aren't instant.
- Prices are typed in by you, and only chat completions are supported.
- Tested against the API server, not yet on a full cluster with real nodes. The container image hasn't been built in my test environment either; CI builds it.

MIT licence.
