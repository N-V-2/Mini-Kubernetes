# Mini-Kubernetes API

The API server is the only component that touches the SQLite state store.
Everything else (scheduler, controller manager, node monitor, kubelets, CLI)
talks to it over HTTP/JSON. All request and response bodies are the types in
`crates/common/src/lib.rs`. If you change an endpoint here, change the types
there in the same pull request.

- Base URL: `http://<control-plane-host>:6443`
- Content type: `application/json`
- Errors: non-2xx status with body `ErrorResponse { "error": "..." }`
- Timestamps: Unix milliseconds (`u64`)

Status codes used: `200 OK`, `201 Created`, `204 No Content`,
`400 Bad Request`, `404 Not Found`, `409 Conflict`.

## Summary

| Caller | Method & path | Body → Response |
|---|---|---|
| Kubelet | `POST /nodes` | `RegisterNodeRequest` → `201 Node` |
| Kubelet | `POST /nodes/{name}/heartbeat` | `HeartbeatRequest` → `204` |
| Kubelet | `GET /pods?node={name}` | → `200 [Pod]` |
| Kubelet | `PUT /pods/{id}/status` | `PodStatusUpdate` → `200 Pod` |
| Scheduler | `GET /pods?unscheduled=true` | → `200 [Pod]` |
| Scheduler | `PUT /pods/{id}/binding` | `BindingRequest` → `200 Pod` |
| Controller | `GET /deployments` | → `200 [Deployment]` |
| Controller | `POST /pods` | `CreatePodRequest` → `201 Pod` |
| Controller | `DELETE /pods/{id}` | → `204` (cleans up Failed pods and pods on NotReady nodes) |
| Node monitor | `GET /nodes` | → `200 [Node]` |
| Node monitor | `PUT /nodes/{name}/status` | `NodeStatusUpdate` → `200 Node` |
| CLI | `POST /apply` | `Manifest` → `200 Deployment` |
| CLI | `GET /pods`, `GET /pods/{id}` | → `200 [Pod]` / `200 Pod` |
| CLI | `GET /nodes` | → `200 [Node]` |
| CLI | `GET /deployments/{name}` | → `200 Deployment` |
| CLI | `PUT /deployments/{name}/scale` | `ScaleRequest` → `200 Deployment` |
| CLI | `DELETE /deployments/{name}` | → `204` |
| CLI | `GET /pods/{id}/logs` | → `200 text/plain` (proxied from the kubelet) |
| Any | `GET /healthz` | → `200 "ok"` |
| Any | `GET /watch` | *Later milestone — see below* |

## Nodes

### `POST /nodes` — register a node
Called by a kubelet when it starts. If the name already exists, the node is
updated (re-registration after a restart) and marked `Ready`.
The server sets `allocatable = capacity` minus resources of pods already bound
to this node, `status = Ready`, `last_heartbeat = now`.

```json
{ "name": "worker-1", "address": "10.0.0.11:10250",
  "capacity": { "cpu_millis": 2000, "memory_mb": 2048 } }
```

### `POST /nodes/{name}/heartbeat`
Updates `last_heartbeat = now`. If the node was `NotReady`, it becomes `Ready`.
`404` if the node is not registered (the kubelet should then re-register).

```json
{ "used": { "cpu_millis": 340, "memory_mb": 610 } }
```

### `GET /nodes`, `GET /nodes/{name}`
Returns `[Node]` / `Node`.

### `PUT /nodes/{name}/status`
Called by the node failure detector when `now - last_heartbeat > NODE_TIMEOUT_SECS`.

```json
{ "status": "NotReady" }
```

When a node goes `NotReady`, the **controller manager** (not the API server)
deletes its pods with `DELETE /pods/{id}` and creates replacements, which the
scheduler places on healthy nodes.

## Pods

### `GET /pods`
Query filters (combinable):
- `node={name}` — pods bound to that node
- `unscheduled=true` — pods with `node = null`
- `deployment={name}` — pods owned by that deployment

### `POST /pods` — create a pod
Server generates `id` (`<deployment>-<6 random hex>`), sets `phase = Pending`,
`node = null`, `created_at = now`.

```json
{ "deployment": "web",
  "spec": { "image": "nginx:1.27",
            "resources": { "cpu_millis": 250, "memory_mb": 128 },
            "ports": [80], "env": {} } }
```

### `PUT /pods/{id}/binding` — assign to a node
Sets `pod.node` and subtracts the pod's resources from the node's
`allocatable`. Returns `409` if the pod is already bound or the node lacks
resources (so two schedulers can't double-book).

```json
{ "node": "worker-2" }
```

### `PUT /pods/{id}/status` — report status
Sent by the kubelet after starting/stopping a container or when it detects
the container has exited.

```json
{ "phase": "Running", "container_id": "a1b2c3...", "message": null }
```

### `DELETE /pods/{id}`
Returns `204` (`404` if the pod does not exist).

- **Removed immediately** (the record is deleted) when the pod is
  unscheduled, **or** its node is `NotReady`, **or** its phase is `Failed`.
  No kubelet needs to stop a container first.
- **Otherwise** the pod's phase becomes `Terminating`. The kubelet stops the
  container on its next sync and then reports back; the server removes the
  record once the kubelet confirms. Deleting a `Terminating` pod again is
  allowed (and removes it immediately if its node is now `NotReady`).

Resources go back to the node's `allocatable` only if the pod still holds
them, so no pod ever returns its resources twice:
- A `Failed` pod already returned them when it was marked `Failed`, so
  deleting it does not change `allocatable`.
- An unscheduled pod never reserved any.
- A `Terminating` pod keeps them until the kubelet confirms the stop (or
  until it is removed because its node is `NotReady`).

The controller manager uses this to clean up `Failed` pods and pods on
`NotReady` nodes.

Kubelets must stop any container that no longer appears in
`GET /pods?node={name}`.

### `GET /pods/{id}/logs`
The API server forwards the request to the kubelet at `node.address`
(`GET http://<address>/containers/{container_id}/logs`) and streams back
plain text.

## Deployments

### `POST /apply`
Creates the deployment, or updates it if the name exists. Body is a
`Manifest` (the CLI converts YAML → JSON):

```json
{ "kind": "Deployment", "name": "web", "replicas": 3, "image": "nginx:1.27",
  "resources": { "cpu_millis": 250, "memory_mb": 128 }, "ports": [80] }
```

### `PUT /deployments/{name}/scale`
```json
{ "replicas": 5 }
```

### `DELETE /deployments/{name}`
Deletes the deployment and deletes each of its pods with the same rules as
`DELETE /pods/{id}`.

## Control loops (who polls what)

Start with polling; add `/watch` once everything works end to end.

| Loop | Interval | Does |
|---|---|---|
| Kubelet heartbeat | 5 s | `POST /nodes/{name}/heartbeat` |
| Kubelet pod sync | 2 s | `GET /pods?node=me`; start `Pending`, stop `Terminating`, report exits |
| Scheduler | 1 s | `GET /pods?unscheduled=true` + `GET /nodes` → `PUT /pods/{id}/binding` |
| Controller manager | 2 s | Compare each deployment's `replicas` with its active pods → `POST`/`DELETE /pods` |
| Node monitor | 5 s | `GET /nodes`; mark stale nodes `NotReady` |

## `GET /watch` (later milestone)

Server-sent events stream of changes, so loops can react immediately instead
of polling. Proposed event shape:

```json
{ "type": "Modified", "kind": "Pod", "object": { /* Pod */ } }
```

`type` ∈ `Added | Modified | Deleted`, `kind` ∈ `Pod | Node | Deployment`.
Optional filter: `GET /watch?kind=Pod`.

## Kubelet's own API (called only by the API server)

| Method & path | Response |
|---|---|
| `GET /containers/{container_id}/logs` | `200 text/plain` |
| `GET /healthz` | `200 "ok"` |

Default kubelet port: `10250`.
