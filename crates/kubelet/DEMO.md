# Mini-Kubernetes — 5-minute live demo

*(Private notes — not committed. Full explanations: `WALKTHROUGH.md` §5–6.)*

The demo is driven by **`scripts/demo.sh`**: each step shows the command and what to say, waits for **Enter**,
runs the real commands, and waits until the cluster has done its part. Nothing is typed live.
Rehearsed 2026-12-09: all 9 steps pass; ~55 s of machine time → **~5 min with talking**.

---

## 1. Before the demo

**The day before**
```bash
cargo build -p apiserver -p controlplane -p kubelet -p cli
docker pull nginxdemos/hello:plain-text
DEMO_AUTO=1 scripts/demo.sh            # full rehearsal without pauses (~1 min); must end with "Demo complete"
scripts/local-cluster.sh down --clean
```

**10 minutes before**
1. Docker Desktop running. Close other apps using port **6443** or **10251–10253**.
2. Terminal font large (⌘+ a few times). Dark theme works best with the colours.
3. Start from nothing:
   ```bash
   scripts/local-cluster.sh down --clean
   scripts/local-cluster.sh up              # waits until 3 nodes are Ready
   ```

**Terminal layout** (side by side):
| Left (you drive) | Right (audience watches) |
|---|---|
| `scripts/demo.sh` | `target/debug/mkctl get pods --watch` |

The right side shows every pod change live (green Added / red Deleted, coloured status), so the audience sees
the system react while you talk.

---

## 2. The demo (press Enter between steps)

Start: `scripts/demo.sh` → it checks the cluster, removes leftovers from earlier runs, says **Ready** → Enter.

| # | Step (≈ time) | What runs | Say | Point at |
|---|---|---|---|---|
| — | **Intro** (20 s) | — | "A small Kubernetes in Rust: you say *what* you want, the system keeps it true — even when things break. Three parts: API server + database (Member 1), control plane (Member 2), and the kubelet on each worker (me)." | — |
| 1 | **The cluster** (20 s) | `mkctl get nodes` | "3 workers. Each runs a kubelet that registered itself and heartbeats every 5 s. FREE/TOTAL is what the scheduler can still give out." | LAST HEARTBEAT resets |
| 2 | **Deploy** (40 s) | `mkctl apply -f examples/hello.yaml` | "This only *saves the wish*. Controller creates 3 pods → scheduler spreads them → each kubelet pulls the image and starts a container with CPU/memory limits." | right terminal: Pending → Running, **one per worker** |
| 3 | **It's real** (20 s) | `curl` each pod's port | "Three different containers answer — one on each worker." | 3 different `Server name`s |
| 4 | **Logs** (20 s) | `mkctl logs <pod> --tail 2` | "Logs aren't in the database: API server → the kubelet on that pod's node → Docker." | the curl request in the log |
| 5 | **Crash** (40 s) | `docker kill <container>` | "We kill a container behind the system's back. The kubelet reports **Failed** — it never restarts it itself — and the controller replaces the pod." | red Failed → new pod Running; back to 3 |
| 6 | **Scale** (40 s) | `scale … --replicas 6`, then `3` | "Up: new pods spread out. Down: pods go Terminating, the kubelet stops the container, *then* the pod is deleted and its resources freed." | 6 → 3; grey Terminating |
| 7 | **Worker dies** (50 s) | `scripts/local-cluster.sh stop-node worker-2` | "Heartbeats stop. After 20 s the node monitor marks it **NotReady**, and its pods are recreated on healthy workers." *(fill the wait — see below)* | NotReady in red; pods move (~25 s) |
| 8 | **Worker returns** (30 s) | `scripts/local-cluster.sh start-node worker-2` | "It re-registers, finds a container whose pod now runs elsewhere, and removes it. **No duplicates.**" | `docker ps`: one container per pod |
| 9 | **Delete** (20 s) | `mkctl delete deployment hello` | "Everything goes Terminating, every kubelet stops its containers. Nothing left." | `No pods found.`, 0 containers |
| — | **Close** (20 s) | — | "Any part can crash or restart — kubelet, control plane, even the API server — the state is in one place and everything rebuilds from it." | — |

**Filling the ~25 s wait in step 7** (pick one):
- "Why 20 s? Short enough to recover fast, long enough that one slow heartbeat doesn't make a node flicker."
- "Notice: the controller never talks to the worker — it only sees that the node is NotReady in the API server."
- "On one laptop the dead worker's container keeps running for now — all workers share one Docker. It disappears
  the moment the worker comes back (next step). On a real dead machine it would be gone with the machine."

After step 9 the cluster keeps running for questions. Afterwards: `scripts/local-cluster.sh down --clean`.

---

## 3. If something goes wrong

| Problem | Do this |
|---|---|
| `demo.sh` stops with `error: timed out …` | Say "let's look", run `mkctl get pods` / `mkctl get nodes`, then continue by hand (section 4) from that step |
| "expected 3 Ready nodes" at the start | `scripts/local-cluster.sh down --clean && scripts/local-cluster.sh up`, then `scripts/demo.sh` again |
| Port 6443 in use | another API server is running: `scripts/local-cluster.sh down --clean`; still busy → `pkill -f target/debug/apiserver` |
| First deploy slow (Pending for long) | image not pulled: it's downloading — say "first run pulls the image"; pull it beforehand next time |
| A step looks odd | `scripts/local-cluster.sh logs worker-1` (coloured) — WARN/ERROR lines say why |
| Ran `scripts/failover-test.sh` before? | fine since the `lib.sh` fix; it cleans up after itself |

---

## 4. Manual fallback (same demo, typed by hand)
```bash
alias mk=target/debug/mkctl
mk get nodes                                                     # 1
mk apply -f examples/hello.yaml; sleep 8; mk get pods            # 2
for p in $(mk get pods | grep -o '80->[0-9]*' | cut -d'>' -f2); do curl -s localhost:$p | grep "Server name"; done   # 3
mk logs <pod> --tail 2                                           # 4
docker kill $(docker ps -q --filter label=minik8s.pod.id=<pod>)  # 5
sleep 5; mk get pods
mk scale deployment hello --replicas 6; sleep 6; mk get pods     # 6
mk scale deployment hello --replicas 3; sleep 6; mk get pods
scripts/local-cluster.sh stop-node worker-2                      # 7
sleep 30; mk get nodes; mk get pods
scripts/local-cluster.sh start-node worker-2                     # 8
sleep 5; docker ps --filter label=minik8s.managed=true --format 'table {{.Names}}\t{{.Label "minik8s.node"}}'
mk delete deployment hello; sleep 5; mk get pods                 # 9
```

---

## 5. Likely questions (short answers)
| Question | Answer |
|---|---|
| Why doesn't the kubelet restart a crashed container? | One owner per decision: the kubelet reports, the controller decides (with backoff for crash loops). |
| What if the API server goes down? | Containers keep running; every loop waits and retries; state is in SQLite. (`scripts/local-cluster.sh restart-apiserver 10` shows it.) |
| What if the kubelet restarts? | It finds its containers by label and adopts them — nothing restarted or duplicated. |
| Why is delete two steps? | Resources are freed only once the container has really stopped, so nodes are never overbooked. |
| How does the scheduler choose? | Ready nodes with enough free CPU/memory → fewest pods of the same app (spread) → most free → name. |
| What's stored in the database? | Deployments (the wish), pods (each copy + node + phase), nodes (size, free, heartbeat). Not logs. |
| How is this like real Kubernetes? | Same design: API server + store, scheduler, controllers, kubelet per node. Left out: networking, storage, security. |
| How was it tested? | 265 automated tests (CI) + Member 2's failover test on real Docker + this demo, rehearsed end to end. |
