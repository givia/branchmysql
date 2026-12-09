# Distributed traces: architecture

This document describes how the distributed trace protocol
([DIST_PROTOCOL.md](DIST_PROTOCOL.md)) is built: components, where state
lives, and the message sequences of the main paths. The single-server design
it extends is in [TRACE_ARCHITECTURE.md](TRACE_ARCHITECTURE.md).

## 1. Components

```mermaid
flowchart LR
  subgraph clients[Application]
    GW[gateway]
    H[hotel service]
    P[pricing service]
    R[room service]
  end
  subgraph tier_a[database a]
    PA[proxy a<br/>SQL :3307 + participant API :8091]
    MA[(MySQL a<br/>app + _bm_* metadata)]
  end
  subgraph tier_b[database b]
    PB[proxy b]
    MB[(MySQL b)]
  end
  subgraph tier_c[database c]
    PC[proxy c]
    MC[(MySQL c)]
  end
  CO[coordinator<br/>stateless HTTP :8090]
  K[(MySQL K<br/>coordinator store)]

  GW -- create / finalize / abort --> CO
  GW -- traceparent + tracestate --> H & P & R
  H -- SQL with sqlcommenter context --> PA
  P --> PB
  R --> PC
  PA --> MA
  PB --> MB
  PC --> MC
  CO --> K
  CO -- prepare / resolve / cleanup<br/>(trace id only) --> PA & PB & PC
  PA & PB & PC -- enlist / decision / abort request --> CO
```

| Component | Code | State |
|---|---|---|
| Coordinator | `cmd/bmdcoord`, `internal/dtrace/coord.go` | none in process: everything in `K` (`dtraces`, `dparts`, `daborts`, `dseq`, `dmeta`, `dbranches`). Any number of instances may run against one `K`. |
| Participant | `internal/dtrace/part.go`, inside each proxy | none in process except a decision cache: sub-traces, abort requests, reservations and the store binding are tables on its own MySQL server |
| Proxy integration | `internal/proxy/dist.go` (+ hooks in `session.go`, `trace.go`, `admin.go`) | per session: global snapshot, recorded epoch |
| Transport | `internal/dtrace/http.go` (production), `internal/dtrace/faults.go` (tests: drop, duplicate, delay, reorder, partition) | — |
| Services | `cmd/bmddemo service`, using `pkg/bmtrace` | none: they only propagate W3C trace context |

**Independence.** Each database runs on its own MySQL server, reached only
by its own proxy. No component opens a transaction that spans two servers.
The only cross-server agreement is the decision row in `K`, written in one
local InnoDB transaction.

## 2. Where the state lives

```mermaid
erDiagram
  dtraces ||--o{ dparts : "participants P(X)"
  dtraces ||--o{ daborts : "abort requests"
  dseq ||--|| dtraces : "g := ++W at decision"
  dtraces {
    string gid PK
    string state "ACTIVE PREPARING COMMITTED ABORTED"
    int s0 "W at creation"
    int gseq "g, commit order"
  }
  dparts {
    string db
    string state "ENLISTED PREPARED REFUSED APPLIED CLEANED"
  }
  _bm_branches {
    int head_revision
    int dist_pending "reserved, undecided revision"
    int dist_epoch "bumped by reserve and resolve"
  }
  _bm_dsub {
    string gid
    int fork_rev
    int ws_branch "private workspace"
    int reserved_rev
    int ws_head
    string state "ACTIVE PREPARED COMMITTED ABORTED"
  }
  _bm_branches ||--o| _bm_dsub : "pending reservation"
```

The left side is in `K`; `_bm_branches`, `_bm_dsub`, `_bm_dsub_aborts` and
`_bm_dmeta(cluster_id, max_g)` are on every participant database.

## 3. Sequences

### 3.1 A workflow that commits

```mermaid
sequenceDiagram
  autonumber
  participant G as gateway
  participant C as coordinator (K)
  participant S as service
  participant Pk as proxy k
  participant Mk as MySQL k
  G->>C: POST /traces {target: feature}
  C->>C: txn: S0 := W, dtraces ACTIVE
  C-->>G: traceparent, tracestate bm=token
  G->>S: request + trace context
  S->>Pk: /*traceparent..,tracestate..*/ UPDATE ...
  Note over Pk: first statement of X on k
  Pk->>C: enlist(X, token, k)
  C->>C: txn: lock X, ACTIVE? dparts(X,k)=ENLISTED
  C-->>Pk: S0, W, cluster_id
  Pk->>Mk: txn: resolve known decisions, doom check,<br/>fork workspace T_k, insert _bm_dsub ACTIVE
  Pk->>Mk: crash guard, lock sub-trace, run UPDATE in T_k, commit
  Pk-->>S: OK
  Note over G,Mk: ... more services, more databases ...
  G->>C: POST /traces/X/finalize
  C->>C: freeze: ACTIVE → PREPARING (P(X) final)
  par every k in P(X)
    C->>Pk: prepare(X)
    Pk->>Mk: txn: lock sub-trace + branch row, validate,<br/>head := R, dist_pending := R, epoch++, PREPARED
    Pk-->>C: YES
  end
  C->>C: decide: all PREPARED, no abort request →<br/>g := ++W, COMMITTED   ◀ commit point
  C-->>G: COMMITTED, g
  par every k (asynchronous; also the proxies' resolver loops)
    C->>Pk: resolve(X)
    Pk->>C: decision(X)
    C-->>Pk: COMMITTED, g, W, cluster_id
    Pk->>Mk: txn: copy T_k ≤ ws_head into feature at R,<br/>dist_pending := 0, epoch++, max_g
    C->>Pk: cleanup(X)
    Pk->>Mk: delete workspace T_k
  end
```

The gateway gets its answer at the commit point (step "decide"); resolution
and cleanup can lag arbitrarily without affecting what readers see.

### 3.2 A read while a reservation is pending

```mermaid
sequenceDiagram
  participant O as observer
  participant Pk as proxy k
  participant Mk as MySQL k
  participant C as coordinator (K)
  O->>Pk: BRANCH SNAPSHOT S; SELECT ... (branch feature)
  Pk->>Mk: SELECT head, dist_pending (+ first trace rev with g > S)
  Mk-->>Pk: head = R, pending = R (trace X)
  alt decision of X cached as decided
    Note over Pk: no round trip
  else
    Pk->>C: decision(X)
    C-->>Pk: state, g, W, cluster_id (fenced: cluster_id bound, W ≥ max_g)
  end
  alt X committed and g ≤ S
    Pk->>Mk: read [T_k ≤ ws_head] over [feature ≤ R] over ancestors
  else undecided, aborted, or g > S
    Pk->>Mk: read [feature ≤ R − 1] over ancestors
  end
  Note over Pk,C: K unreachable → the read is refused (error 1205), never guessed
```

### 3.3 Coordinator crash after the decision

```mermaid
sequenceDiagram
  participant G as gateway
  participant C1 as coordinator (crashes)
  participant K as K
  participant C2 as coordinator (restarted / other instance)
  participant P as proxies
  G->>C1: finalize(X)
  C1->>K: freeze, prepare all, decide COMMITTED g
  Note over C1: crash before resolve
  G--xC1: connection lost: outcome UNKNOWN to the gateway
  Note over P: readers: pending reservation → decision(X) from K → overlay (visible on all databases at once)
  P->>K: resolver loop: decision(X) = COMMITTED → materialize
  C2->>K: recovery: decided, not cleaned → resolve + cleanup
  G->>C2: GET /traces/X → COMMITTED
```

The same holds for a crash before the decision: recovery finds the trace
PREPARING and either decides it (all prepared) or aborts it; readers
meanwhile see the state without `X` everywhere.

### 3.4 Ordinary write racing a reservation

```mermaid
sequenceDiagram
  participant A as app (ordinary, branch feature)
  participant Pk as proxy k
  participant Mk as MySQL k
  participant C as coordinator
  A->>Pk: BEGIN; UPDATE ...
  Pk->>Mk: read dist_pending, dist_epoch = e (pending = 0)
  Pk->>Mk: write into temp revision
  C->>Pk: prepare(X) → epoch e+1, pending R
  A->>Pk: COMMIT
  Pk->>Mk: UPDATE head = head + 1 WHERE dist_pending = 0 AND dist_epoch = e
  Mk-->>Pk: 0 rows
  Pk-->>A: error 1213 (retry the transaction)
```

## 4. Deployment

`dist/docker-compose.yml` defines five MySQL 8.4 servers (`mysql-a`,
`mysql-b`, `mysql-c` for the participants, `mysql-coord` for `K`,
`mysql-oracle` for the independent test oracle) and, in the `stack`
profile, one proxy per participant server, the coordinator (with a restart
policy and an optional crash point), three services and a gateway.
`scripts/dist-demo.sh` runs the scenarios against it.

## 5. Extension points not used by the PoC

* A coordinator per target branch (or a sharded `K`) removes the single
  decision table as a throughput bound; the protocol only requires that
  `W` be one sequence for the traces whose snapshots must be comparable.
* `K` can be any linearizable store with conditional writes (a MySQL group
  replication primary, etcd, Spanner); the participants already refuse a
  store that is not the one they are bound to or has gone back in time.
