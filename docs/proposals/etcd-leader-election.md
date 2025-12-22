# KEP: Etcd-Based Leader Election for Reduced Kubeapi Coupling

## Summary

This proposal introduces an alternative leader election backend using etcd instead of the Kubernetes Lease API. This reduces coupling between the Kong Ingress Controller and the Kubernetes API server, enabling the controller to maintain high availability even during kubeapi outages.

## Motivation

### Problem Statement

The current Kong Ingress Controller uses the Kubernetes Lease API for leader election. This creates a tight coupling with kubeapi:

1. **Single Point of Failure**: If kubeapi becomes unavailable, leader election fails, and the controller cannot function even if the Kong Gateway dataplane is healthy.

2. **Network Partition Sensitivity**: In network partition scenarios where the controller can reach Kong but not kubeapi, the controller becomes non-functional.

3. **Startup Dependency**: New controller pods cannot start if kubeapi is unavailable, even if they could otherwise participate in leader election.

### Goals

- Provide an alternative leader election mechanism that doesn't depend on kubeapi
- Allow controller pods to survive temporary kubeapi outages
- Maintain backward compatibility with existing Kubernetes Lease-based election
- Export metrics for monitoring the kubeapi connectivity state

### Non-Goals

- Replace Kubernetes Lease API as the default leader election mechanism
- Provide automatic failover between election backends
- Support other distributed coordination systems (Consul, ZooKeeper, etc.)

## Proposal

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    Kong Ingress Controller                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  ┌──────────────────┐    ┌──────────────────┐                   │
│  │  Leader Election │    │  Circuit Breaker │                   │
│  │     Backend      │    │   (kubeapi)      │                   │
│  └────────┬─────────┘    └────────┬─────────┘                   │
│           │                       │                              │
│     ┌─────┴─────┐                │                              │
│     │           │                │                              │
│     ▼           ▼                ▼                              │
│  ┌──────┐  ┌────────┐     ┌───────────┐                        │
│  │ Lease│  │  Etcd  │     │ Kubernetes│                        │
│  │ API  │  │        │     │    API    │                        │
│  └──────┘  └────────┘     └───────────┘                        │
│     │           │                │                              │
└─────┼───────────┼────────────────┼──────────────────────────────┘
      │           │                │
      ▼           ▼                ▼
┌──────────┐ ┌────────┐    ┌───────────┐
│Kubernetes│ │  Etcd  │    │Kubernetes │
│   API    │ │Cluster │    │   API     │
└──────────┘ └────────┘    └───────────┘
```

### Component Design

#### 1. Etcd Leader Election Backend

**Location**: `internal/leaderelection/etcd/`

Implements the `k8s.io/client-go/tools/leaderelection/resourcelock.Interface`:

```go
type EtcdLock struct {
    client       *clientv3.Client
    key          string
    identity     string
    leaseDuration time.Duration
    leaseID      clientv3.LeaseID
}

func (l *EtcdLock) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error)
func (l *EtcdLock) Create(ctx context.Context, ler resourcelock.LeaderElectionRecord) error
func (l *EtcdLock) Update(ctx context.Context, ler resourcelock.LeaderElectionRecord) error
func (l *EtcdLock) RecordEvent(string)
func (l *EtcdLock) Identity() string
func (l *EtcdLock) Describe() string
```

**Key Features**:
- Uses etcd lease mechanism for leader TTL
- Automatic lease renewal via keepalive
- Atomic compare-and-swap for leader transitions
- Compatible with controller-runtime's leader election

#### 2. Circuit Breaker for Kubeapi Connectivity

**Location**: `internal/manager/circuitbreaker/`

Handles temporary kubeapi unavailability during startup:

```go
type Tracker struct {
    state           State  // Open or Closed
    retryCount      int
    lastError       string
    lastStateChange time.Time
}

func (t *Tracker) Open(err error)   // Mark kubeapi as unavailable
func (t *Tracker) Close()           // Mark kubeapi as available
func (t *Tracker) IsOpen() bool
func (t *Tracker) GetRetryCount() int
```

**Prometheus Metrics**:
| Metric | Type | Description |
|--------|------|-------------|
| `ingress_controller_kubeapi_circuit_breaker_state` | Gauge | 1=open, 0=closed |
| `ingress_controller_kubeapi_circuit_breaker_retry_count` | Gauge | Current retry count |
| `ingress_controller_kubeapi_circuit_breaker_open_duration_seconds` | Gauge | How long circuit is open |
| `ingress_controller_kubeapi_circuit_breaker_retries_total` | Counter | Total retry attempts |

#### 3. Early Health Server Start

For etcd backend, the health server starts BEFORE manager creation:

```
Standard Flow (Lease backend):
  1. Create Manager (requires kubeapi)
  2. Start Health Server
  3. Start Manager

Etcd Backend Flow:
  1. Start Health Server          ← Pod becomes alive immediately
  2. Create Manager (retries kubeapi with circuit breaker)
  3. Start Manager
```

This ensures the pod passes liveness probes while waiting for kubeapi.

### Configuration

#### CLI Flag

```bash
--leader-election-backend=etcd   # Options: "lease" (default), "etcd"
```

#### Environment Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `ETCD_ENDPOINTS` | Yes | Comma-separated etcd endpoints |
| `ETCD_USERNAME` | No | Username for authentication |
| `ETCD_PASSWORD` | No | Password for authentication |
| `ETCD_CERT_FILE` | No | Path to client certificate |
| `ETCD_KEY_FILE` | No | Path to client key |
| `ETCD_CA_FILE` | No | Path to CA certificate |

#### Example Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kong-ingress-controller
spec:
  template:
    spec:
      containers:
      - name: controller
        args:
        - --leader-election-backend=etcd
        env:
        - name: ETCD_ENDPOINTS
          value: "etcd-0.etcd:2379,etcd-1.etcd:2379,etcd-2.etcd:2379"
        - name: ETCD_USERNAME
          valueFrom:
            secretKeyRef:
              name: etcd-credentials
              key: username
        - name: ETCD_PASSWORD
          valueFrom:
            secretKeyRef:
              name: etcd-credentials
              key: password
```

### Behavior During Kubeapi Outage

| Scenario | Lease Backend | Etcd Backend |
|----------|---------------|--------------|
| Kubeapi down, leader running | Leader loses lease, stops working | Leader continues (election via etcd) |
| Kubeapi down, new pod starting | Pod crashes (CrashLoopBackOff) | Pod stays Running 0/1, retries |
| Kubeapi recovers | Pod restarts, re-elects | Pod becomes 1/1, continues |

### Pod States

```
Running 1/1  = Fully functional (leader or follower)
Running 0/1  = Alive but initializing (kubeapi circuit breaker open)
CrashLoop    = Should not happen with etcd backend
```

## Implementation

### Phase 1: Etcd Leader Election (Completed)

- [x] Implement `resourcelock.Interface` for etcd
- [x] Add etcd configuration from environment variables
- [x] Integrate with controller-runtime manager
- [x] Add unit tests

### Phase 2: Circuit Breaker (Completed)

- [x] Create circuit breaker state tracker
- [x] Add Prometheus metrics
- [x] Modify startup flow for etcd backend
- [x] Integration testing

### Phase 3: Documentation (In Progress)

- [x] Design document (this file)
- [ ] User documentation
- [ ] Runbook for operations

## Alternatives Considered

### 1. Startup Probe with Long Timeout

**Approach**: Use Kubernetes `startupProbe` with long timeout instead of circuit breaker.

**Rejected because**:
- Requires cluster-level configuration changes
- Doesn't provide metrics for monitoring
- Less flexible than code-based solution

### 2. Lazy Initialization

**Approach**: Start manager without kubeapi, lazily connect later.

**Rejected because**:
- Requires significant refactoring of controller-runtime integration
- More complex state management
- Current approach achieves same goal with less code change

### 3. Sidecar for Leader Election

**Approach**: Use a separate sidecar container for leader election.

**Rejected because**:
- Adds operational complexity
- Requires IPC between containers
- Harder to debug

## Security Considerations

1. **Etcd Credentials**: Should be stored in Kubernetes Secrets, not ConfigMaps
2. **TLS**: Production deployments should use TLS for etcd connections
3. **Network Policy**: Etcd should be isolated from untrusted networks

## Testing

### Unit Tests

- `internal/leaderelection/etcd/config_test.go` - Configuration parsing
- `internal/leaderelection/etcd/resourcelock_test.go` - Lock operations

### Integration Tests

Manual testing performed:
1. Scale to 2 replicas - Leader election works
2. Kill leader pod - Failover in ~17 seconds
3. Block kubeapi with NetworkPolicy - Election continues via etcd
4. New pod with blocked kubeapi - Pod survives, retries, recovers

## Rollout Plan

1. **Alpha**: Feature flag disabled by default
2. **Beta**: Feature flag enabled, documented
3. **GA**: Consider as default for new installations

## References

- [Kubernetes Leader Election](https://kubernetes.io/docs/concepts/cluster-administration/lease/)
- [etcd Lease API](https://etcd.io/docs/v3.5/learning/api/#lease-api)
- [controller-runtime Leader Election](https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/leaderelection)
