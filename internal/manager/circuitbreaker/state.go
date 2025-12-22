package circuitbreaker

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// State represents the current state of the circuit breaker.
type State string

const (
	// StateOpen means the circuit is open - kubeapi is unavailable, retrying.
	StateOpen State = "open"
	// StateClosed means the circuit is closed - kubeapi is available.
	StateClosed State = "closed"
)

// Tracker tracks the state of kubeapi connectivity circuit breaker
// and exports metrics for monitoring.
type Tracker struct {
	mu              sync.RWMutex
	state           State
	retryCount      int
	lastError       string
	lastStateChange time.Time
	startTime       time.Time
}

// Prometheus metrics for circuit breaker state.
var (
	circuitBreakerState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "ingress_controller_kubeapi_circuit_breaker_state",
			Help: "Current state of the kubeapi circuit breaker. 1 = open (kubeapi unavailable, retrying), 0 = closed (kubeapi available).",
		},
		[]string{},
	)

	circuitBreakerRetryCount = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "ingress_controller_kubeapi_circuit_breaker_retry_count",
			Help: "Number of retry attempts to connect to kubeapi.",
		},
		[]string{},
	)

	circuitBreakerOpenDuration = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "ingress_controller_kubeapi_circuit_breaker_open_duration_seconds",
			Help: "Duration in seconds that the circuit breaker has been open (kubeapi unavailable).",
		},
		[]string{},
	)

	circuitBreakerTotalRetries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ingress_controller_kubeapi_circuit_breaker_retries_total",
			Help: "Total number of retry attempts to connect to kubeapi.",
		},
		[]string{},
	)
)

func init() {
	metrics.Registry.MustRegister(
		circuitBreakerState,
		circuitBreakerRetryCount,
		circuitBreakerOpenDuration,
		circuitBreakerTotalRetries,
	)
}

// NewTracker creates a new circuit breaker state tracker.
func NewTracker() *Tracker {
	now := time.Now()
	return &Tracker{
		state:           StateClosed,
		retryCount:      0,
		lastStateChange: now,
		startTime:       now,
	}
}

// Open marks the circuit as open (kubeapi unavailable).
func (t *Tracker) Open(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.state != StateOpen {
		t.state = StateOpen
		t.lastStateChange = time.Now()
	}
	t.retryCount++
	if err != nil {
		t.lastError = err.Error()
	}

	// Update metrics
	circuitBreakerState.WithLabelValues().Set(1)
	circuitBreakerRetryCount.WithLabelValues().Set(float64(t.retryCount))
	circuitBreakerTotalRetries.WithLabelValues().Inc()
	circuitBreakerOpenDuration.WithLabelValues().Set(time.Since(t.lastStateChange).Seconds())
}

// Close marks the circuit as closed (kubeapi available).
func (t *Tracker) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.state = StateClosed
	t.retryCount = 0
	t.lastError = ""
	t.lastStateChange = time.Now()

	// Update metrics
	circuitBreakerState.WithLabelValues().Set(0)
	circuitBreakerRetryCount.WithLabelValues().Set(0)
	circuitBreakerOpenDuration.WithLabelValues().Set(0)
}

// IsOpen returns true if the circuit is open (kubeapi unavailable).
func (t *Tracker) IsOpen() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.state == StateOpen
}

// IsClosed returns true if the circuit is closed (kubeapi available).
func (t *Tracker) IsClosed() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.state == StateClosed
}

// GetState returns the current state.
func (t *Tracker) GetState() State {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.state
}

// GetRetryCount returns the current retry count.
func (t *Tracker) GetRetryCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.retryCount
}

// GetLastError returns the last error message.
func (t *Tracker) GetLastError() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.lastError
}

// GetOpenDuration returns how long the circuit has been open.
// Returns 0 if the circuit is closed.
func (t *Tracker) GetOpenDuration() time.Duration {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.state == StateClosed {
		return 0
	}
	return time.Since(t.lastStateChange)
}

// UpdateMetrics updates the duration metric if circuit is open.
// Should be called periodically.
func (t *Tracker) UpdateMetrics() {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.state == StateOpen {
		circuitBreakerOpenDuration.WithLabelValues().Set(time.Since(t.lastStateChange).Seconds())
	}
}
