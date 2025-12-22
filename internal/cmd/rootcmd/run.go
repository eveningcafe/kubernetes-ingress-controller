package rootcmd

import (
	"context"
	"fmt"
	"io"
	"os/signal"
	"sync"

	"sigs.k8s.io/controller-runtime/pkg/healthz"

	"github.com/kong/kubernetes-ingress-controller/v3/internal/health"
	"github.com/kong/kubernetes-ingress-controller/v3/internal/logging"
	"github.com/kong/kubernetes-ingress-controller/v3/internal/manager/circuitbreaker"
	"github.com/kong/kubernetes-ingress-controller/v3/pkg/manager"
	managercfg "github.com/kong/kubernetes-ingress-controller/v3/pkg/manager/config"
)

// Run sets up a default stderr logger and starts the controller manager.
func Run(ctx context.Context, c managercfg.Config, output io.Writer) error {
	logger, err := logging.SetupLoggers(c, output)
	if err != nil {
		return fmt.Errorf("failed to initialize logger: %w", err)
	}

	ctx, err = SetupSignalHandler(ctx, c, logger)
	if err != nil {
		return fmt.Errorf("failed to setup signal handler: %w", err)
	}
	defer signal.Ignore(shutdownSignals...)

	// Create circuit breaker tracker for monitoring kubeapi connectivity.
	cbTracker := circuitbreaker.NewTracker()

	// For etcd-based leader election, start health server BEFORE manager creation.
	// This allows the pod to stay alive while waiting for kubeapi to become available.
	// The manager creation may block during kubeapi retries, but the pod won't be killed
	// by liveness probes because the health server is already running.
	if c.LeaderElectionBackend == managercfg.LeaderElectionBackendEtcd {
		logger.Info("Using etcd backend - starting health server before manager creation")

		// Create a thread-safe holder for the manager once it's ready.
		var managerHolder struct {
			sync.RWMutex
			m *manager.Manager
		}

		// Start health server immediately with:
		// - Liveness: always pass (healthz.Ping)
		// - Readiness: check if manager is ready, or return "initializing" if manager not created yet
		readinessCheck := health.NewHealthCheckerFromFunc(func() error {
			managerHolder.RLock()
			defer managerHolder.RUnlock()
			if managerHolder.m == nil {
				// Manager not yet created - pod is initializing but alive.
				// Check circuit breaker state for detailed status.
				if cbTracker.IsOpen() {
					logger.Info("Health check: manager initializing, kubeapi circuit breaker open",
						"retryCount", cbTracker.GetRetryCount(),
						"openDuration", cbTracker.GetOpenDuration(),
					)
				}
				return fmt.Errorf("manager initializing (kubeapi retries: %d)", cbTracker.GetRetryCount())
			}
			return managerHolder.m.IsReady()
		})

		logger.Info("Starting standalone health check server (before manager)")
		health.NewHealthCheckServer(
			healthz.Ping, readinessCheck,
		).Start(ctx, c.ProbeAddr, logger.WithName("health-check"))

		// Single manager with the same ID.
		mid := manager.NewRandomID()

		// Create manager (may block while retrying kubeapi connection).
		m, err := manager.NewManagerWithCircuitBreaker(ctx, mid, logger, c, cbTracker)
		if err != nil {
			return fmt.Errorf("failed to create manager: %w", err)
		}

		// Store the manager so readiness checks can use it.
		managerHolder.Lock()
		managerHolder.m = m
		managerHolder.Unlock()

		logger.Info("Manager created successfully, circuit breaker closed")
		cbTracker.Close()

		return m.Run(ctx)
	}

	// Standard flow for non-etcd backends (original behavior).
	mid := manager.NewRandomID()

	m, err := manager.NewManager(ctx, mid, logger, c)
	if err != nil {
		return fmt.Errorf("failed to create manager: %w", err)
	}

	logger.Info("Starting standalone health check server")
	health.NewHealthCheckServer(
		healthz.Ping, health.NewHealthCheckerFromFunc(m.IsReady),
	).Start(ctx, c.ProbeAddr, logger.WithName("health-check"))

	return m.Run(ctx)
}
