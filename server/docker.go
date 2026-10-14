package server

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/client"
	"github.com/itzg/mc-router/server/internal/discoveryconfig"
	"github.com/sirupsen/logrus"
)

type IDockerWatcher interface {
	Start(ctx context.Context) error
}

const (
	DockerRouterLabelProxyProtocol             = "mc-router.proxyProtocol"
	DockerRouterLabelHost                      = "mc-router.host"
	DockerRouterLabelPort                      = "mc-router.port"
	DockerRouterLabelDefault                   = "mc-router.default"
	DockerRouterLabelNetwork                   = "mc-router.network"
	DockerRouterLabelAutoScaleUp               = "mc-router.auto-scale-up"
	DockerRouterLabelAutoScaleDownAfter        = "mc-router.auto-scale-down-after"
	DockerRouterLabelAutoScaleDown             = "mc-router.auto-scale-down"
	DockerRouterLabelAutoScaleWith             = "mc-router.auto-scale-with"
	DockerRouterLabelAutoScaleAsleepMOTD       = "mc-router.auto-scale-asleep-motd"
	DockerRouterLabelAutoScaleLoadingMOTD      = "mc-router.auto-scale-loading-motd"
	DockerRouterLabelAutoScaleWaitTimeout      = "mc-router.auto-scale-wait-timeout"
	DockerRouterLabelAutoScaleFailedMOTD       = "mc-router.auto-scale-failed-motd"
	DockerRouterLabelAutoScaleRestartDelayMOTD = "mc-router.auto-scale-restart-delay-motd"
)

const containerIdLen = 12

const (
	sidecarRetryInitialDelay = 30 * time.Second
	sidecarRetryMaxDelay     = 5 * time.Minute
	sidecarRestartWindow     = time.Minute
)

func sidecarRetryDelay(failures int) time.Duration {
	delay := sidecarRetryInitialDelay
	for i := 1; i < failures && delay < sidecarRetryMaxDelay; i++ {
		delay *= 2
		if delay > sidecarRetryMaxDelay {
			delay = sidecarRetryMaxDelay
		}
	}
	return delay
}

type dockerWatcherConfig struct {
	autoScaleUp   bool
	autoScaleDown bool
	socket        string
	timeout       time.Duration
	apiVersion    string
	network       string
}

func (c *dockerWatcherConfig) apiVersionOpt() client.Opt {
	if c.apiVersion != "" {
		logrus.WithField("apiVersion", c.apiVersion).Debug("Using specific Docker API version")
		return client.WithVersion(c.apiVersion)
	}

	logrus.Debug("Using Docker API version negotiation")
	return client.WithAPIVersionNegotiation()
}

func (c *dockerWatcherConfig) clientOpts() []client.Opt {
	opts := []client.Opt{
		client.FromEnv,
		client.WithTimeout(c.timeout),
		client.WithHTTPHeaders(map[string]string{
			"User-Agent": "mc-router ",
		}),
		c.apiVersionOpt(),
	}
	if c.socket != "" {
		opts = append(opts, client.WithHost(c.socket))
	}
	return opts
}

func NewDockerWatcher(socket string, timeout time.Duration, autoScaleUp bool, autoScaleDown bool, dockerApiVersion string, network string, routes IRoutes) IDockerWatcher {
	return &dockerWatcherImpl{
		config: dockerWatcherConfig{
			socket:        socket,
			timeout:       timeout,
			autoScaleUp:   autoScaleUp,
			autoScaleDown: autoScaleDown,
			apiVersion:    dockerApiVersion,
			network:       network,
		},
		routes: routes,
	}
}

type dockerWatcherImpl struct {
	sync.RWMutex
	config       dockerWatcherConfig
	client       *client.Client
	containerMap map[string]*routableContainer
	sidecars     map[string]*dockerSidecar

	// Sidecar sync scheduling, guarded by monitorLock
	sidecarSyncRunning     bool
	sidecarSyncDirty       bool
	sidecarRetryTimer      *time.Timer
	sidecarRetryAt         time.Time
	sidecarRetryGeneration int

	monitorLock sync.Mutex
	routes      IRoutes
}

// dockerSidecar is a container kept running while any of the backends it names
// is running, and stopped once all of them have stopped.
type dockerSidecar struct {
	containerId string
	name        string
	hosts       []string
	running     bool
	lastStarted time.Time
	failures    int
	retryAfter  time.Time
}

func (s *dockerSidecar) String() string {
	if s == nil {
		return ""
	}
	return fmt.Sprintf("dockerSidecar{containerId=%s, name=%s, hosts=%v, running=%t}", shortContainerId(s.containerId), s.name, s.hosts, s.running)
}

func (s *dockerSidecar) logger() *logrus.Entry {
	return logrus.WithFields(logrus.Fields{
		"scalingTarget": NewDockerScalingTarget(s.containerId, s.name),
		"backendHosts":  s.hosts,
	})
}

func (w *dockerWatcherImpl) makeWakerFunc(rc *routableContainer) WakerFunc {
	if rc == nil || !rc.autoScaleUp {
		return nil
	}
	return func(ctx context.Context) (string, error) {
		containerId := rc.containerId
		if containerId == "" {
			return "", fmt.Errorf("missing container id for wake")
		}
		if err := w.ensureContainerRunning(ctx, containerId); err != nil {
			return "", err
		}

		inspect, err := w.client.ContainerInspect(ctx, containerId)
		if err != nil {
			return "", err
		}
		data, ok := w.parseContainerData(&inspect)
		if !ok {
			return "", fmt.Errorf("failed to parse container data after starting")
		}
		if data.ip == "" {
			return "", fmt.Errorf("container has no accessible IP after starting")
		}
		endpoint := net.JoinHostPort(data.ip, strconv.Itoa(int(data.port)))

		// Route table updates via Docker `start`/`network connect` events.

		// Wait until the container is reachable
		deadline := time.Now().Add(60 * time.Second)
		for {
			conn, err := net.DialTimeout("tcp", endpoint, 1*time.Second)
			if err == nil {
				_ = conn.Close()
				break
			}
			if ctx.Err() != nil {
				return endpoint, ctx.Err()
			}
			if time.Now().After(deadline) {
				return endpoint, fmt.Errorf("timeout waiting for container to become reachable at %s", endpoint)
			}
			select {
			case <-ctx.Done():
				return endpoint, ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
		}

		return endpoint, nil
	}
}

func (w *dockerWatcherImpl) makeSleeperFunc(rc *routableContainer) SleeperFunc {
	if rc == nil || !rc.autoScaleDown {
		return nil
	}
	return func(ctx context.Context) error {
		containerId := rc.containerId
		if containerId == "" {
			return fmt.Errorf("missing container id for sleep")
		}
		return w.stopContainer(ctx, containerId)
	}
}

// ensureContainerRunning starts or unpauses the container if it is not running.
func (w *dockerWatcherImpl) ensureContainerRunning(ctx context.Context, containerId string) error {
	inspect, err := w.client.ContainerInspect(ctx, containerId)
	if err != nil {
		return err
	}
	if inspect.State == nil {
		return fmt.Errorf("unable to determine container state")
	}
	// If paused, unpause; if not running, start; otherwise no-op
	if inspect.State.Paused {
		logrus.WithFields(logrus.Fields{"containerId": containerId}).Debug("Unpausing container")
		return w.client.ContainerUnpause(ctx, containerId)
	}
	if !inspect.State.Running {
		logrus.WithFields(logrus.Fields{"containerId": containerId}).Debug("Starting container")
		return w.client.ContainerStart(ctx, containerId, container.StartOptions{})
	}
	return nil
}

// stopContainer gracefully stops the container if it is running.
func (w *dockerWatcherImpl) stopContainer(ctx context.Context, containerId string) error {
	inspect, err := w.client.ContainerInspect(ctx, containerId)
	if err != nil {
		return err
	}
	if inspect.State != nil && inspect.State.Running {
		// Graceful stop with 60s timeout
		timeout := 60
		logrus.WithFields(logrus.Fields{"containerId": containerId}).Debug("Stopping container")
		return w.client.ContainerStop(ctx, containerId, container.StopOptions{Timeout: &timeout})
	}
	return nil
}

// reconcileSidecarsLocked returns the IDs of the sidecars whose running state
// no longer matches the desired one and that are not waiting to retry. Caller
// must hold monitorLock.
func (w *dockerWatcherImpl) reconcileSidecarsLocked() (starts, stops []string) {
	now := time.Now()
	for containerId, sidecar := range w.sidecars {
		running := w.anyBackendRunningLocked(sidecar.hosts)
		if running == sidecar.running || now.Before(sidecar.retryAfter) {
			continue
		}
		if running {
			starts = append(starts, containerId)
		} else {
			stops = append(stops, containerId)
		}
	}
	slices.Sort(starts)
	slices.Sort(stops)
	return
}

// anyBackendRunningLocked reports whether any backend named by hosts is
// currently running. Caller must hold monitorLock.
func (w *dockerWatcherImpl) anyBackendRunningLocked(hosts []string) bool {
	for _, host := range hosts {
		if rc, ok := w.containerMap[host]; ok && rc.running {
			return true
		}
	}
	return false
}

// sidecarsNeedSyncLocked reports whether any sidecar is out of its desired
// state and ready to be synced. Caller must hold monitorLock.
func (w *dockerWatcherImpl) sidecarsNeedSyncLocked() bool {
	now := time.Now()
	for _, sidecar := range w.sidecars {
		if w.anyBackendRunningLocked(sidecar.hosts) != sidecar.running && !now.Before(sidecar.retryAfter) {
			return true
		}
	}
	return false
}

// nextSidecarRetryLocked returns the earliest time a sidecar in backoff should
// be retried, or the zero time when none is waiting. Caller must hold
// monitorLock.
func (w *dockerWatcherImpl) nextSidecarRetryLocked(now time.Time) time.Time {
	var next time.Time
	for _, sidecar := range w.sidecars {
		if w.anyBackendRunningLocked(sidecar.hosts) == sidecar.running || !sidecar.retryAfter.After(now) {
			continue
		}
		if next.IsZero() || sidecar.retryAfter.Before(next) {
			next = sidecar.retryAfter
		}
	}
	return next
}

// performSidecarChanges starts and stops the given sidecars. It is best-effort:
// failures are logged and never affect the backend's own scaling. Each change is
// re-checked, since a reconciliation is only a snapshot and its sidecar may have
// been unregistered or changed meanwhile.
func (w *dockerWatcherImpl) performSidecarChanges(ctx context.Context, starts, stops []string) {
	for _, containerId := range starts {
		sidecar, ok := w.pendingSidecar(containerId, true)
		if !ok {
			continue
		}
		logger := sidecar.logger()
		logger.Info("Starting sidecar container")
		if err := w.ensureContainerRunning(ctx, containerId); err != nil {
			delay := w.recordSidecarFailure(containerId)
			logger.WithField("retryIn", delay).WithError(err).Warn("Failed to start sidecar container")
			continue
		}
		w.setSidecarRunning(containerId, true)
		logger.Info("Started sidecar container")
	}
	for _, containerId := range stops {
		sidecar, ok := w.pendingSidecar(containerId, false)
		if !ok {
			continue
		}
		logger := sidecar.logger()
		logger.Info("Stopping sidecar container")
		if err := w.stopContainer(ctx, containerId); err != nil {
			delay := w.recordSidecarFailure(containerId)
			logger.WithField("retryIn", delay).WithError(err).Warn("Failed to stop sidecar container")
			continue
		}
		w.setSidecarRunning(containerId, false)
		logger.Info("Stopped sidecar container")
	}
}

// pendingSidecar returns the current registration of a sidecar if it still
// needs the requested state. Caller must not hold monitorLock.
func (w *dockerWatcherImpl) pendingSidecar(containerId string, desiredRunning bool) (dockerSidecar, bool) {
	w.monitorLock.Lock()
	defer w.monitorLock.Unlock()

	sidecar, ok := w.sidecars[containerId]
	if !ok || sidecar.running == desiredRunning ||
		time.Now().Before(sidecar.retryAfter) ||
		w.anyBackendRunningLocked(sidecar.hosts) != desiredRunning {
		return dockerSidecar{}, false
	}
	return *sidecar, true
}

// setSidecarRunning records the state reached by a change so the next
// reconciliation does not repeat it.
func (w *dockerWatcherImpl) setSidecarRunning(containerId string, running bool) {
	w.monitorLock.Lock()
	defer w.monitorLock.Unlock()
	if sidecar, ok := w.sidecars[containerId]; ok {
		sidecar.running = running
		if running {
			sidecar.lastStarted = time.Now()
		}
		sidecar.failures = 0
		sidecar.retryAfter = time.Time{}
	}
}

// recordSidecarFailure delays the next attempt for a sidecar so a failing or
// crash-looping sidecar cannot be retried on every Docker event.
func (w *dockerWatcherImpl) recordSidecarFailure(containerId string) time.Duration {
	w.monitorLock.Lock()
	defer w.monitorLock.Unlock()
	sidecar, ok := w.sidecars[containerId]
	if !ok {
		return 0
	}
	sidecar.failures++
	delay := sidecarRetryDelay(sidecar.failures)
	sidecar.retryAfter = time.Now().Add(delay)
	return delay
}

// scheduleSidecarSync starts a background sidecar sync if one is needed, marks
// the running one as dirty, or arranges a retry for sidecars in backoff.
func (w *dockerWatcherImpl) scheduleSidecarSync(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}

	w.monitorLock.Lock()
	if w.sidecarSyncRunning {
		w.sidecarSyncDirty = true
		w.monitorLock.Unlock()
		return
	}
	now := time.Now()
	if w.sidecarsNeedSyncLocked() {
		w.sidecarSyncRunning = true
		w.monitorLock.Unlock()
		go w.runSidecarSync(ctx)
		return
	}
	next := w.nextSidecarRetryLocked(now)
	if next.IsZero() {
		w.monitorLock.Unlock()
		return
	}
	if w.sidecarRetryTimer != nil {
		if !w.sidecarRetryAt.After(next) {
			w.monitorLock.Unlock()
			return
		}
		w.sidecarRetryTimer.Stop()
	}
	w.sidecarRetryGeneration++
	generation := w.sidecarRetryGeneration
	w.sidecarRetryAt = next
	w.sidecarRetryTimer = time.AfterFunc(time.Until(next), func() {
		w.monitorLock.Lock()
		if w.sidecarRetryGeneration != generation {
			w.monitorLock.Unlock()
			return
		}
		w.sidecarRetryTimer = nil
		w.sidecarRetryAt = time.Time{}
		w.monitorLock.Unlock()
		w.scheduleSidecarSync(ctx)
	})
	w.monitorLock.Unlock()
}

// runSidecarSync applies sidecar changes until no further sync was requested
// meanwhile. Only one of these runs at a time.
func (w *dockerWatcherImpl) runSidecarSync(ctx context.Context) {
	for {
		w.monitorLock.Lock()
		starts, stops := w.reconcileSidecarsLocked()
		w.monitorLock.Unlock()

		w.performSidecarChanges(ctx, starts, stops)

		w.monitorLock.Lock()
		if !w.sidecarSyncDirty {
			w.sidecarSyncRunning = false
			w.monitorLock.Unlock()
			// Arm a retry timer, if a sidecar failed during this pass.
			w.scheduleSidecarSync(ctx)
			return
		}
		w.sidecarSyncDirty = false
		w.monitorLock.Unlock()
	}
}

// setContainerSidecarLocked records or clears the sidecar registration for a
// single container. Caller must hold monitorLock.
func (w *dockerWatcherImpl) setContainerSidecarLocked(containerId string, sidecar *dockerSidecar) {
	existing, tracked := w.sidecars[containerId]
	if sidecar == nil || len(sidecar.hosts) == 0 {
		if !tracked {
			return
		}
		delete(w.sidecars, containerId)
		logrus.WithField("sidecar", existing).Debug("DELETE")
		return
	}
	if tracked {
		wasRunning := existing.running
		nameChanged := existing.name != sidecar.name
		hostsChanged := !slices.Equal(existing.hosts, sidecar.hosts)

		existing.running = sidecar.running
		existing.name = sidecar.name
		existing.hosts = sidecar.hosts

		desiredRunning := w.anyBackendRunningLocked(sidecar.hosts)
		if hostsChanged || desiredRunning == sidecar.running {
			existing.failures = 0
			existing.retryAfter = time.Time{}
		} else if wasRunning && !sidecar.running {
			// A sidecar stopped shortly after we started it is probably in a
			// crash loop. Back off before starting it again.
			if !existing.lastStarted.IsZero() && time.Since(existing.lastStarted) < sidecarRestartWindow {
				existing.failures++
				existing.retryAfter = time.Now().Add(sidecarRetryDelay(existing.failures))
			} else {
				existing.failures = 0
				existing.retryAfter = time.Time{}
			}
		}

		if nameChanged || hostsChanged {
			logrus.WithField("sidecar", existing).Debug("UPDATE")
		}
		return
	}
	w.sidecars[containerId] = sidecar
	logrus.WithField("sidecar", sidecar).Debug("ADD")
}

// replaceSidecarsLocked replaces the tracked sidecar set from a full listing.
// Registrations and retry state of containers whose inspect failed are kept.
// Caller must hold monitorLock.
func (w *dockerWatcherImpl) replaceSidecarsLocked(sidecars []*dockerSidecar, failed map[string]bool) {
	next := make(map[string]*dockerSidecar, len(sidecars))
	for _, sc := range sidecars {
		if sc == nil || len(sc.hosts) == 0 {
			continue
		}
		if existing, ok := w.sidecars[sc.containerId]; ok {
			sc.lastStarted = existing.lastStarted
			sc.failures = existing.failures
			sc.retryAfter = existing.retryAfter
		}
		next[sc.containerId] = sc
	}
	for containerId := range failed {
		if existing, ok := w.sidecars[containerId]; ok {
			next[containerId] = existing
		}
	}
	w.sidecars = next
}

// monitorContainers does a full re-list of Docker containers and reconciles
// the route table against it. Used for initial sync at startup and for
// resync after the event stream reconnects (to catch any events missed
// during disconnect).
func (w *dockerWatcherImpl) monitorContainers(ctx context.Context) error {
	if err := w.resyncContainers(ctx); err != nil {
		logrus.WithError(err).Error("Docker failed to list containers")
		return err
	}

	w.scheduleSidecarSync(ctx)
	return nil
}

// resyncContainers applies a full listing while holding monitorLock.
func (w *dockerWatcherImpl) resyncContainers(ctx context.Context) error {
	w.monitorLock.Lock()
	defer w.monitorLock.Unlock()

	logrus.Trace("Listing Docker containers")
	containers, sidecars, failed, err := w.listContainers(ctx)
	if err != nil {
		return err
	}

	byID := map[string][]*routableContainer{}
	for _, rc := range containers {
		byID[rc.containerId] = append(byID[rc.containerId], rc)
	}

	// Keep the previous routes for containers that could not be inspected, so
	// a transient daemon error does not look like the backend stopped.
	for containerId := range failed {
		for _, rc := range w.containerMap {
			if rc.containerId == containerId {
				byID[containerId] = append(byID[containerId], rc)
			}
		}
	}

	for id, desired := range byID {
		w.applyContainerRoutesLocked(id, desired)
	}

	// Remove entries whose container is no longer present at all
	for name, rc := range w.containerMap {
		if failed[rc.containerId] {
			continue
		}
		if _, present := byID[rc.containerId]; present {
			continue
		}
		delete(w.containerMap, name)
		if name != "" {
			w.routes.RemoveMapping(name)
		} else {
			w.routes.RemoveDefaultRoute()
		}
		logrus.WithField("routableContainer", rc).Debug("DELETE")
	}

	w.replaceSidecarsLocked(sidecars, failed)
	return nil
}

// applyEvent reacts to a single Docker event by reconciling only the routes
// belonging to the affected container — no full re-list.
func (w *dockerWatcherImpl) applyEvent(ctx context.Context, ev events.Message) error {
	containerId := ev.Actor.ID
	if ev.Type == events.NetworkEventType {
		containerId = ev.Actor.Attributes["container"]
	}
	if containerId == "" {
		logrus.WithField("event", ev).Warn("network event missing container attribute, skipping")
		return nil
	}

	var desired []*routableContainer
	var sidecar *dockerSidecar
	if !(ev.Type == events.ContainerEventType && ev.Action == events.ActionDestroy) {
		got, sc, err := w.containersForID(ctx, containerId)
		if err != nil {
			return err
		}
		desired = got
		sidecar = sc
	}

	w.applyContainerEvent(containerId, ev, desired, sidecar)
	w.scheduleSidecarSync(ctx)
	return nil
}

// applyContainerEvent applies a single event's route and sidecar updates under
// monitorLock.
func (w *dockerWatcherImpl) applyContainerEvent(containerId string, ev events.Message, desired []*routableContainer, sidecar *dockerSidecar) {
	w.monitorLock.Lock()
	defer w.monitorLock.Unlock()

	// Only trace events that affect a tracked container — a routed one or a
	// sidecar. Filters out unrelated daemon noise.
	_, trackedSidecar := w.sidecars[containerId]
	relevant := len(desired) > 0 || sidecar != nil || trackedSidecar
	if !relevant {
		for _, rc := range w.containerMap {
			if rc.containerId == containerId {
				relevant = true
				break
			}
		}
	}
	if relevant {
		logrus.WithFields(logrus.Fields{"type": ev.Type, "action": ev.Action, "id": containerId}).Trace("Docker event")
	}

	w.applyContainerRoutesLocked(containerId, desired)
	w.setContainerSidecarLocked(containerId, sidecar)
}

// containersForID inspects a single container and returns its routableContainers
// and sidecar. Returns nil if the container is gone or not relevant.
func (w *dockerWatcherImpl) containersForID(ctx context.Context, containerId string) ([]*routableContainer, *dockerSidecar, error) {
	inspect, err := w.client.ContainerInspect(ctx, containerId)
	if err != nil {
		if cerrdefs.IsNotFound(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	data, ok := w.parseContainerData(&inspect)
	if !ok {
		return nil, nil, nil
	}

	sidecar := w.sidecarFor(containerId, data)

	// sidecar-only containers are not routed
	if len(data.hosts) == 0 {
		return nil, sidecar, nil
	}
	endpoint := ""
	if !data.notRunning {
		endpoint = dockerBackendEndpoint(data.ip, data.port)
	}
	var result []*routableContainer
	scalingTarget := NewDockerScalingTarget(containerId, data.name)
	for _, host := range data.hosts {
		result = append(result, newRoutableContainer(endpoint, host, containerId, data, scalingTarget))
	}
	if data.def != nil && *data.def {
		result = append(result, newRoutableContainer(endpoint, "", containerId, data, scalingTarget))
	}
	return result, sidecar, nil
}

// sidecarFor returns the sidecar registration for a container, or nil.
func (w *dockerWatcherImpl) sidecarFor(containerId string, data parsedDockerContainerData) *dockerSidecar {
	if len(data.autoScaleWith) == 0 {
		return nil
	}
	return &dockerSidecar{
		containerId: containerId,
		name:        data.name,
		hosts:       data.autoScaleWith,
		// A paused container is not active, so it is resumed like a stopped one.
		running: data.running && !data.paused,
	}
}

// applyContainerRoutesLocked reconciles the routes for a single containerId
// against the desired set. Caller must hold monitorLock.
func (w *dockerWatcherImpl) applyContainerRoutesLocked(containerId string, desired []*routableContainer) {
	desiredByName := map[string]*routableContainer{}
	for _, rc := range desired {
		desiredByName[rc.externalName] = rc
	}

	// Drop entries previously owned by this container that are no longer desired
	for name, rc := range w.containerMap {
		if rc.containerId != containerId {
			continue
		}
		if _, keep := desiredByName[name]; keep {
			continue
		}
		delete(w.containerMap, name)
		if name != "" {
			w.routes.RemoveMapping(name)
		} else {
			w.routes.RemoveDefaultRoute()
		}
		logrus.WithField("routableContainer", rc).Debug("DELETE")
	}

	for _, rs := range desired {
		oldRs, exists := w.containerMap[rs.externalName]
		if !exists {
			w.containerMap[rs.externalName] = rs
			wakerFunc := w.makeWakerFunc(rs)
			sleeperFunc := w.makeSleeperFunc(rs)
			options := RouteOptions{
				Waker:         wakerFunc,
				Sleeper:       sleeperFunc,
				AsleepMOTD:    rs.autoScaleAsleepMOTD,
				LoadingMOTD:   rs.autoScaleLoadingMOTD,
				ProxyProtocol: rs.proxyProtocol,
			}
			if rs.externalName != "" {
				w.routes.CreateMapping(rs.externalName, rs.containerEndpoint, rs.scalingTarget, options)
			} else {
				w.routes.SetDefaultRoute(rs.containerEndpoint, rs.scalingTarget, options)
			}
			logrus.WithField("routableContainer", rs).Debug("ADD")
			continue
		}
		if oldRs.Equal(rs) {
			// Running is runtime state used by sidecar reconciliation, so keep
			// it current even when the route itself needs no update.
			oldRs.running = rs.running
			continue
		}
		w.containerMap[rs.externalName] = rs
		wakerFunc := w.makeWakerFunc(rs)
		sleeperFunc := w.makeSleeperFunc(rs)
		options := RouteOptions{
			Waker:         wakerFunc,
			Sleeper:       sleeperFunc,
			AsleepMOTD:    rs.autoScaleAsleepMOTD,
			LoadingMOTD:   rs.autoScaleLoadingMOTD,
			ProxyProtocol: rs.proxyProtocol,
		}
		if rs.externalName != "" {
			w.routes.UpdateMapping(rs.externalName, rs.containerEndpoint, rs.scalingTarget, options)
		} else {
			w.routes.SetDefaultRoute(rs.containerEndpoint, rs.scalingTarget, options)
		}
		logrus.WithFields(logrus.Fields{"old": oldRs, "new": rs}).Debug("UPDATE")
	}
}

func (w *dockerWatcherImpl) Start(ctx context.Context) error {
	var err error

	w.client, err = client.NewClientWithOpts(w.config.clientOpts()...)
	if err != nil {
		return err
	}
	w.containerMap = map[string]*routableContainer{}
	w.sidecars = map[string]*dockerSidecar{}

	logrus.Trace("Performing initial listing of Docker containers")
	if err := w.monitorContainers(ctx); err != nil {
		return err
	}

	// streamEvents will resync on (re)connect and otherwise apply incremental
	// updates from the Docker event stream — no periodic polling.
	go w.streamEvents(ctx)

	logrus.Info("Monitoring Docker for Minecraft containers")
	return nil
}

// streamEvents subscribes to the Docker event stream and triggers reconciliation
// of routes whenever container or network events relevant to routing occur.
// Reconnects with backoff on stream errors (e.g. daemon restart).
func (w *dockerWatcherImpl) streamEvents(ctx context.Context) {
	backoff := time.Second
	const maxBackoff = 30 * time.Second

	for {
		if ctx.Err() != nil {
			logrus.Debug("Stopping Docker monitoring")
			return
		}

		eventFilters := filters.NewArgs(
			filters.Arg("type", string(events.ContainerEventType)),
			filters.Arg("type", string(events.NetworkEventType)),
			filters.Arg("event", string(events.ActionStart)),
			filters.Arg("event", string(events.ActionUnPause)),
			filters.Arg("event", string(events.ActionStop)),
			filters.Arg("event", string(events.ActionDie)),
			filters.Arg("event", string(events.ActionPause)),
			filters.Arg("event", string(events.ActionDestroy)),
			filters.Arg("event", string(events.ActionRename)),
			filters.Arg("event", string(events.ActionConnect)),
			filters.Arg("event", string(events.ActionDisconnect)),
		)

		eventCh, errCh := w.client.Events(ctx, events.ListOptions{Filters: eventFilters})

		// Resync after (re)connecting in case we missed events while disconnected
		if err := w.monitorContainers(ctx); err != nil {
			logrus.WithError(err).Error("Docker resync failed")
		} else {
			backoff = time.Second
		}

	loop:
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-eventCh:
				if !ok {
					break loop
				}
				if err := w.applyEvent(ctx, ev); err != nil {
					logrus.WithError(err).Error("Docker event handling failed")
				}
			case err, ok := <-errCh:
				if !ok {
					break loop
				}
				if ctx.Err() != nil {
					return
				}
				logrus.WithError(err).Warn("Docker event stream error, reconnecting")
				break loop
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (w *dockerWatcherImpl) listContainers(ctx context.Context) ([]*routableContainer, []*dockerSidecar, map[string]bool, error) {
	containers, err := w.client.ContainerList(ctx, container.ListOptions{All: true})
	if err != nil {
		return nil, nil, nil, err
	}

	var result []*routableContainer
	var sidecars []*dockerSidecar
	failed := map[string]bool{}
	for _, c := range containers {
		containerId := c.ID
		inspect, err := w.client.ContainerInspect(ctx, containerId)
		if err != nil {
			if cerrdefs.IsNotFound(err) {
				continue
			}
			logrus.WithFields(logrus.Fields{"containerId": containerId}).WithError(err).Error("Failed to inspect Docker container")
			failed[containerId] = true
			continue
		}
		data, ok := w.parseContainerData(&inspect)
		if !ok {
			continue
		}

		if sidecar := w.sidecarFor(containerId, data); sidecar != nil {
			sidecars = append(sidecars, sidecar)
		}

		if len(data.hosts) == 0 {
			continue
		}

		endpoint := ""
		if !data.notRunning {
			endpoint = dockerBackendEndpoint(data.ip, data.port)
		}
		logrus.WithField("backendEndpoint", endpoint).
			WithField("containerId", shortContainerId(containerId)).
			Debug("Found routable Docker container")

		scalingTarget := NewDockerScalingTarget(containerId, data.name)
		for _, host := range data.hosts {
			result = append(result, newRoutableContainer(endpoint, host, containerId, data, scalingTarget))
		}
		if data.def != nil && *data.def {
			result = append(result, newRoutableContainer(endpoint, "", containerId, data, scalingTarget))
		}
	}

	return result, sidecars, failed, nil
}

func newRoutableContainer(endpoint string, host string, containerId string, data parsedDockerContainerData, target *DockerScalingTarget) *routableContainer {
	policy := ScaleDownPolicy{}
	if data.autoScaleDownAfter != nil {
		policy.delay = *data.autoScaleDownAfter
	}
	if target != nil {
		target.SetScaleDownPolicy(policy)
	}
	return &routableContainer{
		containerEndpoint:    endpoint,
		externalName:         host,
		containerId:          containerId,
		autoScaleUp:          data.autoScaleUp,
		autoScaleDown:        data.autoScaleDown,
		autoScaleAsleepMOTD:  data.autoScaleAsleepMOTD,
		autoScaleLoadingMOTD: data.autoScaleLoadingMOTD,
		proxyProtocol:        data.proxyProtocol,
		scalingTarget:        target,
		running:              data.running,
	}
}

type parsedDockerContainerData struct {
	name                 string
	hosts                []string
	port                 uint64
	def                  *bool
	network              *string
	ip                   string
	autoScaleDown        bool
	autoScaleDownAfter   *time.Duration
	autoScaleUp          bool
	autoScaleWith        []string
	autoScaleAsleepMOTD  string
	autoScaleLoadingMOTD string
	proxyProtocol        *bool
	notRunning           bool
	running              bool
	paused               bool
}

func dockerEndpointIP(endpoint *network.EndpointSettings) string {
	if endpoint == nil {
		return ""
	}
	if endpoint.IPAddress != "" {
		return endpoint.IPAddress
	}
	return endpoint.GlobalIPv6Address
}

func dockerBackendEndpoint(ip string, port uint64) string {
	return net.JoinHostPort(ip, strconv.FormatUint(port, 10))
}

func (w *dockerWatcherImpl) parseContainerData(container *container.InspectResponse) (data parsedDockerContainerData, ok bool) {
	data.autoScaleUp = w.config.autoScaleUp
	data.autoScaleDown = w.config.autoScaleDown
	data.name = container.Name
	data.running = container.State != nil && container.State.Running
	data.paused = container.State != nil && container.State.Paused
	for key, value := range container.Config.Labels {
		if key == DockerRouterLabelHost {
			if data.hosts != nil {
				logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
					Warnf("ignoring container with duplicate %s label", DockerRouterLabelHost)
				return
			}
			data.hosts = SplitExternalHosts(value)
			for i, host := range data.hosts {
				data.hosts[i] = strings.ToLower(host)
			}
		}

		if key == DockerRouterLabelPort {
			if data.port != 0 {
				logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
					Warnf("ignoring container with duplicate %s label", DockerRouterLabelPort)
				return
			}
			var err error
			data.port, err = strconv.ParseUint(value, 10, 32)
			if err != nil {
				logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
					WithError(err).
					Warnf("ignoring container with invalid %s label", DockerRouterLabelPort)
				return
			}
		}
		if key == DockerRouterLabelDefault {
			if data.def != nil {
				logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
					Warnf("ignoring container with duplicate %s label", DockerRouterLabelDefault)
				return
			}
			defaultValue, err := discoveryconfig.ParseBool(value)
			if err != nil {
				logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
					WithError(err).
					Warnf("ignoring container with invalid value for %s label", DockerRouterLabelDefault)
				return
			}
			data.def = &defaultValue
		}
		if key == DockerRouterLabelNetwork {
			if data.network != nil {
				logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
					Warnf("ignoring container with duplicate %s label", DockerRouterLabelNetwork)
				return
			}
			data.network = new(string)
			*data.network = value
		}
		if key == DockerRouterLabelProxyProtocol {
			enabled, err := discoveryconfig.ParseBool(value)
			if err != nil {
				logrus.
					WithError(err).
					WithField("containerId", container.ID).
					WithField("value", value).
					Warn("Invalid PROXY protocol label, inheriting global setting")
			} else {
				data.proxyProtocol = &enabled
			}
		}
		if key == DockerRouterLabelAutoScaleUp {
			autoScaleUp, err := discoveryconfig.ParseBool(value)
			if err != nil {
				logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
					WithError(err).
					Warnf("ignoring container with invalid value for %s label", DockerRouterLabelAutoScaleUp)
				return
			}
			data.autoScaleUp = autoScaleUp
		}
		if key == DockerRouterLabelAutoScaleDown {
			autoScaleDown, err := discoveryconfig.ParseBool(value)
			if err != nil {
				logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
					WithError(err).
					Warnf("ignoring container with invalid value for %s label", DockerRouterLabelAutoScaleDown)
				return
			}
			data.autoScaleDown = autoScaleDown
		}
		if key == DockerRouterLabelAutoScaleDownAfter {
			duration, err := discoveryconfig.ParsePositiveDuration(value)
			if err != nil {
				logrus.
					WithError(err).
					WithField("containerId", container.ID).
					WithField("label", key).
					WithField("value", value).
					Warn("Invalid scale-down delay label, inheriting global setting")
			} else {
				data.autoScaleDownAfter = &duration
			}
		}
		if key == DockerRouterLabelAutoScaleWith {
			hosts := SplitExternalHosts(value)
			for i, host := range hosts {
				hosts[i] = strings.ToLower(host)
			}
			data.autoScaleWith = hosts
		}
		if key == DockerRouterLabelAutoScaleAsleepMOTD {
			data.autoScaleAsleepMOTD = value
		}
		if key == DockerRouterLabelAutoScaleLoadingMOTD {
			data.autoScaleLoadingMOTD = value
		}
	}

	// probably not minecraft related
	if len(data.hosts) == 0 && len(data.autoScaleWith) == 0 {
		return
	}

	// sidecar-only containers need no endpoint or network resolution
	if len(data.hosts) == 0 {
		ok = true
		return
	}

	if len(container.NetworkSettings.Networks) == 0 {
		logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
			Warnf("ignoring container, no networks found")
		return
	}

	if data.port == 0 {
		data.port = 25565
	}

	if data.network == nil && w.config.network != "" && len(container.NetworkSettings.Networks) > 1 {
		data.network = &w.config.network
	}

	if data.network != nil {
		// Loop through all the container's networks and attempt to find one whose Network ID, Name, or Aliases match the
		// specified network
		for name, endpoint := range container.NetworkSettings.Networks {
			if name == endpoint.NetworkID {
				data.ip = dockerEndpointIP(endpoint)
			}

			if name == *data.network {
				data.ip = dockerEndpointIP(endpoint)
				break
			}

			if slices.Contains(endpoint.Aliases, name) {
				data.ip = dockerEndpointIP(endpoint)
			}
		}
	} else {
		// If there's no endpoint specified we can just assume the only one is the network we should use. One caveat is
		// if there's more than one network on this container, we should require that the user specifies a network to avoid
		// weird problems.
		if len(container.NetworkSettings.Networks) > 1 {
			logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
				Warnf("ignoring container, multiple networks found and none specified using label %s or -docker-network", DockerRouterLabelNetwork)
			return
		}

		for _, endpoint := range container.NetworkSettings.Networks {
			data.ip = dockerEndpointIP(endpoint)
			break
		}
	}

	if data.ip == "" && container.State != nil && container.State.Running {
		logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
			Warnf("ignoring container, unable to find accessible ip address")
		return
	}

	if container.State != nil && !container.State.Running {
		if !w.config.autoScaleUp {
			logrus.WithFields(logrus.Fields{"containerId": container.ID, "containerNames": container.Name}).
				Debugf("ignoring container, not running and auto scale up is disabled")
			return
		}
		data.notRunning = true
	}

	ok = true

	return
}

type routableContainer struct {
	ScalingIndicator
	externalName         string
	containerEndpoint    string
	containerId          string
	autoScaleUp          bool
	autoScaleDown        bool
	autoScaleAsleepMOTD  string
	autoScaleLoadingMOTD string
	proxyProtocol        *bool
	scalingTarget        *DockerScalingTarget
	running              bool
}

// Equal compares the discovered settings that determine whether a route needs updating.
// The external name is the map key; scaling state and targets are runtime data.
func (r *routableContainer) Equal(other *routableContainer) bool {
	if r == nil || other == nil {
		return r == other
	}
	return r.containerEndpoint == other.containerEndpoint &&
		r.containerId == other.containerId &&
		r.autoScaleUp == other.autoScaleUp &&
		r.autoScaleDown == other.autoScaleDown &&
		r.scaleDownPolicy() == other.scaleDownPolicy() &&
		r.autoScaleAsleepMOTD == other.autoScaleAsleepMOTD &&
		r.autoScaleLoadingMOTD == other.autoScaleLoadingMOTD &&
		(r.proxyProtocol == other.proxyProtocol ||
			(r.proxyProtocol != nil && other.proxyProtocol != nil && *r.proxyProtocol == *other.proxyProtocol))
}

func (r *routableContainer) String() string {
	return fmt.Sprintf("routableContainer{externalName=%s, endpoint=%s, id=%s, autoScaleUp=%t, autoScaleDown=%t, autoScaleAsleepMOTD=%s, autoScaleLoadingMOTD=%s, scalingTarget=%v, running=%t}",
		r.externalName, r.containerEndpoint, shortContainerId(r.containerId), r.autoScaleUp, r.autoScaleDown, r.autoScaleAsleepMOTD, r.autoScaleLoadingMOTD, r.scalingTarget, r.running)
}

func shortContainerId(containerId string) string {
	return containerId[0:containerIdLen]
}

type DockerScalingTarget struct {
	ScalingIndicator
	containerId string
	name        string
}

func NewDockerScalingTarget(containerId, name string) *DockerScalingTarget {
	return &DockerScalingTarget{
		ScalingIndicator: ScalingIndicator{scaling: &atomic.Bool{}},
		containerId:      containerId,
		name:             name,
	}
}

func (t *DockerScalingTarget) String() string {
	if t == nil {
		return ""
	}
	return fmt.Sprintf("docker{containerId=%s, name=%s}", shortContainerId(t.containerId), t.name)
}

func (t *DockerScalingTarget) ScalingKey() string {
	if t == nil {
		return ""
	}
	return t.containerId
}

func (r *routableContainer) scaleDownPolicy() ScaleDownPolicy {
	if r.scalingTarget == nil {
		return ScaleDownPolicy{}
	}
	return r.scalingTarget.ScaleDownPolicy()
}
