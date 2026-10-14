package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/client"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDockerWatcherClientOpts(t *testing.T) {
	t.Run("uses Docker host from environment when no socket is configured", func(t *testing.T) {
		t.Setenv("DOCKER_HOST", "tcp://docker.example:2376")

		cli, err := client.NewClientWithOpts((&dockerWatcherConfig{}).clientOpts()...)
		require.NoError(t, err)
		assert.Equal(t, "tcp://docker.example:2376", cli.DaemonHost())
	})

	t.Run("explicit socket overrides environment", func(t *testing.T) {
		t.Setenv("DOCKER_HOST", "tcp://docker.example:2376")

		config := &dockerWatcherConfig{socket: "unix:///var/run/custom.sock"}
		cli, err := client.NewClientWithOpts(config.clientOpts()...)
		require.NoError(t, err)
		assert.Equal(t, "unix:///var/run/custom.sock", cli.DaemonHost())
	})
}

func TestDockerEndpointIP(t *testing.T) {
	t.Run("prefers IPv4 when both exist", func(t *testing.T) {
		endpoint := &network.EndpointSettings{
			IPAddress:         "10.0.0.10",
			GlobalIPv6Address: "fd00::10",
		}
		assert.Equal(t, "10.0.0.10", dockerEndpointIP(endpoint))
	})

	t.Run("falls back to IPv6 when IPv4 absent", func(t *testing.T) {
		endpoint := &network.EndpointSettings{
			GlobalIPv6Address: "fd00::20",
		}
		assert.Equal(t, "fd00::20", dockerEndpointIP(endpoint))
	})

	t.Run("returns empty when endpoint missing", func(t *testing.T) {
		assert.Empty(t, dockerEndpointIP(nil))
	})
}

func TestDockerBackendEndpoint(t *testing.T) {
	assert.Equal(t, "10.0.0.10:25565", dockerBackendEndpoint("10.0.0.10", 25565))
	assert.Equal(t, "[fd00::20]:25565", dockerBackendEndpoint("fd00::20", 25565))
}

func TestDockerWatcherParseContainerData_IPSelection(t *testing.T) {
	makeInspect := func(labels map[string]string, networks map[string]*network.EndpointSettings) *container.InspectResponse {
		return &container.InspectResponse{
			Config: &container.Config{
				Labels: labels,
			},
			NetworkSettings: &container.NetworkSettings{
				Networks: networks,
			},
			ContainerJSONBase: &container.ContainerJSONBase{
				ID:   "abc123",
				Name: "example",
				State: &container.State{
					Running: true,
				},
			},
		}
	}

	w := &dockerWatcherImpl{}

	t.Run("uses ipv4 for single-network container", func(t *testing.T) {
		inspect := makeInspect(
			map[string]string{
				DockerRouterLabelHost: "mc.example.com",
			},
			map[string]*network.EndpointSettings{
				"v6net": {
					IPAddress:         "172.20.0.2",
					GlobalIPv6Address: "fd00::2",
				},
			},
		)

		data, ok := w.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, "172.20.0.2", data.ip)
		assert.Equal(t, uint64(25565), data.port)
	})

	t.Run("uses ipv6 for single-network container when ipv4 absent", func(t *testing.T) {
		inspect := makeInspect(
			map[string]string{
				DockerRouterLabelHost: "mc.example.com",
			},
			map[string]*network.EndpointSettings{
				"v6net": {
					GlobalIPv6Address: "fd00::2",
				},
			},
		)

		data, ok := w.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, "fd00::2", data.ip)
	})

	t.Run("uses ipv6 for selected network when network label is set", func(t *testing.T) {
		inspect := makeInspect(
			map[string]string{
				DockerRouterLabelHost:    "mc.example.com",
				DockerRouterLabelNetwork: "v6net",
			},
			map[string]*network.EndpointSettings{
				"other": {
					IPAddress: "172.20.0.5",
				},
				"v6net": {
					GlobalIPv6Address: "fd00::6",
				},
			},
		)

		data, ok := w.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, "fd00::6", data.ip)
	})

	t.Run("rejects container with no routable ip while running", func(t *testing.T) {
		inspect := makeInspect(
			map[string]string{
				DockerRouterLabelHost: "mc.example.com",
			},
			map[string]*network.EndpointSettings{
				"v6net": {},
			},
		)

		_, ok := w.parseContainerData(inspect)
		assert.False(t, ok)
	})

	twoNetworks := map[string]*network.EndpointSettings{
		"proxy":   {IPAddress: "172.20.0.5"},
		"backend": {IPAddress: "172.21.0.5"},
	}

	t.Run("rejects multi-network container without label or default network", func(t *testing.T) {
		inspect := makeInspect(map[string]string{DockerRouterLabelHost: "mc.example.com"}, twoNetworks)

		_, ok := w.parseContainerData(inspect)
		assert.False(t, ok)
	})

	t.Run("uses default network for multi-network container without label", func(t *testing.T) {
		wd := &dockerWatcherImpl{config: dockerWatcherConfig{network: "backend"}}
		inspect := makeInspect(map[string]string{DockerRouterLabelHost: "mc.example.com"}, twoNetworks)

		data, ok := wd.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, "172.21.0.5", data.ip)
	})

	t.Run("network label takes precedence over default network", func(t *testing.T) {
		wd := &dockerWatcherImpl{config: dockerWatcherConfig{network: "backend"}}
		inspect := makeInspect(map[string]string{
			DockerRouterLabelHost:    "mc.example.com",
			DockerRouterLabelNetwork: "proxy",
		}, twoNetworks)

		data, ok := wd.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, "172.20.0.5", data.ip)
	})

	t.Run("default network does not apply to single-network container", func(t *testing.T) {
		wd := &dockerWatcherImpl{config: dockerWatcherConfig{network: "backend"}}
		inspect := makeInspect(
			map[string]string{DockerRouterLabelHost: "mc.example.com"},
			map[string]*network.EndpointSettings{"proxy": {IPAddress: "172.20.0.5"}},
		)

		data, ok := wd.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, "172.20.0.5", data.ip)
	})
}

func TestDockerWatcherParseContainerData_HostLowercasing(t *testing.T) {
	inspect := &container.InspectResponse{
		Config: &container.Config{
			Labels: map[string]string{
				DockerRouterLabelHost:          "MC.Example.COM",
				DockerRouterLabelAutoScaleWith: "MC.Example.COM",
			},
		},
		NetworkSettings: &container.NetworkSettings{
			Networks: map[string]*network.EndpointSettings{"net": {IPAddress: "172.20.0.5"}},
		},
		ContainerJSONBase: &container.ContainerJSONBase{
			ID:    "abc123",
			Name:  "/example",
			State: &container.State{Running: true},
		},
	}

	data, ok := (&dockerWatcherImpl{}).parseContainerData(inspect)
	require.True(t, ok)
	assert.Equal(t, []string{"mc.example.com"}, data.hosts)
	assert.Equal(t, []string{"mc.example.com"}, data.autoScaleWith)
}

func TestDockerWatcherParseContainerData_AutoScaleWith(t *testing.T) {
	makeInspect := func(labels map[string]string, state *container.State) *container.InspectResponse {
		return &container.InspectResponse{
			Config: &container.Config{
				Labels: labels,
			},
			ContainerJSONBase: &container.ContainerJSONBase{
				ID:    "abc123",
				Name:  "/sidecar",
				State: state,
			},
		}
	}

	w := &dockerWatcherImpl{}

	t.Run("recognizes a running sidecar without a host", func(t *testing.T) {
		inspect := makeInspect(
			map[string]string{DockerRouterLabelAutoScaleWith: "mc.example.com"},
			&container.State{Running: true},
		)

		data, ok := w.parseContainerData(inspect)
		require.True(t, ok)
		assert.Empty(t, data.hosts)
		assert.Equal(t, []string{"mc.example.com"}, data.autoScaleWith)
		assert.True(t, data.running)
	})

	t.Run("recognizes a stopped sidecar", func(t *testing.T) {
		inspect := makeInspect(
			map[string]string{DockerRouterLabelAutoScaleWith: "mc.example.com"},
			&container.State{Running: false},
		)

		data, ok := w.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, []string{"mc.example.com"}, data.autoScaleWith)
		assert.False(t, data.running)
	})

	t.Run("splits and lowercases multiple hosts", func(t *testing.T) {
		inspect := makeInspect(
			map[string]string{DockerRouterLabelAutoScaleWith: "MC.Example.com,\n Other.Example.com "},
			&container.State{Running: true},
		)

		data, ok := w.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, []string{"mc.example.com", "other.example.com"}, data.autoScaleWith)
	})

	t.Run("container with both host and auto-scale-with is routable and a sidecar", func(t *testing.T) {
		inspect := &container.InspectResponse{
			Config: &container.Config{
				Labels: map[string]string{
					DockerRouterLabelHost:          "mc.example.com",
					DockerRouterLabelAutoScaleWith: "other.example.com",
				},
			},
			NetworkSettings: &container.NetworkSettings{
				Networks: map[string]*network.EndpointSettings{
					"net": {IPAddress: "172.20.0.2"},
				},
			},
			ContainerJSONBase: &container.ContainerJSONBase{
				ID:    "abc123",
				Name:  "/both",
				State: &container.State{Running: true},
			},
		}

		data, ok := w.parseContainerData(inspect)
		require.True(t, ok)
		assert.Equal(t, []string{"mc.example.com"}, data.hosts)
		assert.Equal(t, []string{"other.example.com"}, data.autoScaleWith)
	})

	t.Run("container without host or auto-scale-with is ignored", func(t *testing.T) {
		inspect := makeInspect(map[string]string{"unrelated": "label"}, &container.State{Running: true})

		_, ok := w.parseContainerData(inspect)
		assert.False(t, ok)
	})
}

func TestDockerWatcherReconcileSidecars(t *testing.T) {
	newWatcher := func(containers map[string]*routableContainer, sidecars map[string]*dockerSidecar) *dockerWatcherImpl {
		return &dockerWatcherImpl{containerMap: containers, sidecars: sidecars}
	}

	t.Run("starts a sidecar when any backend is running", func(t *testing.T) {
		w := newWatcher(
			map[string]*routableContainer{
				"mc.example.com":    {externalName: "mc.example.com", containerId: "backend", running: true},
				"other.example.com": {externalName: "other.example.com", containerId: "backend2", running: false},
			},
			map[string]*dockerSidecar{
				"sc1": {containerId: "sc1", hosts: []string{"mc.example.com", "other.example.com"}, running: false},
			},
		)

		starts, stops := w.reconcileSidecarsLocked()
		assert.Equal(t, []string{"sc1"}, starts)
		assert.Empty(t, stops)
	})

	t.Run("any host name of a backend is enough", func(t *testing.T) {
		w := newWatcher(
			map[string]*routableContainer{
				"mc.example.com":    {externalName: "mc.example.com", containerId: "backend", running: true},
				"alias.example.com": {externalName: "alias.example.com", containerId: "backend", running: true},
			},
			map[string]*dockerSidecar{
				"sc1": {containerId: "sc1", hosts: []string{"alias.example.com"}, running: false},
			},
		)

		starts, stops := w.reconcileSidecarsLocked()
		assert.Equal(t, []string{"sc1"}, starts)
		assert.Empty(t, stops)
	})

	t.Run("stops a sidecar only once all backends have stopped", func(t *testing.T) {
		w := newWatcher(
			map[string]*routableContainer{
				"mc.example.com":    {externalName: "mc.example.com", containerId: "backend", running: true},
				"other.example.com": {externalName: "other.example.com", containerId: "backend2", running: false},
			},
			map[string]*dockerSidecar{
				"sc1": {containerId: "sc1", hosts: []string{"mc.example.com", "other.example.com"}, running: true},
			},
		)

		starts, stops := w.reconcileSidecarsLocked()
		assert.Empty(t, starts)
		assert.Empty(t, stops)

		w.containerMap["mc.example.com"].running = false
		starts, stops = w.reconcileSidecarsLocked()
		assert.Empty(t, starts)
		assert.Equal(t, []string{"sc1"}, stops)
	})

	t.Run("treats an unknown backend as stopped", func(t *testing.T) {
		w := newWatcher(
			map[string]*routableContainer{},
			map[string]*dockerSidecar{
				"sc1": {containerId: "sc1", hosts: []string{"mc.example.com"}, running: true},
			},
		)

		_, stops := w.reconcileSidecarsLocked()
		assert.Equal(t, []string{"sc1"}, stops)
	})

	t.Run("leaves sidecars already in the desired state alone", func(t *testing.T) {
		w := newWatcher(
			map[string]*routableContainer{
				"mc.example.com": {externalName: "mc.example.com", containerId: "backend", running: true},
			},
			map[string]*dockerSidecar{
				"sc1": {containerId: "sc1", hosts: []string{"mc.example.com"}, running: true},
			},
		)

		starts, stops := w.reconcileSidecarsLocked()
		assert.Empty(t, starts)
		assert.Empty(t, stops)
	})
}

func TestDockerWatcherSidecarsNeedSync(t *testing.T) {
	newWatcher := func(backendRunning bool, sidecarRunning bool) *dockerWatcherImpl {
		return &dockerWatcherImpl{
			containerMap: map[string]*routableContainer{
				"mc.example.com": {externalName: "mc.example.com", containerId: "backend", running: backendRunning},
			},
			sidecars: map[string]*dockerSidecar{
				"sc1": {containerId: "sc1", hosts: []string{"mc.example.com"}, running: sidecarRunning},
			},
		}
	}

	assert.False(t, (&dockerWatcherImpl{}).sidecarsNeedSyncLocked(), "no sidecars means nothing to do")
	assert.True(t, newWatcher(true, false).sidecarsNeedSyncLocked(), "running backend with a stopped sidecar")
	assert.True(t, newWatcher(false, true).sidecarsNeedSyncLocked(), "stopped backend with a running sidecar")
	assert.False(t, newWatcher(true, true).sidecarsNeedSyncLocked(), "already in the desired state")
	assert.False(t, newWatcher(false, false).sidecarsNeedSyncLocked(), "already in the desired state")
}

func TestDockerWatcherSidecarRetryBackoff(t *testing.T) {
	assert.Equal(t, 30*time.Second, sidecarRetryDelay(1))
	assert.Equal(t, 60*time.Second, sidecarRetryDelay(2))
	assert.Equal(t, 2*time.Minute, sidecarRetryDelay(3))
	assert.Equal(t, 4*time.Minute, sidecarRetryDelay(4))
	assert.Equal(t, 5*time.Minute, sidecarRetryDelay(5))
	assert.Equal(t, 5*time.Minute, sidecarRetryDelay(20))

	w := &dockerWatcherImpl{
		containerMap: map[string]*routableContainer{
			"mc.example.com": {externalName: "mc.example.com", containerId: "backend", running: true},
		},
		sidecars: map[string]*dockerSidecar{
			"sc1": {containerId: "sc1", hosts: []string{"mc.example.com"}, running: false, retryAfter: time.Now().Add(time.Hour)},
		},
	}

	assert.False(t, w.sidecarsNeedSyncLocked(), "a sidecar in backoff is not due yet")
	starts, stops := w.reconcileSidecarsLocked()
	assert.Empty(t, starts)
	assert.Empty(t, stops)
	assert.False(t, w.nextSidecarRetryLocked(time.Now()).IsZero())

	w.sidecars["sc1"].retryAfter = time.Now().Add(-time.Second)
	assert.True(t, w.sidecarsNeedSyncLocked(), "a sidecar is retried once backoff elapses")
	starts, stops = w.reconcileSidecarsLocked()
	assert.Equal(t, []string{"sc1"}, starts)
	assert.Empty(t, stops)
	assert.True(t, w.nextSidecarRetryLocked(time.Now()).IsZero())
}

func TestDockerWatcherSidecarRegistration(t *testing.T) {
	w := &dockerWatcherImpl{sidecars: map[string]*dockerSidecar{}}

	w.setContainerSidecarLocked("sc1", &dockerSidecar{
		containerId: "sc1", name: "/sc1", hosts: []string{"mc.example.com"}, running: true,
	})
	require.Contains(t, w.sidecars, "sc1")
	assert.Equal(t, []string{"mc.example.com"}, w.sidecars["sc1"].hosts)
	assert.True(t, w.sidecars["sc1"].running)

	w.setContainerSidecarLocked("sc1", &dockerSidecar{
		containerId: "sc1", name: "/renamed", hosts: []string{"other.example.com"}, running: false,
	})
	assert.Equal(t, "/renamed", w.sidecars["sc1"].name)
	assert.Equal(t, []string{"other.example.com"}, w.sidecars["sc1"].hosts)
	assert.False(t, w.sidecars["sc1"].running)

	w.setContainerSidecarLocked("sc1", nil)
	assert.NotContains(t, w.sidecars, "sc1")
}

func TestDockerWatcherSidecarFor(t *testing.T) {
	w := &dockerWatcherImpl{}

	assert.Nil(t, w.sidecarFor("abc123", parsedDockerContainerData{}))

	sidecar := w.sidecarFor("abc123", parsedDockerContainerData{
		name:          "/sidecar",
		autoScaleWith: []string{"mc.example.com"},
		running:       true,
	})
	require.NotNil(t, sidecar)
	assert.Equal(t, "abc123", sidecar.containerId)
	assert.Equal(t, "/sidecar", sidecar.name)
	assert.Equal(t, []string{"mc.example.com"}, sidecar.hosts)
	assert.True(t, sidecar.running)

	paused := w.sidecarFor("abc124", parsedDockerContainerData{
		name:          "/paused",
		autoScaleWith: []string{"mc.example.com"},
		running:       true,
		paused:        true,
	})
	require.NotNil(t, paused)
	assert.False(t, paused.running, "a paused sidecar is not active")
}

// fakeDockerAPI is a fake Docker daemon used by the lifecycle tests.
type fakeDockerAPI struct {
	mu           sync.Mutex
	calls        []fakeDockerCall
	containers   map[string]*fakeDockerContainer
	startFail    map[string]bool
	stopFail     map[string]bool
	inspectFail  map[string]bool
	blockAction  string
	blockID      string
	blocked      chan struct{}
	blockRelease chan struct{}
}

type fakeDockerContainer struct {
	name    string
	labels  map[string]string
	ip      string
	running bool
	paused  bool
}

type fakeDockerCall struct {
	id     string
	action string
}

func newFakeDockerAPI(t *testing.T) (*fakeDockerAPI, *client.Client) {
	t.Helper()
	fake := &fakeDockerAPI{
		containers:  map[string]*fakeDockerContainer{},
		startFail:   map[string]bool{},
		stopFail:    map[string]bool{},
		inspectFail: map[string]bool{},
	}
	server := httptest.NewServer(http.HandlerFunc(fake.handle))
	t.Cleanup(server.Close)

	cli, err := client.NewClientWithOpts(client.WithHost(server.URL), client.WithVersion("1.44"))
	require.NoError(t, err)
	return fake, cli
}

func (f *fakeDockerAPI) addContainer(id string, labels map[string]string, ip string, running bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.containers[id] = &fakeDockerContainer{name: "/" + id, labels: labels, ip: ip, running: running}
}

func (f *fakeDockerAPI) setRunning(id string, running bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.containers[id]; ok {
		c.running = running
	}
}

func (f *fakeDockerAPI) setPaused(id string, paused bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.containers[id]; ok {
		c.paused = paused
	}
}

func (f *fakeDockerAPI) setLabels(id string, labels map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.containers[id]; ok {
		c.labels = labels
	}
}

func (f *fakeDockerAPI) isRunning(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[id]
	return ok && c.running
}

func (f *fakeDockerAPI) isPaused(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[id]
	return ok && c.paused
}

func (f *fakeDockerAPI) failOn(action, id string, fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch action {
	case "start":
		f.startFail[id] = fail
	case "stop":
		f.stopFail[id] = fail
	case "inspect":
		f.inspectFail[id] = fail
	}
}

// blockOn blocks the next matching request until the returned release
// function is called. The returned channel is closed once the request arrives.
func (f *fakeDockerAPI) blockOn(action, id string) (<-chan struct{}, func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	blocked := make(chan struct{})
	releaseCh := make(chan struct{})
	f.blockAction = action
	f.blockID = id
	f.blocked = blocked
	f.blockRelease = releaseCh
	var once sync.Once
	return blocked, func() {
		once.Do(func() { close(releaseCh) })
	}
}

func (f *fakeDockerAPI) handle(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	id, action := "", ""
	for i, p := range parts {
		if p == "containers" && i+1 < len(parts) {
			id = parts[i+1]
			if i+2 < len(parts) {
				action = parts[i+2]
			}
			break
		}
	}

	f.mu.Lock()
	f.calls = append(f.calls, fakeDockerCall{id: id, action: action})
	container := f.containers[id]
	fail := (action == "start" && f.startFail[id]) ||
		(action == "stop" && f.stopFail[id]) ||
		(action == "json" && f.inspectFail[id])
	if !fail && container != nil {
		switch action {
		case "start":
			container.running = true
			container.paused = false
		case "stop":
			container.running = false
		case "pause":
			container.paused = true
		case "unpause":
			container.paused = false
		}
	}
	var snapshot *fakeDockerContainer
	if container != nil {
		copied := *container
		snapshot = &copied
	}
	block := f.blocked != nil && f.blockAction == action && f.blockID == id
	var blocked, release chan struct{}
	if block {
		blocked, release = f.blocked, f.blockRelease
		f.blockAction, f.blockID = "", ""
		f.blocked, f.blockRelease = nil, nil
	}
	f.mu.Unlock()
	if block {
		close(blocked)
		<-release
	}

	// GET /containers/json lists the containers
	if id == "json" {
		f.writeList(w)
		return
	}
	if fail {
		http.Error(w, "boom", http.StatusInternalServerError)
		return
	}

	if action == "json" {
		if snapshot == nil {
			http.Error(w, "no such container", http.StatusNotFound)
			return
		}
		writeFakeDockerInspect(w, id, snapshot)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeDockerAPI) writeList(w http.ResponseWriter) {
	f.mu.Lock()
	list := make([]map[string]any, 0, len(f.containers))
	for id, c := range f.containers {
		list = append(list, map[string]any{
			"Id":     id,
			"Names":  []string{c.name},
			"Labels": c.labels,
			"State":  fakeContainerStatus(c),
		})
	}
	f.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(list)
}

func fakeContainerStatus(c *fakeDockerContainer) string {
	switch {
	case c.paused:
		return "paused"
	case c.running:
		return "running"
	default:
		return "exited"
	}
}

func writeFakeDockerInspect(w http.ResponseWriter, id string, c *fakeDockerContainer) {
	networks := map[string]any{}
	if c.ip != "" {
		networks["bridge"] = map[string]any{"IPAddress": c.ip}
	}
	result := map[string]any{
		"Id":   id,
		"Name": c.name,
		"State": map[string]any{
			"Running": c.running,
			"Paused":  c.paused,
			"Status":  fakeContainerStatus(c),
		},
		"Config":          map[string]any{"Labels": c.labels},
		"NetworkSettings": map[string]any{"Networks": networks},
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

func (f *fakeDockerAPI) actionsOf(action string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []string
	for _, c := range f.calls {
		if c.action == action {
			ids = append(ids, c.id)
		}
	}
	return ids
}

func (f *fakeDockerAPI) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = nil
}

func TestDockerWatcherSidecarLifecycle(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecarA = "aaaaaaaaaa01"
		sidecarB = "bbbbbbbbbb02"
		backend  = "bbbbbbbbbb03"
	)
	fake.addContainer(sidecarA, nil, "", false)
	fake.addContainer(sidecarB, nil, "", false)

	// newWatcher registers the given sidecars with the opposite of the desired
	// state, so that the requested change is pending for each of them.
	newWatcher := func(backendRunning bool, ids ...string) *dockerWatcherImpl {
		w := &dockerWatcherImpl{
			client: cli,
			containerMap: map[string]*routableContainer{
				"mc.example.com": {externalName: "mc.example.com", containerId: backend, running: backendRunning},
			},
			sidecars: map[string]*dockerSidecar{},
		}
		for _, id := range ids {
			w.sidecars[id] = &dockerSidecar{
				containerId: id,
				name:        "/" + id,
				hosts:       []string{"mc.example.com"},
				running:     !backendRunning,
			}
		}
		return w
	}

	t.Run("starts the sidecars it is given", func(t *testing.T) {
		fake.reset()
		fake.setRunning(sidecarA, false)
		fake.setRunning(sidecarB, false)
		w := newWatcher(true, sidecarA, sidecarB)

		w.performSidecarChanges(context.Background(), []string{sidecarA, sidecarB}, nil)

		assert.ElementsMatch(t, []string{sidecarA, sidecarB}, fake.actionsOf("start"))
		assert.True(t, w.sidecars[sidecarA].running)
		assert.True(t, w.sidecars[sidecarB].running)
		assert.Zero(t, w.sidecars[sidecarA].failures)
		assert.True(t, w.sidecars[sidecarA].retryAfter.IsZero())
	})

	t.Run("is best-effort when a sidecar fails to start", func(t *testing.T) {
		fake.reset()
		fake.setRunning(sidecarA, false)
		fake.setRunning(sidecarB, false)
		fake.failOn("start", sidecarA, true)
		defer fake.failOn("start", sidecarA, false)
		w := newWatcher(true, sidecarA, sidecarB)

		// Must not abort if one sidecar fails; both are still attempted.
		w.performSidecarChanges(context.Background(), []string{sidecarA, sidecarB}, nil)

		assert.ElementsMatch(t, []string{sidecarA, sidecarB}, fake.actionsOf("start"))
		assert.False(t, w.sidecars[sidecarA].running)
		assert.Equal(t, 1, w.sidecars[sidecarA].failures)
		assert.True(t, w.sidecars[sidecarA].retryAfter.After(time.Now()))
		assert.True(t, w.sidecars[sidecarB].running)
	})

	t.Run("stops the sidecars it is given", func(t *testing.T) {
		fake.reset()
		fake.setRunning(sidecarA, true)
		fake.setRunning(sidecarB, true)
		w := newWatcher(false, sidecarA, sidecarB)

		w.performSidecarChanges(context.Background(), nil, []string{sidecarA, sidecarB})

		assert.ElementsMatch(t, []string{sidecarA, sidecarB}, fake.actionsOf("stop"))
		assert.False(t, w.sidecars[sidecarA].running)
	})

	t.Run("is best-effort when a sidecar fails to stop", func(t *testing.T) {
		fake.reset()
		fake.setRunning(sidecarA, true)
		fake.setRunning(sidecarB, true)
		fake.failOn("stop", sidecarA, true)
		defer fake.failOn("stop", sidecarA, false)
		w := newWatcher(false, sidecarA, sidecarB)

		w.performSidecarChanges(context.Background(), nil, []string{sidecarA, sidecarB})

		assert.ElementsMatch(t, []string{sidecarA, sidecarB}, fake.actionsOf("stop"))
		assert.True(t, w.sidecars[sidecarA].running)
		assert.Equal(t, 1, w.sidecars[sidecarA].failures)
		assert.True(t, w.sidecars[sidecarA].retryAfter.After(time.Now()))
		assert.False(t, w.sidecars[sidecarB].running)
	})

	t.Run("skips a sidecar that is no longer registered", func(t *testing.T) {
		fake.reset()
		fake.setRunning(sidecarA, false)
		w := newWatcher(true, sidecarA)
		delete(w.sidecars, sidecarA)

		w.performSidecarChanges(context.Background(), []string{sidecarA}, nil)

		assert.Empty(t, fake.actionsOf("start"))
	})

	t.Run("skips a change that was already applied", func(t *testing.T) {
		fake.reset()
		fake.setRunning(sidecarA, true)
		w := newWatcher(true, sidecarA)
		w.sidecars[sidecarA].running = true

		w.performSidecarChanges(context.Background(), []string{sidecarA}, nil)

		assert.Empty(t, fake.actionsOf("start"))
	})
}

func TestDockerWatcherSidecarChangeLogging(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecar = "aaaaaaaaaa01"
		backend = "bbbbbbbbbb02"
	)
	fake.addContainer(sidecar, nil, "", false)

	logger := logrus.StandardLogger()
	origLevel, origOut := logger.GetLevel(), logger.Out
	origHooks := logger.ReplaceHooks(make(logrus.LevelHooks))
	hook := logrustest.NewLocal(logger)
	logger.SetLevel(logrus.InfoLevel)
	logger.SetOutput(io.Discard)
	defer func() {
		logger.SetLevel(origLevel)
		logger.SetOutput(origOut)
		logger.ReplaceHooks(origHooks)
	}()

	newWatcher := func(backendRunning, sidecarRunning bool) *dockerWatcherImpl {
		return &dockerWatcherImpl{
			client: cli,
			containerMap: map[string]*routableContainer{
				"mc.example.com": {externalName: "mc.example.com", containerId: backend, running: backendRunning},
			},
			sidecars: map[string]*dockerSidecar{
				sidecar: {containerId: sidecar, name: "/backup", hosts: []string{"mc.example.com"}, running: sidecarRunning},
			},
		}
	}

	assertFields := func(t *testing.T, entries []*logrus.Entry) {
		t.Helper()
		for _, entry := range entries {
			assert.Equal(t, "docker{containerId=aaaaaaaaaa01, name=/backup}", fmt.Sprint(entry.Data["scalingTarget"]))
			assert.Equal(t, []string{"mc.example.com"}, entry.Data["backendHosts"])
		}
	}

	t.Run("start", func(t *testing.T) {
		hook.Reset()
		newWatcher(true, false).performSidecarChanges(context.Background(), []string{sidecar}, nil)

		entries := hook.AllEntries()
		require.Len(t, entries, 2)
		assert.Equal(t, "Starting sidecar container", entries[0].Message)
		assert.Equal(t, "Started sidecar container", entries[1].Message)
		assertFields(t, entries)
	})

	t.Run("stop", func(t *testing.T) {
		hook.Reset()
		fake.setRunning(sidecar, true)
		newWatcher(false, true).performSidecarChanges(context.Background(), nil, []string{sidecar})

		entries := hook.AllEntries()
		require.Len(t, entries, 2)
		assert.Equal(t, "Stopping sidecar container", entries[0].Message)
		assert.Equal(t, "Stopped sidecar container", entries[1].Message)
		assertFields(t, entries)
	})

	t.Run("failed start", func(t *testing.T) {
		hook.Reset()
		fake.setRunning(sidecar, false)
		fake.failOn("start", sidecar, true)
		defer fake.failOn("start", sidecar, false)
		newWatcher(true, false).performSidecarChanges(context.Background(), []string{sidecar}, nil)

		entries := hook.AllEntries()
		require.Len(t, entries, 2)
		failure := entries[1]
		assert.Equal(t, "Failed to start sidecar container", failure.Message)
		assert.Equal(t, logrus.WarnLevel, failure.Level)
		assertFields(t, entries)
		_, ok := failure.Data[logrus.ErrorKey].(error)
		assert.True(t, ok, "failure log should include the underlying error")
	})

	t.Run("failed stop", func(t *testing.T) {
		hook.Reset()
		fake.setRunning(sidecar, true)
		fake.failOn("stop", sidecar, true)
		defer fake.failOn("stop", sidecar, false)
		newWatcher(false, true).performSidecarChanges(context.Background(), nil, []string{sidecar})

		entries := hook.AllEntries()
		require.Len(t, entries, 2)
		failure := entries[1]
		assert.Equal(t, "Failed to stop sidecar container", failure.Message)
		assert.Equal(t, logrus.WarnLevel, failure.Level)
		assertFields(t, entries)
		_, ok := failure.Data[logrus.ErrorKey].(error)
		assert.True(t, ok, "failure log should include the underlying error")
	})
}

// newTestDockerWatcher returns a watcher ready for a full container listing.
func newTestDockerWatcher(t *testing.T, cli *client.Client) *dockerWatcherImpl {
	t.Helper()
	return &dockerWatcherImpl{
		client:       cli,
		routes:       NewRoutes(t.Context()),
		containerMap: map[string]*routableContainer{},
		sidecars:     map[string]*dockerSidecar{},
	}
}

func TestDockerWatcherSidecarStartupDiscovery(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecar = "aaaaaaaaaa01"
		backend = "bbbbbbbbbb02"
	)
	fake.addContainer(backend, map[string]string{
		DockerRouterLabelHost: "mc.example.com",
	}, "172.20.0.2", true)
	fake.addContainer(sidecar, map[string]string{
		DockerRouterLabelAutoScaleWith: "mc.example.com",
	}, "", false)

	w := newTestDockerWatcher(t, cli)
	require.NoError(t, w.monitorContainers(context.Background()))

	assert.Eventually(t, func() bool { return fake.isRunning(sidecar) }, time.Second, 10*time.Millisecond)
}

func TestDockerWatcherSidecarUnregistered(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const sidecar = "aaaaaaaaaa01"
	fake.addContainer(sidecar, map[string]string{
		DockerRouterLabelAutoScaleWith: "mc.example.com",
	}, "", true)

	removeEvent := func(action events.Action) events.Message {
		return events.Message{
			Type:   events.ContainerEventType,
			Action: action,
			Actor:  events.Actor{ID: sidecar},
		}
	}

	t.Run("removes the registration when the sidecar is destroyed", func(t *testing.T) {
		w := newTestDockerWatcher(t, cli)
		w.setContainerSidecarLocked(sidecar, &dockerSidecar{
			containerId: sidecar, name: "/" + sidecar, hosts: []string{"mc.example.com"}, running: true,
		})

		require.NoError(t, w.applyEvent(context.Background(), removeEvent(events.ActionDestroy)))

		assert.NotContains(t, w.sidecars, sidecar)
	})

	t.Run("removes the registration when the label is gone", func(t *testing.T) {
		w := newTestDockerWatcher(t, cli)
		w.setContainerSidecarLocked(sidecar, &dockerSidecar{
			containerId: sidecar, name: "/" + sidecar, hosts: []string{"mc.example.com"}, running: true,
		})
		fake.setLabels(sidecar, map[string]string{})

		require.NoError(t, w.applyEvent(context.Background(), removeEvent(events.ActionRename)))

		assert.NotContains(t, w.sidecars, sidecar)
	})
}

func TestDockerWatcherSidecarRestartsWhenStopped(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecar = "aaaaaaaaaa01"
		backend = "bbbbbbbbbb02"
	)
	fake.addContainer(backend, map[string]string{
		DockerRouterLabelHost: "mc.example.com",
	}, "172.20.0.2", true)
	fake.addContainer(sidecar, map[string]string{
		DockerRouterLabelAutoScaleWith: "mc.example.com",
	}, "", true)

	w := newTestDockerWatcher(t, cli)
	require.NoError(t, w.monitorContainers(context.Background()))

	fake.reset()
	fake.setRunning(sidecar, false)
	require.NoError(t, w.applyEvent(context.Background(), events.Message{
		Type:   events.ContainerEventType,
		Action: events.ActionDie,
		Actor:  events.Actor{ID: sidecar},
	}))

	assert.Eventually(t, func() bool { return fake.isRunning(sidecar) }, time.Second, 10*time.Millisecond)
}

func TestDockerWatcherSidecarResumesWhenPaused(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecar = "aaaaaaaaaa01"
		backend = "bbbbbbbbbb02"
	)
	fake.addContainer(backend, map[string]string{
		DockerRouterLabelHost: "mc.example.com",
	}, "172.20.0.2", true)
	fake.addContainer(sidecar, map[string]string{
		DockerRouterLabelAutoScaleWith: "mc.example.com",
	}, "", true)
	fake.setPaused(sidecar, true)

	w := newTestDockerWatcher(t, cli)
	require.NoError(t, w.monitorContainers(context.Background()))

	assert.Eventually(t, func() bool { return !fake.isPaused(sidecar) }, time.Second, 10*time.Millisecond)
}

// TestDockerWatcherSidecarFollowsBackendLifecycle verifies that a sidecar is
// started and stopped in reaction to the backend's observed container state,
// which is how manual `docker start`/`docker stop` of the backend is handled.
func TestDockerWatcherSidecarFollowsBackendLifecycle(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecar = "aaaaaaaaaa01"
		backend = "bbbbbbbbbb02"
	)
	fake.addContainer(backend, map[string]string{
		DockerRouterLabelHost:        "mc.example.com",
		DockerRouterLabelAutoScaleUp: "true",
	}, "172.20.0.2", true)
	fake.addContainer(sidecar, map[string]string{
		DockerRouterLabelAutoScaleWith: "mc.example.com",
	}, "", true)

	w := newTestDockerWatcher(t, cli)
	w.config = dockerWatcherConfig{autoScaleUp: true}
	w.setContainerSidecarLocked(sidecar, &dockerSidecar{
		containerId: sidecar, hosts: []string{"mc.example.com"}, running: true,
	})

	wasCalled := func(action, id string) func() bool {
		return func() bool {
			return slices.Contains(fake.actionsOf(action), id)
		}
	}

	// Stopping the backend stops the sidecar.
	fake.setRunning(backend, false)
	require.NoError(t, w.applyEvent(context.Background(), events.Message{
		Type:   events.ContainerEventType,
		Action: events.ActionDie,
		Actor:  events.Actor{ID: backend},
	}))
	assert.Eventually(t, wasCalled("stop", sidecar), time.Second, 10*time.Millisecond)

	// Starting the backend starts the sidecar again.
	fake.reset()
	fake.setRunning(backend, true)
	require.NoError(t, w.applyEvent(context.Background(), events.Message{
		Type:   events.ContainerEventType,
		Action: events.ActionStart,
		Actor:  events.Actor{ID: backend},
	}))
	assert.Eventually(t, wasCalled("start", sidecar), time.Second, 10*time.Millisecond)
}

func TestDockerWatcherSidecarRapidBackendTransitions(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecar = "aaaaaaaaaa01"
		backend = "bbbbbbbbbb02"
	)
	fake.addContainer(backend, map[string]string{DockerRouterLabelHost: "mc.example.com"}, "172.20.0.2", true)
	fake.addContainer(sidecar, map[string]string{DockerRouterLabelAutoScaleWith: "mc.example.com"}, "", true)

	w := newTestDockerWatcher(t, cli)
	w.config = dockerWatcherConfig{autoScaleUp: true}
	require.NoError(t, w.monitorContainers(context.Background()))
	fake.reset()

	event := func(action events.Action, id string) error {
		return w.applyEvent(context.Background(), events.Message{
			Type:   events.ContainerEventType,
			Action: action,
			Actor:  events.Actor{ID: id},
		})
	}

	// Pause the first stop request so the backend can start again while the
	// worker is still stopping the sidecar. The dirty loop must then bring the
	// sidecar back to the final running state.
	blocked, release := fake.blockOn("stop", sidecar)
	defer release()

	fake.setRunning(backend, false)
	require.NoError(t, event(events.ActionDie, backend))
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the sidecar stop request")
	}

	fake.setRunning(backend, true)
	require.NoError(t, event(events.ActionStart, backend))
	release()

	assert.Eventually(t, func() bool { return fake.isRunning(sidecar) }, time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{sidecar}, fake.actionsOf("stop"))
	assert.Equal(t, []string{sidecar}, fake.actionsOf("start"))
}

func TestDockerWatcherSidecarUnexpectedStopBackoff(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecar = "aaaaaaaaaa01"
		backend = "bbbbbbbbbb02"
	)
	fake.addContainer(backend, map[string]string{DockerRouterLabelHost: "mc.example.com"}, "172.20.0.2", true)
	fake.addContainer(sidecar, map[string]string{DockerRouterLabelAutoScaleWith: "mc.example.com"}, "", false)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := newTestDockerWatcher(t, cli)
	w.config = dockerWatcherConfig{autoScaleUp: true}
	require.NoError(t, w.monitorContainers(ctx))
	assert.Eventually(t, func() bool {
		w.monitorLock.Lock()
		defer w.monitorLock.Unlock()
		return w.sidecars[sidecar].running && !w.sidecarSyncRunning
	}, time.Second, 10*time.Millisecond)
	fake.reset()

	// The sidecar stops while its backend is still running.
	fake.setRunning(sidecar, false)
	require.NoError(t, w.applyEvent(ctx, events.Message{
		Type:   events.ContainerEventType,
		Action: events.ActionDie,
		Actor:  events.Actor{ID: sidecar},
	}))

	w.monitorLock.Lock()
	sidecarState := *w.sidecars[sidecar]
	if w.sidecarRetryTimer != nil {
		w.sidecarRetryTimer.Stop()
		w.sidecarRetryTimer = nil
		w.sidecarRetryGeneration++
	}
	w.monitorLock.Unlock()

	assert.False(t, sidecarState.running)
	assert.Equal(t, 1, sidecarState.failures)
	assert.True(t, sidecarState.retryAfter.After(time.Now()))
	assert.Empty(t, fake.actionsOf("start"), "the immediate event must not restart a backoff sidecar")

	// Once the backoff elapses, the next sync starts it again.
	w.monitorLock.Lock()
	w.sidecars[sidecar].retryAfter = time.Now().Add(-time.Second)
	w.monitorLock.Unlock()
	w.scheduleSidecarSync(ctx)

	assert.Eventually(t, func() bool { return fake.isRunning(sidecar) }, time.Second, 10*time.Millisecond)
	assert.Eventually(t, func() bool {
		w.monitorLock.Lock()
		defer w.monitorLock.Unlock()
		return w.sidecars[sidecar].failures == 0
	}, time.Second, 10*time.Millisecond)
}

func TestDockerWatcherSidecarResyncInspectFailure(t *testing.T) {
	fake, cli := newFakeDockerAPI(t)

	const (
		sidecar = "aaaaaaaaaa01"
		backend = "bbbbbbbbbb02"
	)
	fake.addContainer(backend, map[string]string{DockerRouterLabelHost: "mc.example.com"}, "172.20.0.2", true)
	fake.addContainer(sidecar, map[string]string{DockerRouterLabelAutoScaleWith: "mc.example.com"}, "", true)

	w := newTestDockerWatcher(t, cli)
	w.config = dockerWatcherConfig{autoScaleUp: true}
	require.NoError(t, w.monitorContainers(context.Background()))
	fake.reset()

	// A transient inspect failure must not make the running backend look
	// stopped and tear down its sidecar.
	fake.failOn("inspect", backend, true)
	defer fake.failOn("inspect", backend, false)
	require.NoError(t, w.monitorContainers(context.Background()))

	w.monitorLock.Lock()
	needSync := w.sidecarsNeedSyncLocked()
	w.monitorLock.Unlock()
	assert.False(t, needSync)
	assert.Empty(t, fake.actionsOf("stop"))
	assert.True(t, fake.isRunning(sidecar))

	// Once inspect works again, the actual stopped backend stops the sidecar.
	fake.failOn("inspect", backend, false)
	fake.setRunning(backend, false)
	require.NoError(t, w.monitorContainers(context.Background()))
	assert.Eventually(t, func() bool { return !fake.isRunning(sidecar) }, time.Second, 10*time.Millisecond)
}

func TestDockerWatcherApplyContainerRoutesUpdatesRunning(t *testing.T) {
	old := &routableContainer{
		externalName:      "mc.example.com",
		containerId:       "backend",
		containerEndpoint: "172.20.0.2:25565",
		running:           false,
	}
	w := &dockerWatcherImpl{
		containerMap: map[string]*routableContainer{"mc.example.com": old},
		// No routes instance: Equal must short-circuit so no route update is
		// attempted while the runtime running flag still gets updated.
	}
	desired := &routableContainer{
		externalName:      "mc.example.com",
		containerId:       "backend",
		containerEndpoint: "172.20.0.2:25565",
		running:           true,
	}

	w.applyContainerRoutesLocked("backend", []*routableContainer{desired})
	assert.Same(t, old, w.containerMap["mc.example.com"])
	assert.True(t, old.running)

	desired.running = false
	w.applyContainerRoutesLocked("backend", []*routableContainer{desired})
	assert.False(t, old.running)
}
