// Package watch reports the addresses of a service's instances as they change.
package watch

import (
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"

	"github.com/hashicorp/consul/api"
	"github.com/hashicorp/consul/api/watch"
	"github.com/hashicorp/go-hclog"
	"go.uber.org/zap"
)

type (
	// Address is a "host:port" pair.
	Address = string

	Watcher interface {
		Watch() (<-chan []Address, error)
	}

	// ConsulWatcher watches the passing instances of a service in Consul.
	ConsulWatcher struct {
		logger     *zap.Logger
		client     *api.Client
		plan       *watch.Plan
		consulAddr Address

		once sync.Once
		ch   chan []Address
	}
)

var _ Watcher = (*ConsulWatcher)(nil)

// NewConsulWatcher returns an error if the parameters are invalid. It doesn't
// connect to Consul. An empty tag means any tag. A nil log disables logging.
func NewConsulWatcher(log *zap.Logger, consulAddr, name, dc, tag string) (*ConsulWatcher, error) {
	if log == nil {
		log = zap.NewNop()
	}

	params := map[string]any{
		"type":        "service",
		"service":     name,
		"datacenter":  dc,
		"passingonly": true,
	}
	// An empty tag must be omitted: Consul would treat it as a filter that
	// matches no service.
	if tag != "" {
		params["tag"] = tag
	}
	plan, err := watch.Parse(params)
	if err != nil {
		return nil, err
	}
	plan.Logger = hclog.New(&hclog.LoggerOptions{
		Name:   "watch",
		Output: &logWriter{log.With(zap.String("module", "consul_watcher"))},
	})

	conf := api.DefaultConfigWithLogger(plan.Logger)
	conf.Address = consulAddr
	conf.Datacenter = dc
	client, err := api.NewClient(conf)
	if err != nil {
		return nil, fmt.Errorf("create consul client for %q: %w", consulAddr, err)
	}

	w := &ConsulWatcher{
		logger:     log,
		client:     client,
		plan:       plan,
		consulAddr: consulAddr,
		ch:         make(chan []Address, 1),
	}

	// Both are used only by the plan's goroutine.
	var last []Address
	published := false
	plan.Handler = func(_ uint64, data any) {
		addrs := addresses(data.([]*api.ServiceEntry))

		// Consul also reports changes that don't affect the addresses, such as
		// a new health check output. The first result is always published, even
		// if it is empty.
		if published && slices.Equal(addrs, last) {
			return
		}
		// The reader owns the published slice and may modify it.
		last, published = slices.Clone(addrs), true
		w.publish(addrs)
	}

	return w, nil
}

// Watch starts watching on the first call and returns the channel of address
// updates. The addresses are sorted and unique, and an update is sent only when
// they change. A slow reader gets only the latest update. Every call returns the
// same channel, which is closed after Stop. The error is always nil.
func (w *ConsulWatcher) Watch() (<-chan []Address, error) {
	w.once.Do(func() {
		go func() {
			defer close(w.ch)
			if err := w.plan.RunWithClientAndHclog(w.client, w.plan.Logger); err != nil {
				w.logger.Error("running watch plan error", zap.String("consul_address", w.consulAddr), zap.Error(err))
			}
		}()
	})

	return w.ch, nil
}

// Stop stops watching and cancels the request in flight, after which the
// channel returned by Watch is closed. An update that was not read yet can
// still be received before that. A stopped watcher can't be restarted. Stop is
// safe to call several times and from any goroutine.
func (w *ConsulWatcher) Stop() {
	w.plan.Stop()
}

// publish replaces an unread update with the given one. It never blocks,
// because the plan's goroutine is the only sender.
func (w *ConsulWatcher) publish(addrs []Address) {
	select {
	case <-w.ch:
	default:
	}
	w.ch <- addrs
}

func addresses(entries []*api.ServiceEntry) []Address {
	var addrs []Address
	for _, entry := range entries {
		host := entry.Service.Address
		if host == "" {
			host = entry.Node.Address
		}
		addrs = append(addrs, net.JoinHostPort(host, strconv.Itoa(entry.Service.Port)))
	}

	slices.Sort(addrs)
	return slices.Compact(addrs)
}

// logWriter passes the output of Consul's logger to zap.
type logWriter struct {
	logger *zap.Logger
}

func (w *logWriter) Write(data []byte) (int, error) {
	w.logger.Warn(string(data))
	return len(data), nil
}
