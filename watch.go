package watch

import (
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
	Address = string

	Watcher interface {
		Watch() (<-chan []Address, error)
	}

	ConsulWatcher struct {
		logger     *zap.Logger
		plan       *watch.Plan
		consulAddr Address

		once sync.Once

		ch  chan []Address
		err error
	}

	logger struct {
		logger *zap.Logger
	}
)

var _ Watcher = (*ConsulWatcher)(nil)

func (w *logger) Write(data []byte) (int, error) {
	w.logger.Warn(string(data))
	return len(data), nil
}

// NewConsulWatcher creates a watcher of the passing instances of a service.
// An empty tag means any tag. A nil log disables logging.
func NewConsulWatcher(log *zap.Logger, consulAddr, name, dc, tag string) (*ConsulWatcher, error) {
	if log == nil {
		log = zap.NewNop()
	}

	params := map[string]interface{}{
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

	w := &ConsulWatcher{
		logger:     log,
		consulAddr: consulAddr,
		plan:       plan,
		ch:         make(chan []Address, 1),
	}
	w.plan.LogOutput = &logger{log.With(zap.String("module", "consul_watcher"))}

	// Both are used only by the plan's goroutine.
	var last []Address
	published := false
	w.plan.Handler = func(i uint64, data interface{}) {
		var addrs []Address
		for _, srv := range data.([]*api.ServiceEntry) {
			host := srv.Service.Address
			if host == "" {
				host = srv.Node.Address
			}

			addrs = append(addrs, net.JoinHostPort(host, strconv.Itoa(srv.Service.Port)))
		}
		slices.Sort(addrs)
		addrs = slices.Compact(addrs)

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

// publish replaces an unread update with the given one, so that a slow reader
// always gets the latest addresses. It never blocks, because the plan's
// goroutine is the only sender.
func (w *ConsulWatcher) publish(addrs []Address) {
	select {
	case <-w.ch:
	default:
	}
	w.ch <- addrs
}

// Watch starts watching on the first call and returns the channel of address
// updates. The addresses are sorted and unique, and an update is sent only when
// they change. Every call returns the same channel. It is closed after Stop, or
// right away if the Consul client can't be created, in which case every call
// returns the error.
func (w *ConsulWatcher) Watch() (<-chan []Address, error) {
	w.once.Do(func() {
		log := hclog.New(&hclog.LoggerOptions{Name: "watch", Output: w.plan.LogOutput})

		client, err := w.newClient(log)
		if err != nil {
			w.err = err
			w.logger.Error("creating consul client error", zap.String("consul_address", w.consulAddr), zap.Error(err))
			close(w.ch)
			return
		}

		go func() {
			defer close(w.ch)
			if err := w.plan.RunWithClientAndHclog(client, log); err != nil {
				w.logger.Error("running watch plan error", zap.String("consul_address", w.consulAddr), zap.Error(err))
			}
		}()
	})

	return w.ch, w.err
}

// Stop stops watching and cancels the request in flight, after which the
// channel returned by Watch is closed. An update that was not read yet can
// still be received before that. A stopped watcher can't be restarted. Stop is
// safe to call several times and from any goroutine.
func (w *ConsulWatcher) Stop() {
	w.plan.Stop()
}

func (w *ConsulWatcher) newClient(log hclog.Logger) (*api.Client, error) {
	conf := api.DefaultConfigWithLogger(log)
	conf.Address = w.consulAddr
	conf.Datacenter = w.plan.Datacenter
	return api.NewClient(conf)
}
