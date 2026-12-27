// Package watch reports the addresses of a service's instances as they change.
package watch

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/hashicorp/consul/api"
)

// The delay before a failed query is repeated doubles after each failure.
const (
	minRetryDelay = time.Second
	maxRetryDelay = 30 * time.Second
)

type (
	// Address is a "host:port" pair.
	Address = string

	// ConsulWatcher watches the passing instances of a service in Consul. It is
	// safe for concurrent use.
	ConsulWatcher struct {
		health  *api.Health
		service string
		tag     string
	}
)

// NewConsulWatcher returns an error if the parameters are invalid. It doesn't
// connect to Consul. An empty dc means the agent's datacenter, an empty tag
// means any tag.
func NewConsulWatcher(consulAddr, service, dc, tag string) (*ConsulWatcher, error) {
	if service == "" {
		return nil, errors.New("create consul watcher: empty service name")
	}

	conf := api.DefaultConfig()
	conf.Address = consulAddr
	conf.Datacenter = dc
	client, err := api.NewClient(conf)
	if err != nil {
		return nil, fmt.Errorf("create consul client for %q: %w", consulAddr, err)
	}

	return &ConsulWatcher{health: client.Health(), service: service, tag: tag}, nil
}

// Watch returns the service's addresses, sorted and unique, and then again each
// time they change:
//
//	for addrs, err := range watcher.Watch(ctx) {
//		if err != nil {
//			log.Print(err)
//			continue
//		}
//		update(addrs)
//	}
//
// The loop blocks between changes. It ends when ctx is done, without reporting
// that as an error. Changes made while the loop body runs are merged into the
// next result.
//
// A failed query is reported as an error, with no addresses. Continuing the loop
// repeats the query after a delay, breaking out of it gives up. The first
// addresses after an error are reported even if they haven't changed.
//
// Every range over the result is an independent watch.
func (w *ConsulWatcher) Watch(ctx context.Context) iter.Seq2[[]Address, error] {
	return func(yield func([]Address, error) bool) {
		var (
			index      uint64 // zero makes the query return at once
			last       []Address
			reported   bool // whether last is what the caller has seen
			retryDelay = minRetryDelay
		)
		for {
			addrs, newIndex, err := w.query(ctx, index)
			if ctx.Err() != nil {
				return
			}

			if err != nil {
				if !yield(nil, err) || !sleep(ctx, retryDelay) {
					return
				}
				index, reported = 0, false
				retryDelay = min(retryDelay*2, maxRetryDelay)
				continue
			}
			retryDelay = minRetryDelay

			// The index goes backwards when Consul's state is restored. Waiting
			// for the old one would miss changes.
			if newIndex < index {
				newIndex = 0
			}
			index = newIndex

			// Consul also reports changes that don't affect the addresses, such
			// as a new health check output.
			if reported && slices.Equal(addrs, last) {
				continue
			}
			// The caller owns the slice it gets and may modify it.
			last, reported = slices.Clone(addrs), true
			if !yield(addrs, nil) {
				return
			}
		}
	}
}

// query returns the current addresses and their index. It blocks while Consul's
// index equals the given one, up to Consul's own time limit.
func (w *ConsulWatcher) query(ctx context.Context, index uint64) ([]Address, uint64, error) {
	opts := (&api.QueryOptions{WaitIndex: index}).WithContext(ctx)
	entries, meta, err := w.health.Service(w.service, w.tag, true, opts)
	if err != nil {
		return nil, 0, fmt.Errorf("query consul for service %q: %w", w.service, err)
	}
	return addresses(entries), meta.LastIndex, nil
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

// sleep returns false if ctx is done before the delay has passed.
func sleep(ctx context.Context, delay time.Duration) bool {
	select {
	case <-time.After(delay):
		return true
	case <-ctx.Done():
		return false
	}
}
