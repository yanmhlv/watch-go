package watch

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/consul/api"
	"go.uber.org/zap"
)

const timeout = 5 * time.Second

// fakeConsul answers the first n health queries at once, with the query's
// number as the index and the service port, and blocks the later ones.
type fakeConsul struct {
	*httptest.Server
	blocked chan struct{} // closed once a query blocks
	done    chan struct{} // closed once a blocked query is canceled

	mu      sync.Mutex
	count   int
	queries []map[string][]string
}

func newFakeConsul(t *testing.T, n int) *fakeConsul {
	t.Helper()

	f := &fakeConsul{blocked: make(chan struct{}), done: make(chan struct{})}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.count++
		i := f.count
		f.queries = append(f.queries, r.URL.Query())
		f.mu.Unlock()

		if i > n {
			if i == n+1 {
				close(f.blocked)
				defer close(f.done)
			}
			<-r.Context().Done()
			return
		}
		w.Header().Set("X-Consul-Index", fmt.Sprint(i))
		fmt.Fprintf(w, `[{"Node":{"Address":"10.0.0.1"},"Service":{"Port":%d}}]`, i)
	}))
	t.Cleanup(f.Close)
	return f
}

func newWatcher(t *testing.T, addr, tag string) *ConsulWatcher {
	t.Helper()

	w, err := NewConsulWatcher(zap.NewNop(), addr, "svc", "", tag)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop) // runs before the server's Close, which waits for queries
	return w
}

func wait(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func receive(t *testing.T, ch <-chan []Address) ([]Address, bool) {
	t.Helper()

	select {
	case addrs, ok := <-ch:
		return addrs, ok
	case <-time.After(timeout):
		t.Fatal("timed out waiting for the watch channel")
		return nil, false
	}
}

func TestTagQuery(t *testing.T) {
	for _, tc := range []struct {
		tag  string
		want []string
	}{
		{tag: "", want: nil},
		{tag: "a", want: []string{"a"}},
	} {
		t.Run("tag="+tc.tag, func(t *testing.T) {
			consul := newFakeConsul(t, 1)
			ch, err := newWatcher(t, consul.URL, tc.tag).Watch()
			if err != nil {
				t.Fatal(err)
			}
			receive(t, ch)

			consul.mu.Lock()
			defer consul.mu.Unlock()
			if got := consul.queries[0]["tag"]; !reflect.DeepEqual(got, tc.want) {
				t.Errorf("tag parameter = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSlowReaderGetsLatest(t *testing.T) {
	consul := newFakeConsul(t, 5)
	ch, err := newWatcher(t, consul.URL, "").Watch()
	if err != nil {
		t.Fatal(err)
	}

	// The sixth query is sent only after the fifth update was handled.
	wait(t, consul.blocked, "all updates")

	want := []Address{"10.0.0.1:5"}
	if got, _ := receive(t, ch); !reflect.DeepEqual(got, want) {
		t.Errorf("addresses = %v, want %v", got, want)
	}
}

func TestStop(t *testing.T) {
	consul := newFakeConsul(t, 2)
	w := newWatcher(t, consul.URL, "")
	ch, err := w.Watch()
	if err != nil {
		t.Fatal(err)
	}
	wait(t, consul.blocked, "a blocking query")

	w.Stop()
	w.Stop()

	wait(t, consul.done, "the query to be canceled")
	if _, ok := receive(t, ch); !ok {
		t.Error("the unread update was lost")
	}
	if addrs, ok := receive(t, ch); ok {
		t.Errorf("got %v after Stop, want a closed channel", addrs)
	}
}

func TestStopBeforeWatch(t *testing.T) {
	w := newWatcher(t, "127.0.0.1:0", "")
	w.Stop()

	ch, err := w.Watch()
	if err != nil {
		t.Fatal(err)
	}
	if addrs, ok := receive(t, ch); ok {
		t.Errorf("got %v, want a closed channel", addrs)
	}
}

func TestWatchReturnsClientError(t *testing.T) {
	w := newWatcher(t, "ftp://127.0.0.1:1", "")

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch, err := w.Watch()
			if err == nil {
				t.Error("Watch returned no error for an unsupported scheme")
			}
			if _, ok := <-ch; ok {
				t.Error("the channel is not closed")
			}
		}()
	}
	wg.Wait()
}

func TestNilLogger(t *testing.T) {
	w, err := NewConsulWatcher(nil, "ftp://127.0.0.1:1", "svc", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Watch(); err == nil { // logs the error
		t.Error("Watch returned no error for an unsupported scheme")
	}
}

func TestUnchangedAddressesAreNotRepeated(t *testing.T) {
	entries := func(addrs ...string) []*api.ServiceEntry {
		var res []*api.ServiceEntry
		for _, addr := range addrs {
			res = append(res, &api.ServiceEntry{
				Node:    &api.Node{},
				Service: &api.AgentService{Address: addr, Port: 80},
			})
		}
		return res
	}
	w := newWatcher(t, "127.0.0.1:0", "")

	for i, tc := range []struct {
		addrs []string
		want  []Address // nil if no update is expected
	}{
		{addrs: nil, want: []Address{}},
		{addrs: nil},
		{addrs: []string{"b", "a", "b"}, want: []Address{"a:80", "b:80"}},
		{addrs: []string{"a", "b"}},
		{addrs: []string{"b", "a"}},
		{addrs: []string{"a"}, want: []Address{"a:80"}},
		{addrs: nil, want: []Address{}},
	} {
		w.plan.Handler(uint64(i), entries(tc.addrs...))

		select {
		case got := <-w.ch:
			if tc.want == nil {
				t.Errorf("step %d: unexpected update %v", i, got)
			} else if !slices.Equal(got, tc.want) {
				t.Errorf("step %d: addresses = %v, want %v", i, got, tc.want)
			}
			if len(got) > 0 {
				got[0] = "modified by the reader"
			}
		default:
			if tc.want != nil {
				t.Errorf("step %d: no update, want %v", i, tc.want)
			}
		}
	}
}
