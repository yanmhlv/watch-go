package watch

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestTagQuery(t *testing.T) {
	for _, tc := range []struct {
		tag  string
		want []string
	}{
		{tag: "", want: nil},
		{tag: "a", want: []string{"a"}},
	} {
		t.Run("tag="+tc.tag, func(t *testing.T) {
			consul := newFakeConsul(t)
			startWatch(t, newWatcher(t, consul.URL, tc.tag))

			query := receive(t, consul.queries)
			if got := query["tag"]; !slices.Equal(got, tc.want) {
				t.Errorf("tag parameter = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestOnlyChangedAddressesAreSent(t *testing.T) {
	consul := newFakeConsul(t)
	ch := startWatch(t, newWatcher(t, consul.URL, ""))
	receive(t, consul.queries)

	for i, tc := range []struct {
		hosts      []string
		wantUpdate bool
		want       []Address
	}{
		{hosts: nil, wantUpdate: true},
		{hosts: nil},
		{hosts: []string{"b", "a", "b"}, wantUpdate: true, want: []Address{"a:80", "b:80"}},
		{hosts: []string{"a", "b"}},
		{hosts: []string{"b", "a"}},
		{hosts: []string{"a"}, wantUpdate: true, want: []Address{"a:80"}},
		{hosts: nil, wantUpdate: true},
	} {
		consul.respond(t, tc.hosts...)

		select {
		case got := <-ch:
			if !tc.wantUpdate {
				t.Errorf("step %d: unexpected update %v", i, got)
			} else if !slices.Equal(got, tc.want) {
				t.Errorf("step %d: addresses = %v, want %v", i, got, tc.want)
			}
			if len(got) > 0 {
				got[0] = "modified by the reader"
			}
		default:
			if tc.wantUpdate {
				t.Errorf("step %d: no update, want %v", i, tc.want)
			}
		}
	}
}

func TestSlowReaderGetsLatest(t *testing.T) {
	consul := newFakeConsul(t)
	ch := startWatch(t, newWatcher(t, consul.URL, ""))
	receive(t, consul.queries)

	for _, host := range []string{"a", "b", "c"} {
		consul.respond(t, host)
	}

	want := []Address{"c:80"}
	if got := receive(t, ch); !slices.Equal(got, want) {
		t.Errorf("addresses = %v, want %v", got, want)
	}
}

func TestStop(t *testing.T) {
	consul := newFakeConsul(t)
	w := newWatcher(t, consul.URL, "")
	ch := startWatch(t, w)
	receive(t, consul.queries)
	consul.respond(t, "a")

	w.Stop()
	w.Stop()

	receive(t, consul.canceled)
	want := []Address{"a:80"}
	if got := receive(t, ch); !slices.Equal(got, want) {
		t.Errorf("unread update = %v, want %v", got, want)
	}
	expectClosed(t, ch)
}

func TestStopBeforeWatch(t *testing.T) {
	w := newWatcher(t, "127.0.0.1:0", "")
	w.Stop()
	expectClosed(t, startWatch(t, w))
}

func TestInvalidAddress(t *testing.T) {
	if _, err := NewConsulWatcher(zap.NewNop(), "ftp://127.0.0.1:1", "svc", "", ""); err == nil {
		t.Error("no error for an unsupported scheme")
	}
}

func TestNilLogger(t *testing.T) {
	if _, err := NewConsulWatcher(nil, "127.0.0.1:0", "svc", "", ""); err != nil {
		t.Error(err)
	}
}

// fakeConsul reports every health query to queries and holds it until the test
// calls respond or the client cancels it.
type fakeConsul struct {
	*httptest.Server
	queries   chan url.Values
	responses chan []string
	canceled  chan struct{}
}

func newFakeConsul(t *testing.T) *fakeConsul {
	t.Helper()

	f := &fakeConsul{
		queries:   make(chan url.Values),
		responses: make(chan []string),
		canceled:  make(chan struct{}, 1),
	}
	var index atomic.Int64
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case f.queries <- r.URL.Query():
		case <-r.Context().Done():
			return
		}

		select {
		case hosts := <-f.responses:
			i := index.Add(1)
			var entries []string
			for _, host := range hosts {
				// The check output makes every response different.
				entries = append(entries, fmt.Sprintf(
					`{"Node":{"Address":%q},"Service":{"Port":80},"Checks":[{"Output":"%d"}]}`, host, i))
			}
			w.Header().Set("X-Consul-Index", fmt.Sprint(i))
			fmt.Fprintf(w, "[%s]", strings.Join(entries, ","))
		case <-r.Context().Done():
			f.canceled <- struct{}{}
		}
	}))
	t.Cleanup(f.Close)
	return f
}

// respond answers the held query and waits for the next one, which the watcher
// sends only after it has handled the response.
func (f *fakeConsul) respond(t *testing.T, hosts ...string) {
	t.Helper()

	f.responses <- hosts
	receive(t, f.queries)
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

func startWatch(t *testing.T, w *ConsulWatcher) <-chan []Address {
	t.Helper()

	ch, err := w.Watch()
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()

	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("the channel is closed")
		}
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a value")
	}
	panic("unreachable")
}

func expectClosed(t *testing.T, ch <-chan []Address) {
	t.Helper()

	select {
	case addrs, ok := <-ch:
		if ok {
			t.Errorf("got %v, want a closed channel", addrs)
		}
	case <-time.After(5 * time.Second):
		t.Error("timed out waiting for the channel to close")
	}
}
