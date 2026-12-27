package watch

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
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
			startWatch(t, consul, tc.tag)

			query := receive(t, consul.queries)
			if got := query["tag"]; !slices.Equal(got, tc.want) {
				t.Errorf("tag parameter = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestOnlyChangedAddressesAreReported(t *testing.T) {
	consul := newFakeConsul(t)
	results, _ := startWatch(t, consul, "")

	for i, tc := range []struct {
		hosts      []string
		wantResult bool
		want       []Address
	}{
		{hosts: nil, wantResult: true},
		{hosts: nil},
		{hosts: []string{"b", "a", "b"}, wantResult: true, want: []Address{"a:80", "b:80"}},
		{hosts: []string{"a", "b"}},
		{hosts: []string{"b", "a"}},
		{hosts: []string{"a"}, wantResult: true, want: []Address{"a:80"}},
		{hosts: nil, wantResult: true},
	} {
		// An unexpected result blocks the watch, so this query never comes.
		receive(t, consul.queries)
		consul.responses <- response{index: i + 1, hosts: tc.hosts}

		if tc.wantResult {
			expectAddresses(t, results, tc.want...)
		}
	}
	receive(t, consul.queries)
}

func TestQueryIndex(t *testing.T) {
	consul := newFakeConsul(t)
	results, _ := startWatch(t, consul, "")

	expectIndex := func(want string) {
		t.Helper()
		if got := receive(t, consul.queries).Get("index"); got != want {
			t.Errorf("index = %q, want %q", got, want)
		}
	}

	expectIndex("")
	consul.responses <- response{index: 7, hosts: []string{"a"}}
	expectAddresses(t, results, "a:80")

	expectIndex("7")
	consul.responses <- response{index: 3, hosts: []string{"b"}}
	expectAddresses(t, results, "b:80")

	expectIndex("")
}

func TestErrorIsReportedAndRetried(t *testing.T) {
	consul := newFakeConsul(t)
	results, _ := startWatch(t, consul, "")

	receive(t, consul.queries)
	consul.responses <- response{index: 7, hosts: []string{"a"}}
	expectAddresses(t, results, "a:80")

	receive(t, consul.queries)
	consul.responses <- response{failed: true}
	if got := receive(t, results); got.err == nil {
		t.Errorf("got addresses %v, want an error", got.addrs)
	}

	if got := receive(t, consul.queries).Get("index"); got != "" {
		t.Errorf("index after an error = %q, want none", got)
	}
	consul.responses <- response{index: 7, hosts: []string{"a"}}
	expectAddresses(t, results, "a:80")
}

func TestCancelEndsWatch(t *testing.T) {
	t.Run("during a query", func(t *testing.T) {
		consul := newFakeConsul(t)
		results, cancel := startWatch(t, consul, "")
		receive(t, consul.queries)

		cancel()
		expectEnd(t, results)
	})

	t.Run("during a retry delay", func(t *testing.T) {
		consul := newFakeConsul(t)
		results, cancel := startWatch(t, consul, "")
		receive(t, consul.queries)
		consul.responses <- response{failed: true}
		receive(t, results)

		cancel()
		expectEnd(t, results)
	})
}

func TestInvalidParameters(t *testing.T) {
	for _, tc := range []struct{ name, addr, service string }{
		{name: "unsupported scheme", addr: "ftp://127.0.0.1:1", service: "svc"},
		{name: "empty service", addr: "127.0.0.1:1", service: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewConsulWatcher(tc.addr, tc.service, "", ""); err == nil {
				t.Error("no error")
			}
		})
	}
}

// fakeConsul reports every health query to queries and holds it until the test
// sends a response or the client cancels it.
type fakeConsul struct {
	*httptest.Server
	queries   chan url.Values
	responses chan response
}

type response struct {
	failed bool
	index  int
	hosts  []string
}

func newFakeConsul(t *testing.T) *fakeConsul {
	t.Helper()

	f := &fakeConsul{queries: make(chan url.Values), responses: make(chan response)}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case f.queries <- r.URL.Query():
		case <-r.Context().Done():
			return
		}

		select {
		case resp := <-f.responses:
			if resp.failed {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			var entries []string
			for _, host := range resp.hosts {
				entries = append(entries, fmt.Sprintf(`{"Node":{"Address":%q},"Service":{"Port":80}}`, host))
			}
			w.Header().Set("X-Consul-Index", fmt.Sprint(resp.index))
			fmt.Fprintf(w, "[%s]", strings.Join(entries, ","))
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(f.Close)
	return f
}

type result struct {
	addrs []Address
	err   error
}

// startWatch passes the results of a watch to the returned channel and closes it
// when the watch ends.
func startWatch(t *testing.T, consul *fakeConsul, tag string) (<-chan result, context.CancelFunc) {
	t.Helper()

	w, err := NewConsulWatcher(consul.URL, "svc", "", tag)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	results := make(chan result)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(results)
		for addrs, err := range w.Watch(ctx) {
			select {
			case results <- result{slices.Clone(addrs), err}:
			case <-ctx.Done():
			}
			if len(addrs) > 0 {
				addrs[0] = "modified by the caller"
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return results, cancel
}

func expectAddresses(t *testing.T, results <-chan result, want ...Address) {
	t.Helper()

	got := receive(t, results)
	if got.err != nil {
		t.Fatal(got.err)
	}
	if !slices.Equal(got.addrs, want) {
		t.Errorf("addresses = %v, want %v", got.addrs, want)
	}
}

func expectEnd(t *testing.T, results <-chan result) {
	t.Helper()

	select {
	case got, ok := <-results:
		if ok {
			t.Errorf("got %+v, want the end of the watch", got)
		}
	case <-time.After(5 * time.Second):
		t.Error("timed out waiting for the watch to end")
	}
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
