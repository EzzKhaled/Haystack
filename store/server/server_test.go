package server

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"haystack/store/volume"
)

func do(t *testing.T, method, url string, body []byte) (int, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, url, bytes.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func TestStoreHTTP(t *testing.T) {
	dir := t.TempDir()
	st := volume.NewStore(dir, 0)
	srv := New(st)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	if code, _ := do(t, "GET", ts.URL+"/healthz", nil); code != 503 {
		t.Fatalf("healthz before ready: %d", code)
	}
	srv.SetReady()
	if code, _ := do(t, "GET", ts.URL+"/healthz", nil); code != 200 {
		t.Fatalf("healthz: %d", code)
	}

	full, thumb := []byte("FULL-IMAGE-BYTES"), []byte("thumb")
	base := ts.URL + "/internal/volumes/1/photos/77"
	if code, b := do(t, "PUT", base+"?cookie=5&full_len=16", append(append([]byte{}, full...), thumb...)); code != 201 {
		t.Fatalf("put: %d %s", code, b)
	}
	if code, b := do(t, "GET", base+"?size=full&cookie=5", nil); code != 200 || !bytes.Equal(b, full) {
		t.Fatalf("get full: %d %q", code, b)
	}
	if code, b := do(t, "GET", base+"?size=thumb&cookie=5", nil); code != 200 || !bytes.Equal(b, thumb) {
		t.Fatalf("get thumb: %d %q", code, b)
	}
	if code, _ := do(t, "GET", base+"?size=full&cookie=6", nil); code != 404 {
		t.Fatalf("wrong cookie: %d", code)
	}
	if code, _ := do(t, "GET", ts.URL+"/internal/volumes/9/photos/77?cookie=5", nil); code != 404 {
		t.Fatalf("unknown volume: %d", code)
	}

	_, m := do(t, "GET", ts.URL+"/metrics", nil)
	if !strings.Contains(string(m), "haystack_store_reads_total 3") || !strings.Contains(string(m), "haystack_store_disk_ops_total 3") {
		t.Fatalf("metrics:\n%s", m)
	}

	if code, _ := do(t, "DELETE", base, nil); code != 204 {
		t.Fatalf("delete: %d", code)
	}
	if code, _ := do(t, "GET", base+"?size=thumb&cookie=5", nil); code != 404 {
		t.Fatalf("after delete: %d", code)
	}
	if code, _ := do(t, "DELETE", ts.URL+"/internal/volumes/1/photos/999", nil); code != 404 {
		t.Fatalf("delete unknown: %d", code)
	}

	// Compaction with the live-id list drops the photo the directory does not know.
	do(t, "PUT", ts.URL+"/internal/volumes/1/photos/1?cookie=1&full_len=3", []byte("abcde"))
	do(t, "PUT", ts.URL+"/internal/volumes/1/photos/2?cookie=1&full_len=3", []byte("abcde"))
	if code, b := do(t, "POST", ts.URL+"/internal/volumes/1/compact", []byte("1\n2\n")); code != 200 {
		t.Fatalf("compact: %d %s", code, b)
	}
	if code, _ := do(t, "GET", ts.URL+"/internal/volumes/1/photos/2?cookie=1", nil); code != 200 {
		t.Fatalf("photo lost in compaction: %d", code)
	}

	// Restart: a new server over the same directory sees the same data.
	st.Close()
	st2 := volume.NewStore(dir, 0)
	if err := st2.Load(); err != nil {
		t.Fatal(err)
	}
	ts2 := httptest.NewServer(New(st2))
	defer ts2.Close()
	if code, _ := do(t, "GET", ts2.URL+"/internal/volumes/1/photos/1?size=thumb&cookie=1", nil); code != 200 {
		t.Fatalf("after restart: %d", code)
	}
	if code, _ := do(t, "GET", ts2.URL+"/internal/volumes/1/photos/77?cookie=5", nil); code != 404 {
		t.Fatalf("deleted photo back after restart: %d", code)
	}
}
