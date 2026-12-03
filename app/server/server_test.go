package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"haystack/app/cache"
	"haystack/app/directory"
	"haystack/app/metrics"
	"haystack/app/repair"
	appserver "haystack/app/server"
	"haystack/app/storeclient"
	storesrv "haystack/store/server"
	"haystack/store/volume"
)

// ---------------------------------------------------------------- real store nodes

type tstore struct {
	t    *testing.T
	dir  string
	addr string
	ts   *httptest.Server
	st   *volume.Store
}

func startStore(t *testing.T, dir, addr string) *tstore {
	t.Helper()
	st := volume.NewStore(dir, 0)
	if err := st.Load(); err != nil { // startup recovery, as in cmd/store
		t.Fatal(err)
	}
	srv := storesrv.New(st)
	srv.SetReady()
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var ln net.Listener
	var err error
	for i := 0; i < 50; i++ { // a just-closed port can take a moment to be free again
		if ln, err = net.Listen("tcp", addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewUnstartedServer(srv)
	ts.Listener.Close()
	ts.Listener = ln
	ts.Start()
	return &tstore{t: t, dir: dir, addr: ln.Addr().String(), ts: ts, st: st}
}

func (s *tstore) url() string { return "http://" + s.addr }

func (s *tstore) kill() {
	s.ts.CloseClientConnections()
	s.ts.Close()
	s.st.Close()
}

func (s *tstore) restart() *tstore { return startStore(s.t, s.dir, s.addr) }

// ---------------------------------------------------------------- whole app

type env struct {
	t      *testing.T
	app    *httptest.Server
	dir    *directory.Memory
	stores [2]*tstore
	photoR *miniredis.Miniredis // cache1
	metaR  *miniredis.Miniredis // dir_cache
	client *storeclient.Client
	reg    *metrics.Registry
	worker *repair.Worker
	meta   *cache.Meta
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{t: t, reg: metrics.New()}
	for i := range e.stores {
		e.stores[i] = startStore(t, t.TempDir(), "")
	}
	t.Cleanup(func() {
		for _, s := range e.stores {
			if s != nil {
				s.ts.CloseClientConnections()
				s.ts.Close()
			}
		}
	})
	urls := []string{e.stores[0].url(), e.stores[1].url()}
	e.dir = directory.NewMemory(directory.Volume{ID: 1, Replicas: urls})

	e.photoR, e.metaR = miniredis.RunT(t), miniredis.RunT(t)
	pr := redis.NewClient(cache.Options(e.photoR.Addr(), 150*time.Millisecond))
	mr := redis.NewClient(cache.Options(e.metaR.Addr(), 150*time.Millisecond))
	t.Cleanup(func() { pr.Close(); mr.Close() })
	e.meta = cache.NewMeta(mr)

	e.client = storeclient.New(storeclient.Options{Cooldown: 300 * time.Millisecond})
	app := appserver.New(appserver.Config{
		Dir: e.dir, Photos: cache.NewPhotos(pr), Meta: e.meta, Stores: e.client, StoreURLs: urls, Metrics: e.reg,
	})
	e.app = httptest.NewServer(app)
	t.Cleanup(e.app.Close)
	e.worker = &repair.Worker{Dir: e.dir, Stores: e.client, Metrics: e.reg}
	return e
}

func testPNG(seed int64, w, h int) []byte {
	rnd := rand.New(rand.NewSource(seed))
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.Set(x, y, color.RGBA{uint8(x*2 + rnd.Intn(40)), uint8(y*2 + rnd.Intn(40)), uint8(rnd.Intn(256)), 255})
		}
	}
	var b bytes.Buffer
	png.Encode(&b, img)
	return b.Bytes()
}

func (e *env) upload(seed int64) string {
	e.t.Helper()
	resp, err := http.Post(e.app.URL+"/photos", "image/png", bytes.NewReader(testPNG(seed, 200, 200)))
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 201 {
		e.t.Fatalf("upload: %d %s", resp.StatusCode, body)
	}
	var out struct{ ID string }
	if err := json.Unmarshal(body, &out); err != nil || out.ID == "" {
		e.t.Fatalf("upload body %s", body)
	}
	return out.ID
}

func (e *env) get(id, size string) (int, []byte, http.Header) {
	e.t.Helper()
	resp, err := http.Get(fmt.Sprintf("%s/photos/%s?size=%s", e.app.URL, id, size))
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b, resp.Header
}

func (e *env) del(id string) int {
	e.t.Helper()
	req, _ := http.NewRequest(http.MethodDelete, e.app.URL+"/photos/"+id, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (e *env) status(path string) int {
	resp, err := http.Get(e.app.URL + path)
	if err != nil {
		e.t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (e *env) onStore(s *tstore, id string, size string) error {
	n, _ := strconv.ParseUint(id, 10, 64)
	p, err := e.dir.GetPhoto(context.Background(), n)
	if err != nil {
		return err
	}
	_, err = e.client.Get(context.Background(), s.url(), p.VolumeID, p.ID, size, p.Cookie)
	return err
}

// ---------------------------------------------------------------- tests

func TestUploadReadDeleteContract(t *testing.T) {
	e := newEnv(t)
	id := e.upload(1)

	st, full, h := e.get(id, "full")
	if st != 200 || !strings.HasPrefix(h.Get("Content-Type"), "image/") || h.Get("X-Cache") != "MISS" {
		t.Fatalf("first read: %d %v", st, h)
	}
	if !bytes.HasPrefix(full, []byte("RIFF")) || string(full[8:12]) != "WEBP" {
		t.Fatal("full variant is not WebP")
	}
	st, thumb, _ := e.get(id, "thumb")
	if st != 200 || len(thumb) >= len(full) {
		t.Fatalf("thumb %d bytes must be smaller than full %d (status %d)", len(thumb), len(full), st)
	}
	// second read of full: from cache1, identical bytes
	st, again, h := e.get(id, "full")
	if st != 200 || h.Get("X-Cache") != "HIT" || !bytes.Equal(again, full) {
		t.Fatalf("second read: %d %s", st, h.Get("X-Cache"))
	}
	if e.reg.CacheHits.Load() < 1 || e.reg.CacheMisses.Load() < 2 {
		t.Fatalf("hits=%d misses=%d", e.reg.CacheHits.Load(), e.reg.CacheMisses.Load())
	}

	// both replicas hold both sizes
	for _, s := range e.stores {
		for _, size := range []string{"full", "thumb"} {
			if err := e.onStore(s, id, size); err != nil {
				t.Fatalf("replica %s missing %s: %v", s.url(), size, err)
			}
		}
	}

	// unknown ids: 404, including ids that are not numbers at all (D11)
	for _, bad := range []string{"123456789", "no-such-photo-123", "-5", "99999999999999999999999"} {
		if st, _, _ := e.get(bad, "full"); st != 404 {
			t.Fatalf("id %q: %d, want 404", bad, st)
		}
	}
	if st, _, _ := e.get(id, "huge"); st != 400 {
		t.Fatalf("bad size: %d", st)
	}

	// delete after a warm-cache read: 404 for both sizes (D4, D8)
	if st := e.del(id); st != 204 {
		t.Fatalf("delete: %d", st)
	}
	for _, size := range []string{"full", "thumb"} {
		if st, _, _ := e.get(id, size); st != 404 {
			t.Fatalf("%s after delete: %d", size, st)
		}
	}
	if st := e.del(id); st != 404 {
		t.Fatalf("second delete: %d, want 404", st)
	}
	if st := e.del("nope"); st != 404 {
		t.Fatalf("delete of garbage id: %d", st)
	}
	// the stores really tombstoned it
	for _, s := range e.stores {
		if err := e.onStore(s, id, "full"); err == nil {
			t.Fatalf("store %s still serves the deleted photo", s.url())
		}
	}
}

func TestUploadValidation(t *testing.T) {
	e := newEnv(t)
	resp, _ := http.Post(e.app.URL+"/photos", "text/plain", strings.NewReader("hi"))
	if resp.StatusCode != 415 {
		t.Fatalf("wrong content type: %d", resp.StatusCode)
	}
	resp, _ = http.Post(e.app.URL+"/photos", "image/png", strings.NewReader("this is not a png"))
	if resp.StatusCode != 400 {
		t.Fatalf("garbage body: %d", resp.StatusCode)
	}
	// a tiny image still gets a thumbnail strictly smaller than the full image
	resp, _ = http.Post(e.app.URL+"/photos", "image/png", bytes.NewReader(testPNG(3, 8, 8)))
	if resp.StatusCode != 201 {
		t.Fatalf("tiny png: %d", resp.StatusCode)
	}
}

func TestStoreKilledReadsContinueAndRepairAfterRestart(t *testing.T) {
	e := newEnv(t)
	old := []string{e.upload(10), e.upload(11), e.upload(12)}
	toDelete := old[0]

	e.stores[0].kill()
	e.photoR.FlushAll() // force every read to go to a store

	for _, id := range old {
		for _, size := range []string{"full", "thumb"} {
			if st, _, _ := e.get(id, size); st != 200 {
				t.Fatalf("read of %s/%s with store1 down: %d", id, size, st)
			}
		}
	}
	if e.status("/healthz") != 200 {
		t.Fatal("/healthz must stay 200 with one store down")
	}
	// writes and deletes still succeed with W=1 (D2) and leave repair rows
	newID := e.upload(13)
	if st := e.del(toDelete); st != 204 {
		t.Fatalf("delete during outage: %d", st)
	}
	reps, _ := e.dir.PendingRepairs(context.Background(), 10)
	ops := map[string]int{}
	for _, r := range reps {
		if r.Store != e.stores[0].url() {
			t.Fatalf("repair for the wrong store: %+v", r)
		}
		ops[r.Op]++
	}
	if ops[directory.OpPut] != 1 || ops[directory.OpDelete] != 1 {
		t.Fatalf("repair rows %v", ops)
	}

	// store1 restarts (rebuilds its state from disk) and the worker replays what it missed
	e.stores[0] = e.stores[0].restart()
	time.Sleep(400 * time.Millisecond) // let the breaker cooldown pass
	done, err := e.worker.Once(context.Background())
	if err != nil || done != 2 {
		t.Fatalf("repair pass: done=%d err=%v", done, err)
	}
	for _, size := range []string{"full", "thumb"} {
		if err := e.onStore(e.stores[0], newID, size); err != nil {
			t.Fatalf("store1 did not receive %s of the photo uploaded during its outage: %v", size, err)
		}
		if err := e.onStore(e.stores[0], old[1], size); err != nil {
			t.Fatalf("store1 lost %s of an old photo after restart: %v", size, err)
		}
	}
	if err := e.onStore(e.stores[0], toDelete, "full"); err == nil {
		t.Fatal("deleted photo is still on store1 after the repair pass")
	}
	if reps, _ := e.dir.PendingRepairs(context.Background(), 10); len(reps) != 0 {
		t.Fatalf("repairs left: %+v", reps)
	}
}

func TestCacheDownFallsThroughWithoutErrors(t *testing.T) {
	e := newEnv(t)
	ids := []string{e.upload(20), e.upload(21)}
	for _, id := range ids {
		e.get(id, "full") // warm
	}
	e.photoR.Close() // cache1 killed

	for _, id := range ids {
		start := time.Now()
		if st, _, _ := e.get(id, "full"); st != 200 {
			t.Fatalf("read with cache1 down: %d", st)
		}
		if time.Since(start) > time.Second {
			t.Fatalf("read took %s: cache timeouts must be short", time.Since(start))
		}
	}
	if e.reg.CacheErrors.Load() == 0 {
		t.Fatal("cache errors should be counted")
	}
	newID := e.upload(22)
	if st := e.del(newID); st != 204 {
		t.Fatalf("delete with cache1 down: %d", st)
	}
	if st, _, _ := e.get(newID, "full"); st != 404 {
		t.Fatalf("deleted photo after delete with cache down: %d", st)
	}
}

func TestDirectoryDown(t *testing.T) {
	e := newEnv(t)
	id, cold := e.upload(30), e.upload(31)
	e.get(id, "full") // warm only the first

	e.dir.Down = true
	if st, _, _ := e.get(id, "full"); st != 200 {
		t.Fatalf("cached photo with the directory down: %d", st)
	}
	e.photoR.FlushAll()
	e.metaR.FlushAll()
	if st, _, _ := e.get(cold, "full"); st != 503 {
		t.Fatalf("uncached photo with the directory down: %d, want 503", st)
	}
	if e.status("/healthz") != 503 {
		t.Fatal("/healthz must be 503 without the directory")
	}
	e.dir.Down = false
	if st, _, _ := e.get(cold, "full"); st != 200 {
		t.Fatalf("after the directory is back: %d", st)
	}
	if e.status("/healthz") != 200 {
		t.Fatal("/healthz should recover")
	}
}

func TestHealthzNeedsAStore(t *testing.T) {
	e := newEnv(t)
	e.stores[0].kill()
	if e.status("/healthz") != 200 {
		t.Fatal("one store is enough")
	}
	e.stores[1].kill()
	if e.status("/healthz") != 503 {
		t.Fatal("no store must give 503")
	}
	e.stores[0] = e.stores[0].restart()
	time.Sleep(350 * time.Millisecond)
	if e.status("/healthz") != 200 {
		t.Fatal("healthz must recover when a store returns")
	}
}

func TestStaleDirectoryCacheDoesNotTurn404Into503(t *testing.T) {
	e := newEnv(t)
	id := e.upload(40)
	n, _ := strconv.ParseUint(id, 10, 64)
	p, _ := e.dir.GetPhoto(context.Background(), n)
	e.get(id, "full")
	if st := e.del(id); st != 204 {
		t.Fatal("delete")
	}
	// a slow reader puts the pre-delete directory row back into dir_cache
	if err := e.meta.SetPhoto(context.Background(), directory.Photo{ID: p.ID, VolumeID: p.VolumeID, Cookie: p.Cookie}); err != nil {
		t.Fatal(err)
	}
	if st, _, _ := e.get(id, "full"); st != 404 {
		t.Fatalf("stale dir_cache row: got %d, want 404", st)
	}
}

func TestConcurrentColdReadsAllCorrect(t *testing.T) {
	e := newEnv(t)
	id := e.upload(50)
	_, want, _ := e.get(id, "full")
	e.photoR.FlushAll()
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if st, b, _ := e.get(id, "full"); st != 200 || !bytes.Equal(b, want) {
				t.Errorf("concurrent read: %d", st)
			}
		}()
	}
	wg.Wait()
}

func TestMetricsExposeRequiredSeries(t *testing.T) {
	e := newEnv(t)
	id := e.upload(60)
	e.get(id, "full")
	e.get(id, "full")
	resp, _ := http.Get(e.app.URL + "/metrics")
	b, _ := io.ReadAll(resp.Body)
	text := string(b)
	for _, want := range []string{
		"haystack_cache_hits_total 1", "haystack_cache_misses_total 1",
		"haystack_read_latency_seconds_bucket{le=\"+Inf\"} 2", "haystack_read_latency_seconds_count 2",
		"haystack_store_reads_total{store=", "haystack_store_disk_ops_total{store=", "haystack_disk_ops_per_read",
		"haystack_store_up{store=", "haystack_pending_repairs",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics lacks %q\n%s", want, text)
		}
	}
}

func TestAdminCompact(t *testing.T) {
	e := newEnv(t)
	var ids []string
	for i := 0; i < 6; i++ {
		ids = append(ids, e.upload(int64(70+i)))
	}
	for _, id := range ids[:4] {
		e.del(id)
	}
	resp, err := http.Post(e.app.URL+"/admin/compact/1", "", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("compact: %v %v", resp, err)
	}
	for _, id := range ids[4:] {
		if st, _, _ := e.get(id, "full"); st != 200 {
			t.Fatalf("live photo unreadable after compaction: %d", st)
		}
	}
	if resp, _ := http.Post(e.app.URL+"/admin/compact/99", "", nil); resp.StatusCode != 404 {
		t.Fatalf("unknown volume: %d", resp.StatusCode)
	}
}
