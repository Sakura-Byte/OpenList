package asmrone

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/updatesite"
	"github.com/stretchr/testify/require"
)

func TestUninitializedManagementReturnsErrors(t *testing.T) {
	d := &ASMRONE{}
	_, err := d.ASMRONEStatus(context.Background())
	require.Error(t, err)
	require.Error(t, d.ASMRONEAction(context.Background(), "pause", ""))
}

func TestRateConfigurationMatchesFrontendFloatType(t *testing.T) {
	info := op.GetDriverInfoMap()["ASMR.ONE"]
	for _, item := range info.Additional {
		if item.Name == "requests_per_second" {
			require.Equal(t, "float", item.Type)
			require.Equal(t, "1", item.Default)
			return
		}
	}
	t.Fatal("missing rate configuration")
}

func TestDirectoryCollisionsPreserveOriginalMetadata(t *testing.T) {
	d := newTestDriver(t, "http://127.0.0.1:1", t.TempDir())
	works := []work{{ID: 1, SourceID: "RJ1", Title: "Same", Created: "2026-10-07"}, {ID: 3, SourceID: "RJ1", Title: "Same [2]", Created: "2026-10-07"}, {ID: 2, SourceID: "RJ1", Title: "Same", Created: "2026-10-07"}}
	_, err := d.store.upsertPage(context.Background(), works, "")
	require.NoError(t, err)
	list, err := d.store.works(context.Background())
	require.NoError(t, err)
	require.Len(t, list, 3)
	names := map[string]bool{}
	for _, w := range list {
		require.False(t, names[w.name()])
		names[w.name()] = true
	}
	w, err := d.store.byID(context.Background(), 2)
	require.NoError(t, err)
	require.Equal(t, "Same", w.Title)
	require.Equal(t, "RJ1 Same [2] (2)", w.name())
	_, err = d.store.upsertPage(context.Background(), works, "")
	require.NoError(t, err)
	latest, err := d.store.byID(context.Background(), 2)
	require.NoError(t, err)
	require.Equal(t, w.name(), latest.name())
}

func TestRenameCycleSearchUsesFinalCache(t *testing.T) {
	d := newTestDriver(t, "http://127.0.0.1:1", t.TempDir())
	ctx := context.Background()
	w := seedWork(t, d, 1, "A")
	for _, title := range []string{"B", "A", "B"} {
		w.Title = title
		_, err := d.store.upsertPage(ctx, []work{w.work}, "")
		require.NoError(t, err)
	}
	var nodes []model.SearchNode
	require.NoError(t, d.SearchCached(ctx, model.SearchReq{Parent: "/", Scope: 1, Keywords: "RJ000001"}, func(n model.SearchNode) error { nodes = append(nodes, n); return nil }))
	require.Equal(t, []model.SearchNode{{Parent: "/RJ000000~RJ009999", Name: "RJ000001 B", IsDir: true}}, nodes)
}

func TestManualRefreshPreemptsCatalogPages(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var mu sync.Mutex
	var order []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/tracks/1" {
			mu.Lock()
			order = append(order, "tracks")
			mu.Unlock()
			io.WriteString(w, `[]`)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		mu.Lock()
		order = append(order, fmt.Sprintf("catalog%d", page))
		mu.Unlock()
		if page == 1 {
			once.Do(func() { close(started) })
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		response := catalogPage{Works: []work{}}
		response.Pagination.CurrentPage = page
		response.Pagination.PageSize = 100
		response.Pagination.TotalCount = 200
		for i := (page-1)*100 + 1; i <= page*100; i++ {
			response.Works = append(response.Works, work{ID: number(i), SourceID: fmt.Sprintf("RJ%06d", i), Title: fmt.Sprintf("Work%d", i), Created: "2026-10-07"})
		}
		json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()
	d := newTestDriver(t, server.URL, t.TempDir())
	seedWork(t, d, 1, "Work1")
	done := make(chan error, 1)
	go func() { done <- d.syncCatalog(d.ctx, true) }()
	<-started
	require.NoError(t, d.ASMRONEAction(context.Background(), "refresh", "1"))
	require.Eventually(t, func() bool {
		d.scheduler.mu.Lock()
		defer d.scheduler.mu.Unlock()
		for _, job := range d.scheduler.jobs {
			if job.high {
				return true
			}
		}
		return false
	}, 2*time.Second, time.Millisecond)
	close(release)
	require.NoError(t, <-done)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"catalog1", "tracks", "catalog2"}, order)
}

func TestRunningCatalogIntentSurvivesDropAndRestart(t *testing.T) {
	started := make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			<-r.Context().Done()
			return
		}
		io.WriteString(w, `{"works":[],"pagination":{"currentPage":1,"pageSize":100,"totalCount":0}}`)
	}))
	defer server.Close()
	d := newTestDriver(t, server.URL, t.TempDir())
	d.mu.Lock()
	d.state.FullCompleted = true
	d.state.LastSync = time.Now().Unix()
	d.state.LastFullSync = d.state.LastSync
	require.NoError(t, d.store.saveState(d.ctx, d.state))
	d.mu.Unlock()
	require.NoError(t, d.ASMRONEAction(context.Background(), "full", ""))
	require.NoError(t, d.ASMRONEAction(context.Background(), "resume", ""))
	<-started
	require.NoError(t, d.Drop(context.Background()))
	store, err := openStore(d.store.filename)
	require.NoError(t, err)
	state, err := store.loadState(context.Background())
	require.NoError(t, err)
	require.Equal(t, "full", state.Requested)
	require.NoError(t, store.db.Close())
	require.NoError(t, d.Init(context.Background()))
	require.Eventually(t, func() bool { d.mu.Lock(); defer d.mu.Unlock(); return d.state.Requested == "" && d.state.FullCompleted }, 3*time.Second, 10*time.Millisecond)
	require.GreaterOrEqual(t, calls.Load(), int32(2))
}

func TestCachedUpdateSiteScanDoesNotFetchTracks(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); io.WriteString(w, `[]`) }))
	defer server.Close()
	d := newTestDriver(t, server.URL, t.TempDir())
	seedWork(t, d, 3, "Uncached")
	err := op.WalkUpdateSiteStorageChunks(context.Background(), d, "/", -1, model.ListArgs{Refresh: true}, func(chunk driver.UpdateSiteChunk) error { return nil })
	require.NoError(t, err)
	require.Zero(t, calls.Load())
}

type recordedCatalogNotify struct {
	dir    string
	source string
	reason string
}

func TestCoalescedUpdateSiteNotifications(t *testing.T) {
	var mu sync.Mutex
	var events []recordedCatalogNotify
	origNotify := notifyCatalogChanged
	notifyCatalogChanged = func(rawDirPath, source, reason string, recursive bool, requestID string) {
		mu.Lock()
		events = append(events, recordedCatalogNotify{dir: rawDirPath, source: source, reason: reason})
		mu.Unlock()
	}
	t.Cleanup(func() { notifyCatalogChanged = origNotify })

	popEvents := func() []recordedCatalogNotify {
		mu.Lock()
		defer mu.Unlock()
		out := append([]recordedCatalogNotify(nil), events...)
		events = nil
		return out
	}

	var workListMu sync.Mutex
	catalogWorks := []work{
		{ID: 1, SourceID: "RJ000001", Title: "One", Created: "2026-10-06"},
		{ID: 2, SourceID: "RJ000002", Title: "Two", Created: "2026-10-05"},
		{ID: 3, SourceID: "RJ000003", Title: "Three", Created: "2026-10-04"},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings := r.URL.Path; strings == "/api/works" {
			workListMu.Lock()
			items := append([]work(nil), catalogWorks...)
			workListMu.Unlock()
			resp := catalogPage{Works: items}
			resp.Pagination.CurrentPage = 1
			resp.Pagination.PageSize = 100
			resp.Pagination.TotalCount = len(items)
			json.NewEncoder(w).Encode(resp)
			return
		}
		io.WriteString(w, `[]`)
	}))
	defer server.Close()

	d := newTestDriver(t, server.URL, t.TempDir())
	ctx := context.Background()

	// First full catalog sync changes DB -> 1 index notification.
	require.NoError(t, d.syncCatalog(ctx, true))
	require.Equal(t, []recordedCatalogNotify{{
		dir:    "/ASMR_DLSite",
		source: updatesite.SourceIndex,
		reason: updatesite.ReasonRefresh,
	}}, popEvents())

	// Second full sync with zero changes -> 0 notifications.
	require.NoError(t, d.syncCatalog(ctx, true))
	require.Empty(t, popEvents())

	// Full sync removing one work -> finishFull deactivates it -> 1 notification.
	workListMu.Lock()
	catalogWorks = catalogWorks[:2]
	workListMu.Unlock()
	require.NoError(t, d.syncCatalog(ctx, true))
	require.Len(t, popEvents(), 1)

	// Manual refresh emits targeted work-level refresh notification.
	require.NoError(t, d.ASMRONEAction(ctx, "refresh", "1"))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) == 1
	}, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, []recordedCatalogNotify{{
		dir:    "/ASMR_DLSite/RJ000000~RJ009999/RJ000001 One",
		source: updatesite.SourceRefresh,
		reason: updatesite.ReasonRefresh,
	}}, popEvents())

	// Background prefetching of multiple remaining works coalesces into 1 storage-level notification on idle.
	require.NoError(t, d.ASMRONEAction(ctx, "resume", ""))
	require.Eventually(t, func() bool {
		_, cached, pending, _, err := d.store.counts(ctx)
		return err == nil && cached == 2 && pending == 0 && len(popEventsIfIdle(&mu, &events)) == 1
	}, 3*time.Second, 10*time.Millisecond)
}

func popEventsIfIdle(mu *sync.Mutex, events *[]recordedCatalogNotify) []recordedCatalogNotify {
	mu.Lock()
	defer mu.Unlock()
	return append([]recordedCatalogNotify(nil), *events...)
}
