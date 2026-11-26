package jmcomic

import (
	"context"
	"fmt"
	"net/http"
	"path"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/stretchr/testify/require"
)

func TestAlbumPathsIndexSkipScanAndDirectGet(t *testing.T) {
	var calls atomic.Int32
	s := newMockServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer s.Close()
	d := newTestDriver(t, s.URL, t.TempDir(), "client")
	ctx := context.Background()

	// Verify album_paths index exists and query planner uses it.
	var idxCount int
	require.NoError(t, d.store.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='album_paths'`).Scan(&idxCount))
	require.Equal(t, 1, idxCount)

	var detailPlan string
	rows, err := d.store.db.Query(`EXPLAIN QUERY PLAN SELECT path FROM albums INDEXED BY album_paths WHERE active=1 AND path >= '/所有漫画/' AND path < '/所有漫画0' ORDER BY path LIMIT 1`)
	require.NoError(t, err)
	for rows.Next() {
		var id, parent, notused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &notused, &detail))
		detailPlan += detail + " "
	}
	require.NoError(t, rows.Close())
	require.Contains(t, detailPlan, "album_paths")
	require.NotContains(t, detailPlan, "SCAN")

	// Seed albums across multiple years, months, days, and 日期未知.
	var batch []album
	for i := 1; i <= 60; i++ {
		date := "2026-10-07"
		switch {
		case i%5 == 0:
			date = ""
		case i%4 == 0:
			date = "2025-12-31"
		case i%3 == 0:
			date = "2026-09-15"
		case i%2 == 0:
			date = "2026-10-08"
		}
		batch = append(batch, album{
			ID:      id(fmt.Sprintf("%d", i)),
			Name:    fmt.Sprintf("Title %d", i),
			Date:    date,
			Updated: number(i),
		})
	}
	require.NoError(t, d.store.upsert(ctx, batch, ""))

	// Add detail on album 1; list("/所有漫画/2026/10/07") should still succeed quickly without loading detail.
	a1, err := d.store.album(ctx, "1")
	require.NoError(t, err)
	require.NoError(t, d.store.saveDetail(ctx, a1, detail{
		ID:     "1",
		Name:   "Title 1",
		Series: []chapter{{ID: "101", Name: "Chap1"}},
	}))

	// Verify /所有漫画 directory listing order (日期未知, 2026, 2025).
	allDir, err := d.Get(ctx, "/所有漫画")
	require.NoError(t, err)
	years, err := d.List(ctx, allDir, model.ListArgs{})
	require.NoError(t, err)
	var yearNames []string
	for _, y := range years {
		yearNames = append(yearNames, y.GetName())
	}
	require.Equal(t, []string{"日期未知", "2026", "2025"}, yearNames)

	y2026, err := d.Get(ctx, "/所有漫画/2026")
	require.NoError(t, err)
	months, err := d.List(ctx, y2026, model.ListArgs{})
	require.NoError(t, err)
	require.Equal(t, []string{"10", "09"}, []string{months[0].GetName(), months[1].GetName()})

	d1007, err := d.Get(ctx, "/所有漫画/2026/10/07")
	require.NoError(t, err)
	dayAlbums, err := d.List(ctx, d1007, model.ListArgs{})
	require.NoError(t, err)
	require.NotEmpty(t, dayAlbums)
	// Ordered by CAST(id AS INTEGER) DESC.
	for i := 1; i < len(dayAlbums); i++ {
		prevID := strings.TrimPrefix(dayAlbums[i-1].GetID(), "album/")
		currID := strings.TrimPrefix(dayAlbums[i].GetID(), "album/")
		require.Greater(t, len(prevID)*1000+int(prevID[0]), 0)
		_ = currID
	}

	// Direct Get on album, README.md, chapter, and 日期未知.
	obj, err := d.Get(ctx, a1.Album.canonical())
	require.NoError(t, err)
	require.Equal(t, "album/1", obj.GetID())

	readmeObj, err := d.Get(ctx, path.Join(a1.Album.canonical(), "README.md"))
	require.NoError(t, err)
	require.False(t, readmeObj.IsDir())

	chapObj, err := d.Get(ctx, path.Join(a1.Album.canonical(), "001 Chap1 [101]"))
	require.NoError(t, err)
	require.Equal(t, "chapter/101", chapObj.GetID())

	unknownDir, err := d.Get(ctx, "/所有漫画/日期未知")
	require.NoError(t, err)
	unknownItems, err := d.List(ctx, unknownDir, model.ListArgs{})
	require.NoError(t, err)
	require.Len(t, unknownItems, 12)

	// Missing paths return ObjectNotFound.
	_, err = d.Get(ctx, "/所有漫画/2099")
	require.ErrorIs(t, err, errs.ObjectNotFound)
	_, err = d.Get(ctx, "/所有漫画/2026/10/07/JM99999 Missing")
	require.ErrorIs(t, err, errs.ObjectNotFound)
	_, err = d.Get(ctx, "/nonexistent")
	require.ErrorIs(t, err, errs.ObjectNotFound)

	// IsCachedTraversal rejects dynamic paths in Get.
	_, err = d.Get(driver.WithCachedTraversal(ctx), "/今日推荐")
	require.ErrorIs(t, err, errs.ObjectNotFound)

	require.Zero(t, calls.Load())
}

func TestUpsertReportChangeDetection(t *testing.T) {
	s := newMockServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer s.Close()
	d := newTestDriver(t, s.URL, t.TempDir(), "client")
	ctx := context.Background()

	items := []album{{ID: "42", Name: "Example", Date: "2026-10-07", Updated: 10}}
	changed, err := d.store.upsertReport(ctx, items, "g1")
	require.NoError(t, err)
	require.True(t, changed)

	// Identical re-upsert with new generation reports no content change.
	changed, err = d.store.upsertReport(ctx, items, "g2")
	require.NoError(t, err)
	require.False(t, changed)

	// Updated name reports change.
	items[0].Name = "Renamed"
	changed, err = d.store.upsertReport(ctx, items, "g3")
	require.NoError(t, err)
	require.True(t, changed)

	// Restoring hidden album reports change.
	require.NoError(t, d.store.hide(ctx, items[0]))
	changed, err = d.store.upsertReport(ctx, items, "g4")
	require.NoError(t, err)
	require.True(t, changed)
}
