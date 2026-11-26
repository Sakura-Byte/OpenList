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
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/stretchr/testify/require"
)

func TestListRAndUpdateSiteCanonicalOnlyAndBatching(t *testing.T) {
	var calls atomic.Int32
	s := newMockServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer s.Close()
	d := newTestDriver(t, s.URL, t.TempDir(), "server")
	ctx := context.Background()

	// Seed 125 albums across multiple dates + 日期未知 to span multiple keyset batches.
	var batch []album
	for i := 1; i <= 125; i++ {
		date := "2026-10-07"
		if i%3 == 0 {
			date = "2026-10-08"
		} else if i%7 == 0 {
			date = ""
		}
		batch = append(batch, album{
			ID:      id(fmt.Sprintf("%d", i)),
			Name:    fmt.Sprintf("Work %d", i),
			Date:    date,
			Updated: number(1000 + i),
			Image:   fmt.Sprintf("https://cdn.example/%d.jpg", i),
		})
	}
	require.NoError(t, d.store.upsert(ctx, batch, ""))

	// Hide album 125; add feeds and tags that must NEVER appear in ListR / UpdateSite.
	hidden := batch[len(batch)-1]
	require.NoError(t, d.store.hide(ctx, hidden))
	require.NoError(t, d.store.saveFeed(ctx, "/今日推荐", batch[:5], 1))
	require.NoError(t, d.store.saveFeed(ctx, "/推荐/Hot", batch[:5], 1))
	require.NoError(t, d.store.saveFeed(ctx, "/标签/Sample", batch[:5], 1))

	a1, err := d.store.album(ctx, "1")
	require.NoError(t, err)
	require.NoError(t, d.store.saveDetail(ctx, a1, detail{
		ID:     "1",
		Name:   "Work 1",
		Series: []chapter{{ID: "1001", Name: "Ch1"}, {ID: "1002", Name: "UncachedCh"}},
	}))
	require.NoError(t, d.store.saveTree(ctx, a1.Album, chapterTree{
		ID:      "1001",
		AlbumID: "1",
		Pages:   []page{{Name: "0001.png", URL: "https://cdn.example/p1.png"}},
	}))

	// Full ListR from "/".
	seen := map[string]bool{}
	var paths []string
	err = d.ListR(ctx, folder("/"), model.ListArgs{}, -1, func(parent string, entries []model.Obj) error {
		for _, e := range entries {
			p := e.GetPath()
			if p == "" {
				p = path.Join(parent, e.GetName())
			}
			require.False(t, seen[p], "duplicate path %s", p)
			seen[p] = true
			paths = append(paths, p)
		}
		return nil
	})
	require.NoError(t, err)
	require.True(t, seen["/所有漫画"])
	require.True(t, seen["/所有漫画/2026"])
	require.True(t, seen["/所有漫画/2026/10/07"])
	require.True(t, seen["/所有漫画/2026/10/08"])
	require.True(t, seen["/所有漫画/日期未知"])
	require.True(t, seen[path.Join(a1.Album.canonical(), "cover.jpg")])
	require.True(t, seen[path.Join(a1.Album.canonical(), "001 Ch1 [1001]/0001.png")])
	require.True(t, seen[path.Join(a1.Album.canonical(), "002 UncachedCh [1002]/README.md")])
	require.False(t, seen[hidden.canonical()])
	for _, p := range paths {
		require.True(t, p == "/所有漫画" || strings.HasPrefix(p, "/所有漫画/"), "unexpected non-canonical path %s", p)
	}

	// Dynamic path ListR returns nothing.
	var dynCount int
	require.NoError(t, d.ListR(ctx, folder("/推荐"), model.ListArgs{}, -1, func(_ string, entries []model.Obj) error {
		dynCount += len(entries)
		return nil
	}))
	require.Zero(t, dynCount)

	// maxDepth = 1 from "/" only emits "/所有漫画".
	var d1 []string
	require.NoError(t, d.ListR(ctx, folder("/"), model.ListArgs{}, 1, func(_ string, entries []model.Obj) error {
		for _, e := range entries {
			d1 = append(d1, e.GetPath())
		}
		return nil
	}))
	require.Equal(t, []string{"/所有漫画"}, d1)

	// Subtree ListR from an album path in client mode omits cover.jpg and pages.
	d.Mode = "client"
	var clientAlbum []string
	require.NoError(t, d.ListR(ctx, folder(a1.Album.canonical()), model.ListArgs{}, -1, func(_ string, entries []model.Obj) error {
		for _, e := range entries {
			clientAlbum = append(clientAlbum, e.GetPath())
		}
		return nil
	}))
	require.NotContains(t, clientAlbum, path.Join(a1.Album.canonical(), "cover.jpg"))
	require.NotContains(t, clientAlbum, path.Join(a1.Album.canonical(), "001 Ch1 [1001]/0001.png"))
	require.Contains(t, clientAlbum, path.Join(a1.Album.canonical(), "001 Ch1 [1001]/README.md"))

	// ListRForUpdateSite emits chunks with Thumb and canonical paths.
	d.Mode = "server"
	var usEntries []driver.UpdateSiteEntry
	err = d.ListRForUpdateSite(ctx, folder("/"), model.ListArgs{}, -1, func(chunk driver.UpdateSiteChunk) error {
		usEntries = append(usEntries, chunk.Entries...)
		return nil
	})
	require.NoError(t, err)
	usByPath := map[string]driver.UpdateSiteEntry{}
	for _, e := range usEntries {
		usByPath[e.VisiblePath] = e
		require.True(t, e.VisiblePath == "/所有漫画" || strings.HasPrefix(e.VisiblePath, "/所有漫画/"))
	}
	require.Equal(t, "https://cdn.example/1.jpg", usByPath[a1.Album.canonical()].Thumb)
	require.True(t, usByPath[path.Join(a1.Album.canonical(), "001 Ch1 [1001]/0001.png")].VisiblePath != "")

	// Context cancellation stops cleanly.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, d.ListR(cancelCtx, folder("/"), model.ListArgs{}, -1, func(string, []model.Obj) error { return nil }), context.Canceled)

	require.Zero(t, calls.Load())
}
