package jmcomic

import (
	"context"
	"net/http"
	"path"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/stretchr/testify/require"
)

func TestResolveSEOCanonicalRedirectsNotFoundAndNoUpstream(t *testing.T) {
	var calls atomic.Int32
	s := newMockServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer s.Close()
	d := newTestDriver(t, s.URL, t.TempDir(), "server")
	ctx := context.Background()

	a := seedAlbum(t, d, "42", "Example", "2026-10-07", 100)
	a.Album.Author = "Alice"
	a.Album.Image = "https://cdn.example/42.jpg"
	require.NoError(t, d.store.upsert(ctx, []album{a.Album}, ""))
	a, _ = d.store.album(ctx, "42")
	require.NoError(t, d.store.saveDetail(ctx, a, detail{
		ID:          "42",
		Name:        "Example",
		Description: "Some description",
		Authors:     []string{"Alice"},
		Tags:        []string{"DetailTag"},
		Series:      []chapter{{ID: "42", Name: "Chapter"}},
	}))
	require.NoError(t, d.store.saveTree(ctx, a.Album, chapterTree{
		ID:      "42",
		AlbumID: "42",
		Pages:   []page{{Name: "0001.png"}},
	}))

	u := seedAlbum(t, d, "43", "NoDate", "", 100)
	hidden := seedAlbum(t, d, "99", "Hidden", "2026-10-07", 100)

	require.NoError(t, d.store.saveFeed(ctx, "/今日推荐", []album{u.Album}, 1))
	require.NoError(t, d.store.saveFeed(ctx, "/推荐/Group", []album{a.Album, hidden.Album}, 1))
	require.NoError(t, d.store.hide(ctx, hidden.Album))
	require.NoError(t, d.store.saveTagCatalog(ctx, []string{"KnownTag"}))

	// Root & canonical date paths.
	meta, err := d.ResolveSEO(ctx, "/")
	require.NoError(t, err)
	require.Equal(t, driver.SEOMeta{CanonicalRelPath: "/"}, meta)

	meta, err = d.ResolveSEO(ctx, "/所有漫画")
	require.NoError(t, err)
	require.Equal(t, driver.SEOMeta{CanonicalRelPath: "/所有漫画", Title: "所有漫画"}, meta)

	for _, dp := range []string{"/所有漫画/2026", "/所有漫画/2026/10", "/所有漫画/2026/10/07", "/所有漫画/日期未知"} {
		meta, err = d.ResolveSEO(ctx, dp)
		require.NoError(t, err)
		require.False(t, meta.NotFound, dp)
		require.Equal(t, dp, meta.CanonicalRelPath)
	}

	for _, missing := range []string{"/所有漫画/2099", "/所有漫画/2026/12/31", "/所有漫画/invalid", "/unknown"} {
		meta, err = d.ResolveSEO(ctx, missing)
		require.NoError(t, err)
		require.True(t, meta.NotFound, missing)
	}

	// Canonical album, chapter, page.
	meta, err = d.ResolveSEO(ctx, a.Album.canonical())
	require.NoError(t, err)
	require.Equal(t, a.Album.canonical(), meta.CanonicalRelPath)
	require.False(t, meta.NoIndex)
	require.Equal(t, a.Album.name(), meta.Title)
	require.Contains(t, meta.Description, "JM42")
	require.Contains(t, meta.Description, "Alice")
	require.Equal(t, "https://cdn.example/42.jpg", meta.Image)

	chapPath := path.Join(a.Album.canonical(), "001 Chapter [42]")
	meta, err = d.ResolveSEO(ctx, path.Join(chapPath, "0001.png"))
	require.NoError(t, err)
	require.Equal(t, path.Join(chapPath, "0001.png"), meta.CanonicalRelPath)

	// Renamed or re-dated album redirects 301 to canonical.
	meta, err = d.ResolveSEO(ctx, "/所有漫画/2025/01/01/JM42 OldTitle")
	require.NoError(t, err)
	require.Equal(t, a.Album.canonical(), meta.RedirectRelPath)

	meta, err = d.ResolveSEO(ctx, "/所有漫画/日期未知/JM42 OldTitle")
	require.NoError(t, err)
	require.Equal(t, a.Album.canonical(), meta.RedirectRelPath)

	// Hidden album is 404.
	meta, err = d.ResolveSEO(ctx, hidden.Album.canonical())
	require.NoError(t, err)
	require.True(t, meta.NotFound)

	// Dynamic roots, feeds, tags.
	for _, validDyn := range []string{"/今日推荐", "/推荐/Group", "/标签/KnownTag", "/标签/DetailTag"} {
		meta, err = d.ResolveSEO(ctx, validDyn)
		require.NoError(t, err)
		require.True(t, meta.NoIndex, validDyn)
		require.False(t, meta.NotFound, validDyn)
	}
	for _, missingDyn := range []string{"/推荐/Missing", "/标签/Missing"} {
		meta, err = d.ResolveSEO(ctx, missingDyn)
		require.NoError(t, err)
		require.True(t, meta.NotFound, missingDyn)
	}

	// Album in feed/tag -> NoIndex + CanonicalRelPath.
	for _, alias := range []string{
		path.Join("/推荐/Group", a.Album.name()),
		path.Join("/标签/DetailTag", a.Album.name()),
	} {
		meta, err = d.ResolveSEO(ctx, alias)
		require.NoError(t, err)
		require.True(t, meta.NoIndex)
		require.Equal(t, a.Album.canonical(), meta.CanonicalRelPath)
	}

	// Rotated out of /今日推荐 or renamed under /推荐/Group -> 301 redirect.
	meta, err = d.ResolveSEO(ctx, path.Join("/今日推荐", a.Album.name()))
	require.NoError(t, err)
	require.Equal(t, a.Album.canonical(), meta.RedirectRelPath)

	meta, err = d.ResolveSEO(ctx, "/推荐/Group/JM42 OldName")
	require.NoError(t, err)
	require.Equal(t, a.Album.canonical(), meta.RedirectRelPath)

	// Hidden album under feed -> 404.
	meta, err = d.ResolveSEO(ctx, path.Join("/推荐/Group", hidden.Album.name()))
	require.NoError(t, err)
	require.True(t, meta.NotFound)

	require.Zero(t, calls.Load())
}

func TestCrawlerTraversalNeverHitsUpstream(t *testing.T) {
	var calls atomic.Int32
	s := newMockServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer s.Close()
	d := newTestDriver(t, s.URL, t.TempDir(), "server")
	ctx := driver.WithCrawlerTraversal(context.Background())

	a := seedAlbum(t, d, "42", "NoDetail", "2026-10-07", 1)
	b := seedAlbum(t, d, "43", "WithDetail", "2026-10-07", 2)
	require.NoError(t, d.store.saveDetail(ctx, b, detail{
		ID:     "43",
		Name:   "WithDetail",
		Tags:   []string{"Sample"},
		Series: []chapter{{ID: "430", Name: "UncachedTree"}},
	}))
	require.NoError(t, d.store.saveTagCatalog(ctx, []string{"Sample"}))

	// Root returns all 7 root folders.
	rootObjs, err := d.List(ctx, folder("/"), model.ListArgs{})
	require.NoError(t, err)
	require.Len(t, rootObjs, len(rootNames))

	// /标签 and /标签/Sample read local SQLite without upstream calls.
	tagsDir, err := d.Get(ctx, "/标签")
	require.NoError(t, err)
	tagItems, err := d.List(ctx, tagsDir, model.ListArgs{})
	require.NoError(t, err)
	require.Len(t, tagItems, 1)

	sampleTag, err := d.Get(ctx, "/标签/Sample")
	require.NoError(t, err)
	sampleAlbums, err := d.List(ctx, sampleTag, model.ListArgs{})
	require.NoError(t, err)
	require.Len(t, sampleAlbums, 1)

	// Album without detail returns README.md without /album call.
	albA, err := d.Get(ctx, a.Album.canonical())
	require.NoError(t, err)
	childrenA, err := d.List(ctx, albA, model.ListArgs{})
	require.NoError(t, err)
	require.Len(t, childrenA, 1)
	require.Equal(t, "README.md", childrenA[0].GetName())

	// Reader on album without detail returns Unavailable=true and CanonicalPath without /album or /setting.
	manifestA, err := d.Other(ctx, model.OtherArgs{Obj: albA, Method: "jm_reader", Data: map[string]any{"refresh": true}})
	require.NoError(t, err)
	mA := manifestA.(*driver.JMReaderManifest)
	require.True(t, mA.Unavailable)
	require.Equal(t, a.Album.canonical(), mA.CanonicalPath)

	// Reader on chapter without cached tree returns empty pages without /chapter_view_template.
	chB, err := d.Get(ctx, path.Join(b.Album.canonical(), "001 UncachedTree [430]"))
	require.NoError(t, err)
	manifestB, err := d.Other(ctx, model.OtherArgs{Obj: chB, Method: "jm_reader", Data: map[string]any{"refresh": true}})
	require.NoError(t, err)
	mB := manifestB.(*driver.JMReaderManifest)
	require.Empty(t, mB.Pages)
	require.Equal(t, b.Album.canonical(), mB.CanonicalPath)

	require.Zero(t, calls.Load())
}
