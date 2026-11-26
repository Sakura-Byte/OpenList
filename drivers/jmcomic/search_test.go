package jmcomic

import (
	"context"
	"net/http"
	"path"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/stretchr/testify/require"
)

func TestSearchCachedCanonicalAliasesModesAndNoUpstream(t *testing.T) {
	var calls atomic.Int32
	s := newMockServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer s.Close()
	d := newTestDriver(t, s.URL, t.TempDir(), "client")
	ctx := context.Background()
	a := seedAlbum(t, d, "42", "Example", "2026-10-07", 1)
	seedAlbum(t, d, "43", "Other", "2026-10-07", 1)
	require.NoError(t, d.store.saveFeed(ctx, "/推荐/Group", []album{a.Album}, 1))
	require.NoError(t, d.store.saveFeed(ctx, "/标签/Tag", []album{a.Album}, 1))
	require.NoError(t, d.store.saveDetail(ctx, a, detail{ID: "42", Series: []chapter{{ID: "42", Name: "Chapter"}}}))
	require.NoError(t, d.store.saveTree(ctx, a.Album, chapterTree{ID: "42", AlbumID: "42", Pages: []page{{Name: "0001.png", URL: "https://example.test/1.jpg"}}}))
	query := func(parent, keyword string) []model.SearchNode {
		var nodes []model.SearchNode
		require.NoError(t, d.SearchCached(ctx, model.SearchReq{Parent: parent, Keywords: keyword}, func(n model.SearchNode) error { nodes = append(nodes, n); return nil }))
		return nodes
	}
	for _, parent := range []string{"/", "/推荐", "/推荐/Group", "/标签/Tag"} {
		nodes := query(parent, "JM42")
		if parent != "/" {
			feed := parent
			if feed == "/推荐" {
				feed = "/推荐/Group"
			}
			expectedAccess := path.Join(feed, a.Album.name())
			require.Equal(t, expectedAccess, nodes[0].AccessPath)
			require.Equal(t, []string{expectedAccess}, nodes[0].AccessPaths)
			nodes[0].AccessPath = ""
			nodes[0].AccessPaths = nil
		}
		require.Equal(t, []model.SearchNode{{Parent: a.Album.datePath(), Name: a.Album.name(), IsDir: true}}, nodes)
	}
	require.Empty(t, query("/推荐/Group", "Other"))
	cp := path.Join(a.Album.canonical(), "001 Chapter [42]")
	require.Len(t, query(path.Join("/推荐/Group", a.Album.name()), "Chapter"), 1)
	require.Empty(t, query("/", "0001"))
	d.Mode = "server"
	require.Equal(t, []model.SearchNode{{Parent: cp, Name: "0001.png"}}, query("/", "0001"))
	require.NoError(t, d.store.hide(ctx, a.Album))
	require.Empty(t, query("/", "JM42"))
	require.NoError(t, d.store.upsert(ctx, []album{a.Album}, ""))
	require.Len(t, query("/", "0001"), 1)
	require.NoError(t, d.Drop(ctx))
	require.NoError(t, d.Init(ctx))
	require.Len(t, query(cp, "0001"), 1)
	var count int
	require.NoError(t, d.store.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name='index_jobs'`).Scan(&count))
	require.Zero(t, count)
	require.Zero(t, calls.Load())
}

func TestSearchCachedDirectoriesMultiAliasAndBatchPrefilter(t *testing.T) {
	var calls atomic.Int32
	s := newMockServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer s.Close()
	d := newTestDriver(t, s.URL, t.TempDir(), "server")
	ctx := context.Background()

	a := seedAlbum(t, d, "42", "Alpha & Beta", "2026-10-07", 1)
	b := seedAlbum(t, d, "43", "Gamma", "2026-10-07", 1)
	require.NoError(t, d.store.saveFeed(ctx, "/推荐/GroupOne", []album{a.Album}, 1))
	require.NoError(t, d.store.saveFeed(ctx, "/推荐/GroupTwo", []album{a.Album}, 1))
	require.NoError(t, d.store.saveFeed(ctx, "/今日推荐", []album{b.Album}, 1))
	require.NoError(t, d.store.saveDetail(ctx, a, detail{
		ID:     "42",
		Tags:   []string{"TagOne", "TagTwo"},
		Series: []chapter{{ID: "101", Name: "Chap <1>"}},
	}))
	require.NoError(t, d.store.saveDetail(ctx, b, detail{
		ID:     "43",
		Tags:   []string{"TagTwo"},
		Series: []chapter{{ID: "102", Name: "OtherChap"}},
	}))
	require.NoError(t, d.store.saveTree(ctx, a.Album, chapterTree{ID: "101", AlbumID: "42", Pages: []page{{Name: "0001.png"}, {Name: "0002.png"}}}))
	require.NoError(t, d.store.saveTree(ctx, b.Album, chapterTree{ID: "102", AlbumID: "43", Pages: []page{{Name: "0009.png"}}}))

	query := func(parent, keyword string, scope int) []model.SearchNode {
		var nodes []model.SearchNode
		require.NoError(t, d.SearchCached(ctx, model.SearchReq{Parent: parent, Keywords: keyword, Scope: scope}, func(n model.SearchNode) error {
			nodes = append(nodes, n)
			return nil
		}))
		return nodes
	}

	// Root, feed group, and tag directory nodes should be emitted without duplicates.
	roots := query("/", "所有漫画", 1)
	require.Equal(t, []model.SearchNode{{Parent: "/", Name: "所有漫画", IsDir: true}}, roots)

	feedDirs := query("/推荐", "Group", 1)
	require.Equal(t, []model.SearchNode{
		{Parent: "/推荐", Name: "GroupOne", IsDir: true},
		{Parent: "/推荐", Name: "GroupTwo", IsDir: true},
	}, feedDirs)

	tagDirs := query("/标签", "Tag", 1)
	require.Len(t, tagDirs, 2)
	for _, n := range tagDirs {
		require.Equal(t, "/标签", n.Parent)
		require.True(t, n.IsDir)
	}

	// Multi-alias AccessPaths under /标签 and /推荐.
	tagMatches := query("/标签", "JM42", 1)
	require.Len(t, tagMatches, 1)
	require.Equal(t, path.Join(tagPath("TagOne"), a.Album.name()), tagMatches[0].AccessPath)
	require.Equal(t, []string{
		path.Join(tagPath("TagOne"), a.Album.name()),
		path.Join(tagPath("TagTwo"), a.Album.name()),
	}, tagMatches[0].AccessPaths)

	recMatches := query("/推荐", "JM42", 1)
	require.Len(t, recMatches, 1)
	require.Equal(t, []string{
		path.Join("/推荐/GroupOne", a.Album.name()),
		path.Join("/推荐/GroupTwo", a.Album.name()),
	}, recMatches[0].AccessPaths)

	// JSON-escaped characters (<, &) and batch chapter tree filtering in server mode.
	chapMatches := query("/", "<1>", 1)
	require.Len(t, chapMatches, 1)
	require.Equal(t, "001 Chap <1> [101]", chapMatches[0].Name)

	pageMatches := query("/", "0001.png", 2)
	require.Len(t, pageMatches, 1)
	require.Equal(t, path.Join(a.Album.canonical(), "001 Chap <1> [101]"), pageMatches[0].Parent)
	require.Equal(t, "0001.png", pageMatches[0].Name)

	// Synthetic chapter index token (001) still matches chapters.
	idxMatches := query("/", "001", 1)
	require.Len(t, idxMatches, 2) // 001 Chap <1> [101] and 001 OtherChap [102]
	require.Zero(t, calls.Load())
}
