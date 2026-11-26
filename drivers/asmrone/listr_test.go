package asmrone

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/stretchr/testify/require"
)

func TestListRAndUpdateSiteBatchingAndDepth(t *testing.T) {
	var upstreamCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
	}))
	defer server.Close()

	d := newTestDriver(t, server.URL, t.TempDir())
	ctx := context.Background()

	// Seed 105 works (> listRBatchSize=100) across two ranges to exercise keyset batching.
	works := make([]work, 0, 105)
	for i := 1; i <= 105; i++ {
		w := work{
			ID:        number(i),
			SourceID:  fmt.Sprintf("RJ%06d", i),
			Title:     fmt.Sprintf("Work %d", i),
			Created:   "2026-10-07",
			Cover:     fmt.Sprintf("https://media.example/%d/main.jpg", i),
			Thumbnail: fmt.Sprintf("https://media.example/%d/sam.jpg", i),
		}
		if i == 105 {
			w.SourceID = "RJ020105"
		}
		works = append(works, w)
	}
	_, err := d.store.upsertPage(ctx, works, "gen")
	require.NoError(t, err)

	w1, err := d.store.byID(ctx, 1)
	require.NoError(t, err)
	savedAt := time.Now().Add(10 * time.Second).Truncate(time.Second)
	require.NoError(t, d.store.saveTracks(ctx, w1, []track{
		{
			Type:  "folder",
			Title: "Disc 1",
			Children: []track{
				{Type: "audio", Title: "01.mp3", Size: 512, Stream: "https://media.example/1/01.mp3"},
			},
		},
	}, savedAt.Unix()))

	rootObj, err := d.Get(ctx, "/")
	require.NoError(t, err)

	// maxDepth == 0 emits nothing.
	var count int
	require.NoError(t, d.ListR(ctx, rootObj, model.ListArgs{}, 0, func(parent string, entries []model.Obj) error {
		count += len(entries)
		return nil
	}))
	require.Zero(t, count)

	// maxDepth == 1 emits only ranges.
	var depth1 []string
	require.NoError(t, d.ListR(ctx, rootObj, model.ListArgs{}, 1, func(parent string, entries []model.Obj) error {
		for _, e := range entries {
			depth1 = append(depth1, parent+"|"+e.GetPath())
		}
		return nil
	}))
	require.ElementsMatch(t, []string{
		"/|/RJ000000~RJ009999",
		"/|/RJ020000~RJ029999",
	}, depth1)

	// maxDepth == 2 emits ranges and works, no work children.
	var depth2Entries []driver.UpdateSiteEntry
	require.NoError(t, d.ListRForUpdateSite(ctx, rootObj, model.ListArgs{}, 2, func(chunk driver.UpdateSiteChunk) error {
		depth2Entries = append(depth2Entries, chunk.Entries...)
		return nil
	}))
	require.Len(t, depth2Entries, 2+105)
	for _, entry := range depth2Entries {
		require.True(t, entry.IsDir)
	}

	// Full recursive UpdateSite walk via op.WalkUpdateSiteStorageChunks.
	var allEntries []driver.UpdateSiteEntry
	require.NoError(t, op.WalkUpdateSiteStorageChunks(ctx, d, "/", -1, model.ListArgs{}, func(chunk driver.UpdateSiteChunk) error {
		allEntries = append(allEntries, chunk.Entries...)
		return nil
	}))

	byPath := make(map[string]driver.UpdateSiteEntry, len(allEntries))
	for _, e := range allEntries {
		byPath[e.VisiblePath] = e
	}
	require.Contains(t, byPath, "/RJ000000~RJ009999")
	require.Equal(t, savedAt, byPath["/RJ000000~RJ009999"].Modified)

	w1Entry, ok := byPath[w1.path()]
	require.True(t, ok)
	require.Equal(t, "https://media.example/1/main.jpg", w1Entry.Thumb)
	require.Equal(t, savedAt, w1Entry.Modified)

	coverEntry, ok := byPath[w1.path()+"/cover.jpg"]
	require.True(t, ok)
	require.Equal(t, "https://media.example/1/main.jpg", coverEntry.Thumb)
	require.Equal(t, savedAt, coverEntry.Modified)

	trackEntry, ok := byPath[w1.path()+"/Disc 1/01.mp3"]
	require.True(t, ok)
	require.False(t, trackEntry.IsDir)
	require.EqualValues(t, 512, trackEntry.Size)
	require.Equal(t, w1.path()+"/Disc 1", trackEntry.ParentPath)

	// Starting from subfolder inside work respects start dir and maxDepth.
	subObj, err := d.Get(ctx, w1.path()+"/Disc 1")
	require.NoError(t, err)
	var subNames []string
	require.NoError(t, d.ListR(ctx, subObj, model.ListArgs{}, -1, func(parent string, entries []model.Obj) error {
		for _, e := range entries {
			subNames = append(subNames, parent+"/"+e.GetName())
		}
		return nil
	}))
	require.Equal(t, []string{w1.path() + "/Disc 1/01.mp3"}, subNames)

	// Starting from a file returns ErrNotFolder; missing path returns ObjectNotFound.
	readmeObj := &model.Object{Path: w1.path() + "/README.md"}
	require.ErrorIs(t, d.ListR(ctx, readmeObj, model.ListArgs{}, -1, func(string, []model.Obj) error { return nil }), errs.NotFolder)
	missingRange := &model.Object{Path: "/RJ990000~RJ999999"}
	require.ErrorIs(t, d.ListR(ctx, missingRange, model.ListArgs{}, -1, func(string, []model.Obj) error { return nil }), errs.ObjectNotFound)

	// Respects ctx.Done().
	cancelCtx, cancel := context.WithCancel(ctx)
	var seen int
	err = d.ListR(cancelCtx, rootObj, model.ListArgs{}, -1, func(parent string, entries []model.Obj) error {
		seen += len(entries)
		if strings.HasPrefix(parent, "/") {
			cancel()
		}
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Greater(t, seen, 0)
	require.Zero(t, upstreamCalls.Load())
}
