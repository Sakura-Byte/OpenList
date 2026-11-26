package asmrone

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/stretchr/testify/require"
)

func TestResolveSEOCanonicalMetadataAndRedirects(t *testing.T) {
	var upstreamCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
	}))
	defer server.Close()

	d := newTestDriver(t, server.URL, t.TempDir())
	ctx := context.Background()

	longIntro := strings.Repeat("あ", 250)
	works := []work{
		{
			ID:           117765,
			SourceID:     "RJ117765",
			Title:        "Current Title",
			Created:      "2026-10-07",
			Cover:        "https://media.example/117765.jpg",
			Introduction: "Line1\n\n" + longIntro,
			Circle: struct {
				Name string `json:"name"`
			}{Name: "TestCircle"},
			VAs: []struct {
				Name string `json:"name"`
			}{{Name: "VA1"}, {Name: "VA2"}},
			Tags: []struct {
				Name string `json:"name"`
			}{{Name: "Tag1"}},
		},
		{
			ID:       1,
			SourceID: "RJ1",
			Title:    "Short Code One",
			Created:  "2026-10-07",
		},
		{
			ID:       10,
			SourceID: "RJ10",
			Title:    "Short Code Ten",
			Created:  "2026-10-07",
		},
		// Multi-edition collision sharing RJ222222.
		{
			ID:       2001,
			SourceID: "RJ222222",
			Title:    "Edition",
			Created:  "2026-10-07",
		},
		{
			ID:       2002,
			SourceID: "RJ222222",
			Title:    "Edition",
			Created:  "2026-10-07",
		},
		// Work whose title legitimately ends with [1] (must not falsely match API ID 1).
		{
			ID:       3001,
			SourceID: "RJ3001",
			Title:    "Series [1] Current",
			Created:  "2026-10-07",
		},
	}
	_, err := d.store.upsertPage(ctx, works, "gen")
	require.NoError(t, err)

	cw, err := d.store.byID(ctx, 117765)
	require.NoError(t, err)
	require.NoError(t, d.store.saveTracks(ctx, cw, []track{
		{
			Type:  "folder",
			Title: "Disc 1",
			Children: []track{
				{Type: "audio", Title: "track01.mp3", Size: 100},
			},
		},
	}, 100))

	// 1. Root & range resolution.
	meta, err := d.ResolveSEO(ctx, "/")
	require.NoError(t, err)
	require.Equal(t, driver.SEOMeta{CanonicalRelPath: "/"}, meta)

	meta, err = d.ResolveSEO(ctx, "/RJ110000~RJ119999")
	require.NoError(t, err)
	require.Equal(t, driver.SEOMeta{CanonicalRelPath: "/RJ110000~RJ119999", Title: "RJ110000~RJ119999"}, meta)

	meta, err = d.ResolveSEO(ctx, "/RJ990000~RJ999999")
	require.NoError(t, err)
	require.True(t, meta.NotFound)

	// 2. Canonical work with SEO description <= 200 runes intro summary + image.
	meta, err = d.ResolveSEO(ctx, cw.path())
	require.NoError(t, err)
	require.Equal(t, cw.path(), meta.CanonicalRelPath)
	require.Equal(t, cw.name(), meta.Title)
	require.Equal(t, "https://media.example/117765.jpg", meta.Image)
	require.Contains(t, meta.Description, "Circle: TestCircle")
	require.Contains(t, meta.Description, "Voice actors: VA1, VA2")
	require.Contains(t, meta.Description, "Tags: Tag1")
	parts := strings.Split(meta.Description, " | ")
	introPart := parts[len(parts)-1]
	require.LessOrEqual(t, utf8.RuneCountInString(introPart), 200)
	require.True(t, strings.HasSuffix(introPart, "..."))

	// 3. Children when HasTracks == true (README.md, cover.jpg, existing track, missing track).
	for _, child := range []string{"README.md", "cover.jpg", "Disc 1", "Disc 1/track01.mp3"} {
		meta, err = d.ResolveSEO(ctx, cw.path()+"/"+child)
		require.NoError(t, err)
		require.Equal(t, cw.path()+"/"+child, meta.CanonicalRelPath)
		require.False(t, meta.NoIndex)
		require.False(t, meta.NotFound)
	}
	meta, err = d.ResolveSEO(ctx, cw.path()+"/missing.mp3")
	require.NoError(t, err)
	require.True(t, meta.NotFound)

	// 4. Children when HasTracks == false: README.md allowed, uncached track returns NoIndex.
	w1, err := d.store.byID(ctx, 1)
	require.NoError(t, err)
	meta, err = d.ResolveSEO(ctx, w1.path()+"/README.md")
	require.NoError(t, err)
	require.Equal(t, w1.path()+"/README.md", meta.CanonicalRelPath)
	meta, err = d.ResolveSEO(ctx, w1.path()+"/cover.jpg")
	require.NoError(t, err)
	require.True(t, meta.NoIndex)
	meta, err = d.ResolveSEO(ctx, w1.path()+"/unverified.mp3")
	require.NoError(t, err)
	require.True(t, meta.NoIndex)
	require.Equal(t, "unverified.mp3", meta.Title)

	// 5. Rename 301 redirect + deep path preservation / fallback.
	meta, err = d.ResolveSEO(ctx, "/RJ110000~RJ119999/rj117765 Old Title")
	require.NoError(t, err)
	require.Equal(t, cw.path(), meta.RedirectRelPath)

	meta, err = d.ResolveSEO(ctx, "/RJ110000~RJ119999/RJ117765 Old Title/Disc 1/track01.mp3")
	require.NoError(t, err)
	require.Equal(t, cw.path()+"/Disc 1/track01.mp3", meta.RedirectRelPath)

	meta, err = d.ResolveSEO(ctx, "/RJ110000~RJ119999/RJ117765 Old Title/gone.mp3")
	require.NoError(t, err)
	require.Equal(t, cw.path(), meta.RedirectRelPath)

	// Range move redirect when work name still matches.
	meta, err = d.ResolveSEO(ctx, "/RJ000000~RJ009999/"+cw.name())
	require.NoError(t, err)
	require.Equal(t, cw.path(), meta.RedirectRelPath)

	// 6. RJ1 never matches RJ10; ambiguous multi-edition without [api_id] returns NotFound; [api_id] disambiguates.
	meta, err = d.ResolveSEO(ctx, "/RJ000000~RJ009999/RJ1 Old Name")
	require.NoError(t, err)
	require.Equal(t, w1.path(), meta.RedirectRelPath)

	meta, err = d.ResolveSEO(ctx, "/RJ220000~RJ229999/RJ222222 Old Edition")
	require.NoError(t, err)
	require.True(t, meta.NotFound)

	w2002, err := d.store.byID(ctx, 2002)
	require.NoError(t, err)
	meta, err = d.ResolveSEO(ctx, "/RJ220000~RJ229999/RJ222222 Old Edition [2002]")
	require.NoError(t, err)
	require.Equal(t, w2002.path(), meta.RedirectRelPath)

	// Title ending with [1] for RJ3001 must resolve to RJ3001, not ID=1.
	w3001, err := d.store.byID(ctx, 3001)
	require.NoError(t, err)
	meta, err = d.ResolveSEO(ctx, "/RJ000000~RJ009999/RJ3001 Old Series [1]")
	require.NoError(t, err)
	require.Equal(t, w3001.path(), meta.RedirectRelPath)

	// 7. Verify B-Tree index usage on name range scan.
	rows, err := d.store.db.Query(
		`EXPLAIN QUERY PLAN SELECT `+workColumns+` FROM works WHERE +active=1 AND name>=? AND name<? AND UPPER(TRIM(json_extract(data,'$.source_id')))=? LIMIT 2`,
		"RJ1 ", "RJ1!", "RJ1",
	)
	require.NoError(t, err)
	var plan strings.Builder
	for rows.Next() {
		var id, parent, unused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		plan.WriteString(detail)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Contains(t, plan.String(), "sqlite_autoindex_works_1")
	require.Zero(t, upstreamCalls.Load())
}
