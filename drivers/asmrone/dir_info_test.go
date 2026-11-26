package asmrone

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/stretchr/testify/require"
)

func TestASMRONEDirInfoCachedWorkZeroUpstreamIO(t *testing.T) {
	var upstreamHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	d := newTestDriver(t, srv.URL, t.TempDir())
	ctx := context.Background()

	works := []work{
		{
			ID:           1182453,
			SourceID:     "rj01182453",
			Title:        "雨夜の添い寝耳かき",
			Created:      "2026-11-20",
			Release:      "2026-11-18",
			Cover:        "https://media.example/main/01182453.jpg",
			Thumbnail:    "https://media.example/sam/01182453.jpg",
			Introduction: "バイノーラル収録の癒やしボイス作品。",
			Circle: struct {
				Name string `json:"name"`
			}{Name: "白兎社"},
			VAs: []struct {
				Name string `json:"name"`
			}{{Name: "星野ことり"}, {Name: "白石つむぎ"}},
			Tags: []struct {
				Name string `json:"name"`
			}{{Name: "耳かき"}, {Name: "ささやき"}},
		},
	}
	_, err := d.store.upsertPage(ctx, works, "gen1")
	require.NoError(t, err)

	cw, err := d.store.byID(ctx, 1182453)
	require.NoError(t, err)

	// Root, range directory, and nested subfolder inside work return nil, nil
	for _, nonWorkPath := range []string{"/", "/" + cw.rangeName(), cw.path() + "/Disc 1"} {
		di, err := d.DirInfo(ctx, nonWorkPath)
		require.NoError(t, err)
		require.Nil(t, di)
	}

	// Wrong range prefix or missing work returns ObjectNotFound
	_, err = d.DirInfo(ctx, "/RJ000000~RJ009999/"+cw.name())
	require.ErrorIs(t, err, errs.ObjectNotFound)
	_, err = d.DirInfo(ctx, "/"+cw.rangeName()+"/RJ01189999 Missing")
	require.ErrorIs(t, err, errs.ObjectNotFound)

	// Work folder returns structured DirInfo with zero upstream HTTP calls
	di, err := d.DirInfo(ctx, cw.path())
	require.NoError(t, err)
	require.NotNil(t, di)
	require.Equal(t, "", di.SourceNote)
	require.Equal(t, "https://media.example/main/01182453.jpg", di.Cover)
	require.NotNil(t, di.Extra)

	rawWork, ok := di.Extra["asmrone_work"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, int64(1182453), rawWork["id"])
	require.Equal(t, "RJ01182453", rawWork["source_id"])
	require.Equal(t, "雨夜の添い寝耳かき", rawWork["title"])
	require.Equal(t, "白兎社", rawWork["circle"])
	require.Equal(t, "2026-11-18", rawWork["release"])
	require.Equal(t, "https://media.example/main/01182453.jpg", rawWork["cover"])
	require.Equal(t, []string{"星野ことり", "白石つむぎ"}, rawWork["vas"])
	require.Equal(t, []string{"耳かき", "ささやき"}, rawWork["tags"])
	require.Equal(t, "バイノーラル収録の癒やしボイス作品。", rawWork["introduction"])
	require.Zero(t, upstreamHits.Load())

	// Uninitialized ASMRONE returns nil, nil safely
	uninit := &ASMRONE{}
	di, err = uninit.DirInfo(ctx, cw.path())
	require.NoError(t, err)
	require.Nil(t, di)
}
