package op_test

import (
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/stretchr/testify/require"
)

func TestPerFieldNearestMetaInheritance(t *testing.T) {
	setupStorageTestEnv(t)

	metas := []*model.Meta{
		{
			Path:                "/",
			Password:            "root-pass",
			PSub:                true,
			ReadUsers:           []uint{10, 20},
			ReadUsersSub:        true,
			WriteUsers:          []uint{10},
			WriteUsersSub:       true,
			Write:               true,
			WSub:                true,
			Hide:                `^\.git$`,
			HSub:                true,
			Header:              "root-header",
			HeaderSub:           true,
			Readme:              "root-readme",
			RSub:                true,
			SourceNote:          "root-source",
			SourceSub:           true,
			ArchivePasswords:    []string{" root-zip ", "common-pw", "root-zip"},
			ArchivePasswordsSub: true,
		},
		{
			Path:                "/Galgames",
			Header:              "gal-header-exact-only",
			HeaderSub:           false,
			SourceNote:          "来自汉化组发布页",
			SourceSub:           true,
			ArchivePasswords:    []string{"gal.pw"},
			ArchivePasswordsSub: true,
			Hide:                `^secret_work$`,
			HSub:                false,
		},
		{
			Path:       "/Galgames/2026",
			SourceNote: "2026 年度合集",
			SourceSub:  false,
			Password:   "2026-pass",
			PSub:       false,
		},
		{
			Path:       "/Galgames/Quiet",
			StopHeader: true,
			StopReadme: true,
		},
		{
			Path:   "/Galgames/Quiet/Explicit",
			Header: "explicit-child-header",
			Readme: "explicit-child-readme",
		},
	}
	for _, m := range metas {
		require.NoError(t, op.CreateMeta(m))
	}

	tests := []struct {
		name         string
		reqPath      string
		wantPassword string
		wantRead     []uint
		wantWriteU   []uint
		wantWrite    bool
		wantHeader   string
		wantReadme   string
		wantSource   string
		wantPws      []string
	}{
		{
			name:         "root exact match",
			reqPath:      "/",
			wantPassword: "root-pass",
			wantRead:     []uint{10, 20},
			wantWriteU:   []uint{10},
			wantWrite:    true,
			wantHeader:   "root-header",
			wantReadme:   "root-readme",
			wantSource:   "root-source",
			wantPws:      []string{"root-zip", "common-pw"},
		},
		{
			name:         "galgames overrides exact header and inherited source/passwords without losing root readme or ACLs",
			reqPath:      "/Galgames",
			wantPassword: "root-pass",
			wantRead:     []uint{10, 20},
			wantWriteU:   []uint{10},
			wantWrite:    true,
			wantHeader:   "gal-header-exact-only",
			wantReadme:   "root-readme",
			wantSource:   "来自汉化组发布页",
			wantPws:      []string{"gal.pw"},
		},
		{
			name:         "galgames child skips non-sub galgames header and inherits root header",
			reqPath:      "/Galgames/2026",
			wantPassword: "2026-pass",
			wantRead:     []uint{10, 20},
			wantWriteU:   []uint{10},
			wantWrite:    true,
			wantHeader:   "root-header",
			wantReadme:   "root-readme",
			wantSource:   "2026 年度合集",
			wantPws:      []string{"gal.pw"},
		},
		{
			name:         "grandchild under 2026 skips exact-only 2026 password and source, falling back to covering ancestors",
			reqPath:      "/Galgames/2026/Winter",
			wantPassword: "root-pass",
			wantRead:     []uint{10, 20},
			wantWriteU:   []uint{10},
			wantWrite:    true,
			wantHeader:   "root-header",
			wantReadme:   "root-readme",
			wantSource:   "来自汉化组发布页",
			wantPws:      []string{"gal.pw"},
		},
		{
			name:         "stop_header and stop_readme abort upward walk at directory and descendants",
			reqPath:      "/Galgames/Quiet/SubFolder",
			wantPassword: "root-pass",
			wantRead:     []uint{10, 20},
			wantWriteU:   []uint{10},
			wantWrite:    true,
			wantHeader:   "",
			wantReadme:   "",
			wantSource:   "来自汉化组发布页",
			wantPws:      []string{"gal.pw"},
		},
		{
			name:         "explicit child under stopped ancestor still serves its own header and readme",
			reqPath:      "/Galgames/Quiet/Explicit",
			wantPassword: "root-pass",
			wantRead:     []uint{10, 20},
			wantWriteU:   []uint{10},
			wantWrite:    true,
			wantHeader:   "explicit-child-header",
			wantReadme:   "explicit-child-readme",
			wantSource:   "来自汉化组发布页",
			wantPws:      []string{"gal.pw"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := op.GetNearestMeta(tc.reqPath)
			require.NoError(t, err)
			require.Equal(t, tc.wantPassword, got.Password)
			require.Equal(t, tc.wantRead, got.ReadUsers)
			require.Equal(t, tc.wantWriteU, got.WriteUsers)
			require.Equal(t, tc.wantWrite, got.Write)
			require.Equal(t, tc.wantHeader, got.Header)
			require.Equal(t, tc.wantReadme, got.Readme)
			require.Equal(t, tc.wantSource, got.SourceNote)
			require.Equal(t, tc.wantPws, got.ArchivePasswords)
		})
	}

	// Verify Hide non-shadowing even when child directory has its own Meta row!
	require.NoError(t, op.CreateMeta(&model.Meta{
		Path:       "/Galgames/secret_work",
		SourceNote: "child note on hidden dir",
	}))
	guest := &model.User{Role: model.GUEST, BasePath: "/"}

	secretMeta, err := op.GetNearestMeta("/Galgames/secret_work")
	require.NoError(t, err)
	require.True(t, common.IsHidden(guest, secretMeta, "/Galgames/secret_work"), "parent HSub=false rule must still hide direct child dir with its own Meta")

	gitMeta, err := op.GetNearestMeta("/Galgames/2026/.git")
	require.NoError(t, err)
	require.True(t, common.IsHidden(guest, gitMeta, "/Galgames/2026/.git"), "root HSub=true rule must never be shadowed by descendant Metas")

	normalMeta, err := op.GetNearestMeta("/Galgames/2026/visible.7z")
	require.NoError(t, err)
	require.False(t, common.IsHidden(guest, normalMeta, "/Galgames/2026/visible.7z"))
}

func TestUpdateMetasGridNewFieldsAndDBResetInvalidation(t *testing.T) {
	setupStorageTestEnv(t)

	m := &model.Meta{
		Path:          "/GridPath",
		ReadUsers:     []uint{7, 8},
		ReadUsersSub:  true,
		WriteUsers:    []uint{7},
		WriteUsersSub: true,
		Header:        "old-header",
		HeaderSub:     true,
		Readme:        "old-readme",
		RSub:          true,
	}
	require.NoError(t, op.CreateMeta(m))

	err := op.UpdateMetasGrid([]model.MetaGridUpdate{
		{
			ID:                  m.ID,
			Path:                "/GridPath",
			Header:              "",
			HeaderSub:           false,
			StopHeader:          true,
			Readme:              "new-readme",
			RSub:                true,
			StopReadme:          true,
			SourceNote:          "grid-source",
			SourceSub:           true,
			ArchivePasswords:    []string{" pw-a ", "", "pw-b"},
			ArchivePasswordsSub: true,
		},
	})
	require.NoError(t, err)

	got, err := op.GetNearestMeta("/GridPath/sub")
	require.NoError(t, err)
	require.Equal(t, []uint{7, 8}, got.ReadUsers, "UpdateMetasGrid must preserve ReadUsers")
	require.Equal(t, []uint{7}, got.WriteUsers, "UpdateMetasGrid must preserve WriteUsers")
	require.Equal(t, "", got.Header)
	require.True(t, got.StopHeader)
	require.Equal(t, "new-readme", got.Readme)
	require.Equal(t, "grid-source", got.SourceNote)
	require.Equal(t, []string{"pw-a", "pw-b"}, got.ArchivePasswords)

	// Resetting DB via setupStorageTestEnv must immediately invalidate metaSnapshot without stale hits.
	setupStorageTestEnv(t)
	_, err = op.GetNearestMeta("/GridPath/sub")
	require.ErrorIs(t, err, errs.MetaNotFound)
}
