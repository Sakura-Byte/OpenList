package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/OpenListTeam/OpenList/v4/drivers/alias"
	"github.com/OpenListTeam/OpenList/v4/internal/bootstrap/data"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/stretchr/testify/require"
)

func TestNoticesPublicAndAdminLifecycle(t *testing.T) {
	f := newHiddenPathFixture(t)

	// Empty state returns non-null [] arrays
	rec := f.request(t, http.MethodGet, "/api/public/notices", "", nil, 200)
	var emptyResp struct {
		Data struct {
			Active  []model.Notice `json:"active"`
			History []model.Notice `json:"history"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &emptyResp))
	require.NotNil(t, emptyResp.Data.Active)
	require.NotNil(t, emptyResp.Data.History)
	require.Empty(t, emptyResp.Data.Active)
	require.Empty(t, emptyResp.Data.History)

	// Create active notice with defaults & auto VersionHash
	createRec := f.post(t, "/api/admin/notice/create", hiddenPathAdminToken, map[string]any{
		"title":   "维护通知",
		"summary": "存储节点切换",
		"content": "详细内容 **Markdown**",
		"sort":    10,
		"enabled": true,
	}, 200)
	var createdWrap struct {
		Data model.Notice `json:"data"`
	}
	require.NoError(t, json.Unmarshal(createRec.Body.Bytes(), &createdWrap))
	n1 := createdWrap.Data
	require.NotZero(t, n1.ID)
	expectedHash1 := op.ComputeNoticeVersionHash("维护通知", "存储节点切换", "详细内容 **Markdown**")
	require.Len(t, expectedHash1, 12)
	require.Equal(t, expectedHash1, n1.VersionHash)
	require.Equal(t, "info", n1.Severity)
	require.Equal(t, "auto", n1.DisplayType)
	require.Equal(t, "until_updated", n1.DismissStrategy)
	require.Equal(t, "/", n1.PathPrefix)

	// Create higher-sort critical notice with explicit version_hash and dirty path_prefix
	createRec2 := f.post(t, "/api/admin/notice/create", hiddenPathAdminToken, map[string]any{
		"title":            "紧急故障",
		"summary":          "主节点维护",
		"content":          "请稍后重试",
		"version_hash":     "custom-v1",
		"severity":         "critical",
		"display_type":     "modal",
		"dismiss_strategy": "24h",
		"path_prefix":      "Galgames//sub/",
		"sort":             50,
		"enabled":          true,
	}, 200)
	var createdWrap2 struct {
		Data model.Notice `json:"data"`
	}
	require.NoError(t, json.Unmarshal(createRec2.Body.Bytes(), &createdWrap2))
	n2 := createdWrap2.Data
	require.Equal(t, "custom-v1", n2.VersionHash)
	require.Equal(t, "/Galgames/sub", n2.PathPrefix)

	// Create expired notice, disabled notice, and future notice
	past := time.Now().Add(-2 * time.Hour)
	future := time.Now().Add(2 * time.Hour)
	f.post(t, "/api/admin/notice/create", hiddenPathAdminToken, map[string]any{
		"title":   "已过期公告",
		"content": "过去的内容",
		"end_at":  past,
		"enabled": true,
	}, 200)
	f.post(t, "/api/admin/notice/create", hiddenPathAdminToken, map[string]any{
		"title":   "已归档公告",
		"content": "手动下线",
		"enabled": false,
	}, 200)
	f.post(t, "/api/admin/notice/create", hiddenPathAdminToken, map[string]any{
		"title":    "未来排期公告",
		"content":  "尚未生效",
		"start_at": future,
		"enabled":  true,
	}, 200)

	// Public notices returns active sorted by Sort DESC, ID DESC and history for expired/disabled
	pubRec := f.request(t, http.MethodGet, "/api/public/notices", "", nil, 200)
	var pubResp struct {
		Data model.PublicNoticesResp `json:"data"`
	}
	require.NoError(t, json.Unmarshal(pubRec.Body.Bytes(), &pubResp))
	require.Len(t, pubResp.Data.Active, 2)
	require.Equal(t, n2.ID, pubResp.Data.Active[0].ID)
	require.Equal(t, n1.ID, pubResp.Data.Active[1].ID)
	require.Len(t, pubResp.Data.History, 2)

	// Updating content recomputes VersionHash even when admin UI echoes previous auto VersionHash
	n1.Content = "更新后的维护详情"
	updRec := f.post(t, "/api/admin/notice/update", hiddenPathAdminToken, n1, 200)
	var updWrap struct {
		Data model.Notice `json:"data"`
	}
	require.NoError(t, json.Unmarshal(updRec.Body.Bytes(), &updWrap))
	require.NotEqual(t, expectedHash1, updWrap.Data.VersionHash)
	require.Equal(t, op.ComputeNoticeVersionHash(n1.Title, n1.Summary, n1.Content), updWrap.Data.VersionHash)

	// Admin get, list, and delete
	getRec := f.request(t, http.MethodGet, fmt.Sprintf("/api/admin/notice/get?id=%d", n1.ID), hiddenPathAdminToken, nil, 200)
	var getWrap struct {
		Data model.Notice `json:"data"`
	}
	require.NoError(t, json.Unmarshal(getRec.Body.Bytes(), &getWrap))
	require.Equal(t, "更新后的维护详情", getWrap.Data.Content)

	listRec := f.request(t, http.MethodGet, "/api/admin/notice/list?page=1&per_page=10", hiddenPathAdminToken, nil, 200)
	var listWrap struct {
		Data struct {
			Content []model.Notice `json:"content"`
			Total   int64          `json:"total"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listRec.Body.Bytes(), &listWrap))
	require.Equal(t, int64(5), listWrap.Data.Total)

	f.post(t, fmt.Sprintf("/api/admin/notice/delete?id=%d", n2.ID), hiddenPathAdminToken, nil, 200)
	pubAfterDel := f.request(t, http.MethodGet, "/api/public/notices", "", nil, 200)
	require.NoError(t, json.Unmarshal(pubAfterDel.Body.Bytes(), &pubResp))
	require.Len(t, pubResp.Data.Active, 1)
	require.Equal(t, n1.ID, pubResp.Data.Active[0].ID)
}

func TestPromotionsClampingSortingAndCRUD(t *testing.T) {
	f := newHiddenPathFixture(t)

	// Create promotion with CloseDelaySec > 10 (must clamp to 10)
	rec1 := f.post(t, "/api/admin/promotion/create", hiddenPathAdminToken, map[string]any{
		"slot":            "popup_ad",
		"title":           "赞助商 A",
		"close_delay_sec": 99,
		"allow_snooze":    true,
		"freq_cap":        "",
		"path_prefix":     "",
		"priority":        10,
		"enabled":         true,
	}, 200)
	var p1Wrap struct {
		Data model.Promotion `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec1.Body.Bytes(), &p1Wrap))
	p1 := p1Wrap.Data
	require.Equal(t, 10, p1.CloseDelaySec)
	require.Equal(t, "session", p1.FreqCap)
	require.Equal(t, "/", p1.PathPrefix)

	// Create promotion with negative CloseDelaySec (must clamp to 0) and higher priority
	rec2 := f.post(t, "/api/admin/promotion/create", hiddenPathAdminToken, map[string]any{
		"slot":            "header_banner",
		"title":           "赞助商 B",
		"close_delay_sec": -7,
		"freq_cap":        "24h",
		"path_prefix":     "ASMR//",
		"priority":        20,
		"enabled":         true,
	}, 200)
	var p2Wrap struct {
		Data model.Promotion `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec2.Body.Bytes(), &p2Wrap))
	p2 := p2Wrap.Data
	require.Equal(t, 0, p2.CloseDelaySec)
	require.Equal(t, "/ASMR", p2.PathPrefix)

	// Disabled promotion should not appear in public output
	f.post(t, "/api/admin/promotion/create", hiddenPathAdminToken, map[string]any{
		"slot":     "ad_recruit",
		"title":    "下线广告",
		"priority": 100,
		"enabled":  false,
	}, 200)

	// Even if DB row is directly tampered to 45s, public output MUST strictly clamp to [0, 10]!
	require.NoError(t, db.GetDb().Model(&model.Promotion{}).Where("id = ?", p1.ID).Update("close_delay_sec", 45).Error)
	op.Cache.ClearAll()

	pubRec := f.request(t, http.MethodGet, "/api/public/promotions", "", nil, 200)
	var pubWrap struct {
		Data []model.Promotion `json:"data"`
	}
	require.NoError(t, json.Unmarshal(pubRec.Body.Bytes(), &pubWrap))
	require.Len(t, pubWrap.Data, 2)
	// Sorted by Priority DESC, ID ASC
	require.Equal(t, p2.ID, pubWrap.Data[0].ID)
	require.Equal(t, p1.ID, pubWrap.Data[1].ID)
	require.Equal(t, 10, pubWrap.Data[1].CloseDelaySec)

	// Update clamps negative/excessive values too
	p1.CloseDelaySec = 25
	updRec := f.post(t, "/api/admin/promotion/update", hiddenPathAdminToken, p1, 200)
	require.NoError(t, json.Unmarshal(updRec.Body.Bytes(), &p1Wrap))
	require.Equal(t, 10, p1Wrap.Data.CloseDelaySec)

	// Delete removes from public list
	f.post(t, fmt.Sprintf("/api/admin/promotion/delete?id=%d", p2.ID), hiddenPathAdminToken, nil, 200)
	pubAfterDel := f.request(t, http.MethodGet, "/api/public/promotions", "", nil, 200)
	require.NoError(t, json.Unmarshal(pubAfterDel.Body.Bytes(), &pubWrap))
	require.Len(t, pubWrap.Data, 1)
	require.Equal(t, p1.ID, pubWrap.Data[0].ID)
}

type dirInfoTestDriver struct {
	model.Storage
	driver.RootPath
	localRoot string
}

func (d *dirInfoTestDriver) Config() driver.Config {
	return driver.Config{Name: "DirInfoMock", LocalSort: true, NoCache: true, NoUpload: true, DefaultRoot: "/"}
}
func (d *dirInfoTestDriver) GetAddition() driver.Additional { return &d.RootPath }
func (d *dirInfoTestDriver) Init(context.Context) error     { return nil }
func (d *dirInfoTestDriver) Drop(context.Context) error     { return nil }
func (d *dirInfoTestDriver) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	return []model.Obj{
		&model.Object{Name: "game.7z", Size: 1024, IsFolder: false},
	}, nil
}
func (d *dirInfoTestDriver) Link(ctx context.Context, file model.Obj, args model.LinkArgs) (*model.Link, error) {
	return &model.Link{URL: "https://example.com/" + file.GetName()}, nil
}
func (d *dirInfoTestDriver) DirInfo(ctx context.Context, actualPath string) (*driver.DirInfo, error) {
	return &driver.DirInfo{
		Readme:           "# Driver Readme",
		SourceNote:       "Driver Source Attribution",
		ArchivePasswords: []string{"driver-pw"},
		Cover:            "cover.jpg",
	}, nil
}

func TestFsListMetaInheritanceFsGetDirOmitAndSettings(t *testing.T) {
	f := newHiddenPathFixture(t)
	f.writeFile(t, "archives/sub/work.7z")

	// Save root & child meta to verify per-field inheritance + FsGet omitting Readme/Header on directories
	f.saveMeta(t, model.Meta{
		Path:                "/hidden-path-tests",
		Readme:              "Root Readme",
		RSub:                true,
		Header:              "Root Header",
		HeaderSub:           true,
		ArchivePasswords:    []string{"acgdb.pw"},
		ArchivePasswordsSub: true,
	})
	f.saveMeta(t, model.Meta{
		Path:       "/hidden-path-tests/archives/sub",
		SourceNote: "来自汉化组 [发布页](https://example.com)",
		SourceSub:  false,
	})

	listRec := f.post(t, "/api/fs/list", "", map[string]string{"path": "/hidden-path-tests/archives/sub"}, 200)
	var listResp struct {
		Data struct {
			Readme           string   `json:"readme"`
			Header           string   `json:"header"`
			SourceNote       string   `json:"source_note"`
			ArchivePasswords []string `json:"archive_passwords"`
			Provider         string   `json:"provider"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listRec.Body.Bytes(), &listResp))
	require.Equal(t, "Root Readme", listResp.Data.Readme)
	require.Equal(t, "Root Header", listResp.Data.Header)
	require.Equal(t, "来自汉化组 [发布页](https://example.com)", listResp.Data.SourceNote)
	require.Equal(t, []string{"acgdb.pw"}, listResp.Data.ArchivePasswords)
	require.Equal(t, "Local", listResp.Data.Provider)

	// FsGet on directory omits Readme and Header ("") while FsGet on file keeps them!
	dirGetRec := f.post(t, "/api/fs/get", "", map[string]string{"path": "/hidden-path-tests/archives/sub"}, 200)
	var getResp struct {
		Data struct {
			IsDir  bool   `json:"is_dir"`
			Readme string `json:"readme"`
			Header string `json:"header"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(dirGetRec.Body.Bytes(), &getResp))
	require.True(t, getResp.Data.IsDir)
	require.Empty(t, getResp.Data.Readme)
	require.Empty(t, getResp.Data.Header)

	fileGetRec := f.post(t, "/api/fs/get", "", map[string]string{"path": "/hidden-path-tests/archives/sub/work.7z"}, 200)
	require.NoError(t, json.Unmarshal(fileGetRec.Body.Bytes(), &getResp))
	require.False(t, getResp.Data.IsDir)
	require.Equal(t, "Root Readme", getResp.Data.Readme)
	require.Equal(t, "Root Header", getResp.Data.Header)

	// Mount DirInfoMock + Alias with ProviderPassThrough=true and verify DirInfo fallback & Meta override
	op.RegisterDriver(func() driver.Driver { return &dirInfoTestDriver{} })
	rawID, err := op.CreateStorage(context.Background(), model.Storage{
		MountPath: "/raw-dirinfo",
		Driver:    "DirInfoMock",
		Addition:  `{"root_folder_path":"/"}`,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = op.DeleteStorageById(context.Background(), rawID) })

	aliasID, err := op.CreateStorage(context.Background(), model.Storage{
		MountPath: "/alias-dirinfo",
		Driver:    "Alias",
		Addition:  `{"paths":"/raw-dirinfo","provider_pass_through":true}`,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = op.DeleteStorageById(context.Background(), aliasID) })

	aliasListRec := f.post(t, "/api/fs/list", "", map[string]string{"path": "/alias-dirinfo"}, 200)
	var aliasListResp struct {
		Data struct {
			Readme           string          `json:"readme"`
			SourceNote       string          `json:"source_note"`
			ArchivePasswords []string        `json:"archive_passwords"`
			Provider         string          `json:"provider"`
			DirInfo          *driver.DirInfo `json:"dir_info"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(aliasListRec.Body.Bytes(), &aliasListResp))
	require.Equal(t, "DirInfoMock", aliasListResp.Data.Provider)
	require.Equal(t, "# Driver Readme", aliasListResp.Data.Readme)
	require.Equal(t, "Driver Source Attribution", aliasListResp.Data.SourceNote)
	require.Equal(t, []string{"driver-pw"}, aliasListResp.Data.ArchivePasswords)
	require.NotNil(t, aliasListResp.Data.DirInfo)
	require.Equal(t, "cover.jpg", aliasListResp.Data.DirInfo.Cover)

	// Explicit site Meta overrides DirInfo fields while leaving unset fields falling back to DirInfo
	f.saveMeta(t, model.Meta{
		Path:       "/alias-dirinfo",
		SourceNote: "Site Override Source",
	})
	aliasListRec2 := f.post(t, "/api/fs/list", "", map[string]string{"path": "/alias-dirinfo"}, 200)
	require.NoError(t, json.Unmarshal(aliasListRec2.Body.Bytes(), &aliasListResp))
	require.Equal(t, "Site Override Source", aliasListResp.Data.SourceNote)
	require.Equal(t, []string{"driver-pw"}, aliasListResp.Data.ArchivePasswords)

	// Verify all 13 new InitialSettings exist and are PUBLIC with expected defaults
	initial := data.InitialSettings()
	byKey := make(map[string]model.SettingItem, len(initial))
	for _, item := range initial {
		byKey[item.Key] = item
	}
	expectedSettings := map[string]struct {
		typ   string
		group int
		val   string
		opts  string
	}{
		conf.AppearanceWallpaper:   {conf.TypeText, model.STYLE, "", ""},
		conf.AppearanceSurfaceMode: {conf.TypeSelect, model.STYLE, "solid", "solid,glass"},
		conf.AppearanceBlurPx:      {conf.TypeNumber, model.STYLE, "18", ""},
		conf.SiteDescription:       {conf.TypeText, model.SITE, "", ""},
		conf.SiteLaunchAt:          {conf.TypeString, model.SITE, "", ""},
		conf.FooterShowUptime:      {conf.TypeBool, model.STYLE, "false", ""},
		conf.FooterShowPerf:        {conf.TypeBool, model.STYLE, "false", ""},
		conf.FooterLinks:           {conf.TypeText, model.STYLE, "", ""},
		conf.SubdirSponsorEnabled:  {conf.TypeBool, model.SITE, "false", ""},
		conf.SubdirSponsorTitle:    {conf.TypeString, model.SITE, "", ""},
		conf.SubdirSponsorDesc:     {conf.TypeString, model.SITE, "", ""},
		conf.SubdirSponsorCTAText:  {conf.TypeString, model.SITE, "", ""},
		conf.SubdirSponsorCTAUrl:   {conf.TypeString, model.SITE, "/#sponsor", ""},
	}
	for k, want := range expectedSettings {
		got, ok := byKey[k]
		require.Truef(t, ok, "missing setting %s", k)
		require.Equalf(t, model.PUBLIC, got.Flag, "setting %s must be PUBLIC", k)
		require.Equalf(t, want.typ, got.Type, "setting %s type", k)
		require.Equalf(t, want.group, got.Group, "setting %s group", k)
		require.Equalf(t, want.val, got.Value, "setting %s default value", k)
		if want.opts != "" {
			require.Equalf(t, want.opts, got.Options, "setting %s options", k)
		}
	}
	_ = os.RemoveAll(filepath.Join(f.root, "unused"))
}
