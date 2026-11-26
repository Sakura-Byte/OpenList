package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	_ "github.com/OpenListTeam/OpenList/v4/drivers/alias"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/search"
	"github.com/OpenListTeam/OpenList/v4/server"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type crawlerSpyDriver struct {
	model.Storage
	driver.RootPath
	upstreamCalls *atomic.Int32
}

func (d *crawlerSpyDriver) Config() driver.Config {
	return driver.Config{Name: "CrawlerSpyJM", DefaultRoot: "/", NoCache: true, NoUpload: true}
}
func (d *crawlerSpyDriver) GetAddition() driver.Additional { return &d.RootPath }
func (d *crawlerSpyDriver) Init(context.Context) error     { return nil }
func (d *crawlerSpyDriver) Drop(context.Context) error     { return nil }
func (d *crawlerSpyDriver) Get(ctx context.Context, path string) (model.Obj, error) {
	if !driver.IsCrawlerTraversal(ctx) {
		d.upstreamCalls.Add(1)
	}
	return &model.Object{Name: "JM42", IsFolder: true}, nil
}
func (d *crawlerSpyDriver) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	if !driver.IsCrawlerTraversal(ctx) {
		d.upstreamCalls.Add(1)
	}
	return []model.Obj{&model.Object{Name: "ch1", IsFolder: true}}, nil
}
func (d *crawlerSpyDriver) Link(context.Context, model.Obj, model.LinkArgs) (*model.Link, error) {
	return nil, nil
}
func (d *crawlerSpyDriver) DirectoryReader(ctx context.Context, actualPath string) (*model.ReaderInfo, error) {
	if !driver.IsCrawlerTraversal(ctx) {
		d.upstreamCalls.Add(1)
	}
	return &model.ReaderInfo{Kind: "album", Mode: "client", AlbumID: "42", ChapterID: "100"}, nil
}
func (d *crawlerSpyDriver) Other(ctx context.Context, args model.OtherArgs) (interface{}, error) {
	if !driver.IsCrawlerTraversal(ctx) {
		d.upstreamCalls.Add(1)
	}
	return &driver.JMReaderManifest{
		Source:        "jmcomic",
		Mode:          "client",
		AlbumID:       "42",
		ChapterID:     "100",
		AlbumPath:     "/所有漫画/2026/01/01/JM42",
		CanonicalPath: "/所有漫画/2026/01/01/JM42",
		Title:         "JM42 Title",
		Chapters:      []driver.JMReaderChapter{{ID: "100", Name: "ch1", Path: "/所有漫画/2026/01/01/JM42/ch1"}},
		TagLinks:      []driver.JMReaderTag{{Name: "Tag", Path: "/所有漫画/2026/01/01/JM42"}},
		Pages:         []driver.JMReaderPage{{Name: "0001.jpg", URL: "https://img.example/1.jpg", Segments: 2}},
	}, nil
}

func setupSEORouterFixture(t *testing.T) (http.Handler, *atomic.Int32) {
	t.Helper()
	oldConfig, oldURL, oldLoaded := conf.Conf, conf.URL, conf.StoragesLoaded
	conf.Conf = conf.DefaultConfig(t.TempDir())
	conf.Conf.DistDir = t.TempDir()
	conf.URL = &url.URL{}
	conf.StoragesLoaded = true
	op.Cache.ClearAll()
	require.NoError(t, os.WriteFile(filepath.Join(conf.Conf.DistDir, "index.html"), []byte("<html><head><title>Loading...</title></head><body><div id=\"root\"></div></body></html>"), 0o600))

	testDB, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "test.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	db.Init(testDB)

	require.NoError(t, search.Init("none"))
	require.NoError(t, op.SaveSettingItems([]model.SettingItem{
		{Key: conf.Token, Value: "admin-secret-token"},
		{Key: conf.SearchIndex, Value: "none"},
		{Key: conf.IPDownloadRPS, Value: "0"},
		{Key: conf.IPListRPS, Value: "0"},
		{Key: conf.UserDefaultDownloadRPS, Value: "0"},
		{Key: conf.UserDefaultListRPS, Value: "0"},
	}))

	adminUser := &model.User{Username: "admin", Role: model.ADMIN, Permission: 3, BasePath: "/"}
	guestUser := &model.User{Username: "guest", Role: model.GUEST, BasePath: "/"}
	require.NoError(t, op.CreateUser(adminUser))
	require.NoError(t, op.UpdateUser(adminUser))
	require.NoError(t, op.CreateUser(guestUser))
	require.NoError(t, op.UpdateUser(guestUser))

	var upstream atomic.Int32
	op.RegisterDriver(func() driver.Driver { return &crawlerSpyDriver{upstreamCalls: &upstream} })

	rawID, err := op.CreateStorage(context.Background(), model.Storage{
		Driver:    "CrawlerSpyJM",
		MountPath: "/raw_jm",
		Addition:  `{"root_folder_path":"/"}`,
	})
	require.NoError(t, err)
	aliasID, err := op.CreateStorage(context.Background(), model.Storage{
		Driver:    "Alias",
		MountPath: "/public",
		Addition:  `{"paths":"/raw_jm"}`,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = op.DeleteStorageById(context.Background(), aliasID)
		_ = op.DeleteStorageById(context.Background(), rawID)
		op.Cache.ClearAll()
		db.Close()
		conf.Conf, conf.URL, conf.StoragesLoaded = oldConfig, oldURL, oldLoaded
	})

	gin.SetMode(gin.TestMode)
	r := gin.New()
	server.Init(r)
	return r, &upstream
}

func TestAdminIndexReturns404WhenSearchIndexNone(t *testing.T) {
	router, _ := setupSEORouterFixture(t)
	endpoints := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/admin/index/build", `{}`},
		{http.MethodPost, "/api/admin/index/update", `{"paths":["/"],"max_depth":1}`},
		{http.MethodPost, "/api/admin/index/stop", `{}`},
		{http.MethodPost, "/api/admin/index/clear", `{}`},
		{http.MethodGet, "/api/admin/index/progress", ""},
	}
	for _, ep := range endpoints {
		req := httptest.NewRequest(ep.method, ep.path, bytes.NewBufferString(ep.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "admin-secret-token")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, ep.path)
		var resp struct {
			Code int `json:"code"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp), ep.path)
		require.Equal(t, 404, resp.Code, ep.path)
	}
}

func TestCrawlerMiddlewareAndJMReaderThroughAlias(t *testing.T) {
	router, upstream := setupSEORouterFixture(t)

	// 1. Crawler UA hitting /api/fs/list and /api/fs/other makes 0 upstream requests,
	//    and JMComic ReaderDirectory + prepareJMReader work end-to-end through Alias!
	listReq := httptest.NewRequest(http.MethodPost, "/api/fs/list", bytes.NewBufferString(`{"path":"/public/所有漫画/2026/01/01/JM42"}`))
	listReq.Header.Set("Content-Type", "application/json")
	listReq.Header.Set("User-Agent", "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)")
	listRec := httptest.NewRecorder()
	router.ServeHTTP(listRec, listReq)
	require.Equal(t, http.StatusOK, listRec.Code)
	var listResp struct {
		Code int `json:"code"`
		Data struct {
			Reader *model.ReaderInfo `json:"reader"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listRec.Body.Bytes(), &listResp))
	require.Equal(t, 200, listResp.Code)
	require.NotNil(t, listResp.Data.Reader)
	require.Equal(t, "42", listResp.Data.Reader.AlbumID)
	require.Zero(t, upstream.Load())

	otherReq := httptest.NewRequest(http.MethodPost, "/api/fs/other", bytes.NewBufferString(`{"path":"/public/所有漫画/2026/01/01/JM42/ch1","method":"jm_reader"}`))
	otherReq.Header.Set("Content-Type", "application/json")
	otherReq.Header.Set("User-Agent", "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)")
	otherRec := httptest.NewRecorder()
	router.ServeHTTP(otherRec, otherReq)
	require.Equal(t, http.StatusOK, otherRec.Code)
	var otherResp struct {
		Code int                     `json:"code"`
		Data driver.JMReaderManifest `json:"data"`
	}
	require.NoError(t, json.Unmarshal(otherRec.Body.Bytes(), &otherResp))
	require.Equal(t, 200, otherResp.Code)
	require.Equal(t, "/public/所有漫画/2026/01/01/JM42", otherResp.Data.AlbumPath)
	require.Equal(t, "/public/所有漫画/2026/01/01/JM42", otherResp.Data.CanonicalPath)
	require.Equal(t, "/public/所有漫画/2026/01/01/JM42/ch1", otherResp.Data.Chapters[0].Path)
	require.Zero(t, upstream.Load())

	// 2. Normal user UA triggers non-crawler traversal path.
	normalReq := httptest.NewRequest(http.MethodPost, "/api/fs/list", bytes.NewBufferString(`{"path":"/public/所有漫画/2026/01/01/JM42"}`))
	normalReq.Header.Set("Content-Type", "application/json")
	normalReq.Header.Set("User-Agent", "Mozilla/5.0")
	normalRec := httptest.NewRecorder()
	router.ServeHTTP(normalRec, normalReq)
	require.Equal(t, http.StatusOK, normalRec.Code)
	require.Positive(t, upstream.Load())
}
