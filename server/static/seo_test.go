package static

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type seoDriverMock struct {
	model.Storage
	driver.RootPath
	resolveFn func(ctx context.Context, relPath string) (driver.SEOMeta, error)
}

func (d *seoDriverMock) Config() driver.Config {
	return driver.Config{Name: "SEODriverMock", DefaultRoot: "/", NoCache: true, NoUpload: true}
}
func (d *seoDriverMock) GetAddition() driver.Additional { return &d.RootPath }
func (d *seoDriverMock) Init(context.Context) error     { return nil }
func (d *seoDriverMock) Drop(context.Context) error     { return nil }
func (d *seoDriverMock) List(context.Context, model.Obj, model.ListArgs) ([]model.Obj, error) {
	return nil, nil
}
func (d *seoDriverMock) Link(context.Context, model.Obj, model.LinkArgs) (*model.Link, error) {
	return nil, nil
}
func (d *seoDriverMock) ResolveSEO(ctx context.Context, relPath string) (driver.SEOMeta, error) {
	if d.resolveFn != nil {
		return d.resolveFn(ctx, relPath)
	}
	return driver.SEOMeta{}, nil
}

type seoAliasMock struct {
	model.Storage
	driver.RootPath
	rawMount   string
	aliasMount string
	resolveFn  func(ctx context.Context, relPath string) (driver.SEOMeta, error)
}

func (d *seoAliasMock) Config() driver.Config {
	return driver.Config{Name: "SEOAliasMock", DefaultRoot: "/", NoCache: true, NoUpload: true}
}
func (d *seoAliasMock) GetAddition() driver.Additional { return &d.RootPath }
func (d *seoAliasMock) Init(context.Context) error     { return nil }
func (d *seoAliasMock) Drop(context.Context) error     { return nil }
func (d *seoAliasMock) List(context.Context, model.Obj, model.ListArgs) ([]model.Obj, error) {
	return nil, nil
}
func (d *seoAliasMock) Link(context.Context, model.Obj, model.LinkArgs) (*model.Link, error) {
	return nil, nil
}
func (d *seoAliasMock) ResolvePublicPath(rawPath string) (string, bool) {
	rawPath = utils.FixAndCleanPath(rawPath)
	if !utils.IsSubPath(d.rawMount, rawPath) {
		return "", false
	}
	rel := strings.TrimPrefix(rawPath, d.rawMount)
	return utils.FixAndCleanPath(path.Join(d.aliasMount, rel)), true
}
func (d *seoAliasMock) ResolveSEO(ctx context.Context, relPath string) (driver.SEOMeta, error) {
	if d.resolveFn != nil {
		return d.resolveFn(ctx, relPath)
	}
	return driver.SEOMeta{}, nil
}

type seoTestEnv struct {
	engine *gin.Engine
	guest  *model.User
	asmr   *seoDriverMock
	jm     *seoDriverMock
	alias  *seoAliasMock
}

func setupSEOTestEnv(t *testing.T) *seoTestEnv {
	t.Helper()
	gin.SetMode(gin.TestMode)
	oldConf, oldURL, oldIndex, oldManage := conf.Conf, conf.URL, conf.IndexHtml, conf.ManageHtml
	conf.Conf = conf.DefaultConfig(t.TempDir())
	conf.URL = &url.URL{}
	conf.IndexHtml = `<!doctype html><html><head><title>Loading...</title></head><body><div id="root"></div></body></html>`
	conf.ManageHtml = `<!doctype html><html><head><title>Manage</title></head><body><div id="root"></div></body></html>`
	op.Cache.ClearAll()

	testDB, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "test.db")), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	db.Init(testDB)

	require.NoError(t, op.SaveSettingItems([]model.SettingItem{
		{Key: conf.SiteTitle, Value: "MySite"},
	}))

	guest := &model.User{Username: "guest", Role: model.GUEST, BasePath: "/"}
	require.NoError(t, op.CreateUser(guest))
	require.NoError(t, op.UpdateUser(guest))

	op.RegisterDriver(func() driver.Driver { return &seoDriverMock{} })
	op.RegisterDriver(func() driver.Driver { return &seoAliasMock{} })

	asmrID, err := op.CreateStorage(context.Background(), model.Storage{
		Driver:    "SEODriverMock",
		MountPath: "/asmr_raw",
		Addition:  `{"root_folder_path":"/"}`,
	})
	require.NoError(t, err)
	jmID, err := op.CreateStorage(context.Background(), model.Storage{
		Driver:    "SEODriverMock",
		MountPath: "/jm",
		Addition:  `{"root_folder_path":"/"}`,
	})
	require.NoError(t, err)
	aliasID, err := op.CreateStorage(context.Background(), model.Storage{
		Driver:    "SEOAliasMock",
		MountPath: "/public/asmr",
		Addition:  `{"root_folder_path":"/"}`,
	})
	require.NoError(t, err)

	asmrDrv, err := op.GetStorageByMountPath("/asmr_raw")
	require.NoError(t, err)
	jmDrv, err := op.GetStorageByMountPath("/jm")
	require.NoError(t, err)
	aliasDrv, err := op.GetStorageByMountPath("/public/asmr")
	require.NoError(t, err)

	asmrMock := asmrDrv.(*seoDriverMock)
	jmMock := jmDrv.(*seoDriverMock)
	aliasMock := aliasDrv.(*seoAliasMock)
	aliasMock.rawMount = "/asmr_raw"
	aliasMock.aliasMount = "/public/asmr"

	t.Cleanup(func() {
		_ = op.DeleteStorageById(context.Background(), aliasID)
		_ = op.DeleteStorageById(context.Background(), jmID)
		_ = op.DeleteStorageById(context.Background(), asmrID)
		op.Cache.ClearAll()
		db.Close()
		conf.Conf, conf.URL, conf.IndexHtml, conf.ManageHtml = oldConf, oldURL, oldIndex, oldManage
	})

	engine := gin.New()
	engine.NoRoute(func(c *gin.Context) {
		if c.Request.Method != http.MethodGet && c.Request.Method != http.MethodHead && c.Request.Method != http.MethodPost {
			c.Status(http.StatusMethodNotAllowed)
			return
		}
		serveIndexHTML(c)
	})

	return &seoTestEnv{
		engine: engine,
		guest:  guest,
		asmr:   asmrMock,
		jm:     jmMock,
		alias:  aliasMock,
	}
}

func (e *seoTestEnv) do(method, target string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	req.Host = "openlist.example"
	req.Header.Set("X-Forwarded-Proto", "https")
	rec := httptest.NewRecorder()
	e.engine.ServeHTTP(rec, req)
	return rec
}

func TestSEORouteStatusesAndSpecialPages(t *testing.T) {
	env := setupSEOTestEnv(t)

	// Unsupported method -> 405
	require.Equal(t, http.StatusMethodNotAllowed, env.do(http.MethodDelete, "/").Code)

	// /@manage* -> 200, noindex, nofollow, ManageHtml
	rec := env.do(http.MethodGet, "/@manage/settings")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "noindex, nofollow", rec.Header().Get("X-Robots-Tag"))
	require.Contains(t, rec.Body.String(), `<title>Manage</title>`)
	require.Contains(t, rec.Body.String(), `<meta name="robots" content="noindex, nofollow" />`)

	// /@login -> 200, noindex, nofollow, IndexHtml
	rec = env.do(http.MethodGet, "/@login")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "noindex, nofollow", rec.Header().Get("X-Robots-Tag"))
	require.Contains(t, rec.Body.String(), `<meta name="robots" content="noindex, nofollow" />`)

	// /@s/... -> 200, unchanged
	rec = env.do(http.MethodGet, "/@s/share123")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Empty(t, rec.Header().Get("X-Robots-Tag"))
	require.NotContains(t, rec.Body.String(), `name="robots"`)

	// Virtual mount parent folder (/public has /public/asmr child) -> 200 + canonical
	rec = env.do(http.MethodGet, "/public")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `<title>public | MySite</title>`)
	require.Contains(t, rec.Body.String(), `<link rel="canonical" href="https://openlist.example/public" />`)

	// Missing path with no virtual children -> real 404 + noindex
	rec = env.do(http.MethodGet, "/does-not-exist")
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Equal(t, "noindex", rec.Header().Get("X-Robots-Tag"))
	require.Contains(t, rec.Body.String(), `<meta name="robots" content="noindex" />`)
	require.Contains(t, rec.Body.String(), `<div id="root"></div>`)

	// HEAD on 200 and 404 routes -> allowed, empty body
	headOK := env.do(http.MethodHead, "/public")
	require.Equal(t, http.StatusOK, headOK.Code)
	require.Empty(t, headOK.Body.String())

	head404 := env.do(http.MethodHead, "/does-not-exist")
	require.Equal(t, http.StatusNotFound, head404.Code)
	require.Equal(t, "noindex", head404.Header().Get("X-Robots-Tag"))
	require.Empty(t, head404.Body.String())
}

func TestSEORedirectsCanonicalsAndEscaping(t *testing.T) {
	env := setupSEOTestEnv(t)

	// ASMR.ONE RJ rename 301 (direct + via Alias)
	env.asmr.resolveFn = func(ctx context.Context, relPath string) (driver.SEOMeta, error) {
		require.True(t, driver.IsCrawlerTraversal(ctx))
		switch relPath {
		case "/0-100/RJ117765 Old Title":
			return driver.SEOMeta{RedirectRelPath: "/0-100/RJ117765 New Title"}, nil
		case "/0-100/RJ117765 New Title":
			return driver.SEOMeta{
				CanonicalRelPath: "/0-100/RJ117765 New Title",
				Title:            `RJ117765 <script>"Title"</script>`,
				Description:      `Circle & "VA" > desc`,
				Image:            `https://img.example/cover.jpg?a=1&b="2"`,
			}, nil
		default:
			return driver.SEOMeta{NotFound: true}, nil
		}
	}
	env.alias.resolveFn = func(ctx context.Context, relPath string) (driver.SEOMeta, error) {
		meta, err := env.asmr.ResolveSEO(ctx, relPath)
		return meta, err
	}

	// Visiting internal raw mount on old title -> 301 prefers public Alias target and preserves query!
	rec := env.do(http.MethodGet, "/asmr_raw/0-100/RJ117765%20Old%20Title?tab=1")
	require.Equal(t, http.StatusMovedPermanently, rec.Code)
	require.Equal(t, "/public/asmr/0-100/RJ117765%20New%20Title?tab=1", rec.Header().Get("Location"))

	// HEAD on redirect -> 301 with empty body
	rec = env.do(http.MethodHead, "/public/asmr/0-100/RJ117765%20Old%20Title")
	require.Equal(t, http.StatusMovedPermanently, rec.Code)
	require.Equal(t, "/public/asmr/0-100/RJ117765%20New%20Title", rec.Header().Get("Location"))
	require.Empty(t, rec.Body.String())

	// Visiting raw Alias-backed mount on current title -> noindex, follow + canonical pointing to public Alias!
	rec = env.do(http.MethodGet, "/asmr_raw/0-100/RJ117765%20New%20Title")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "noindex, follow", rec.Header().Get("X-Robots-Tag"))
	body := rec.Body.String()
	require.Contains(t, body, `<meta name="robots" content="noindex, follow" />`)
	require.Contains(t, body, `<link rel="canonical" href="https://openlist.example/public/asmr/0-100/RJ117765%20New%20Title" />`)

	// Visiting public Alias work page -> indexable, HTML-escaped metadata
	rec = env.do(http.MethodGet, "/public/asmr/0-100/RJ117765%20New%20Title")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Empty(t, rec.Header().Get("X-Robots-Tag"))
	body = rec.Body.String()
	require.NotContains(t, body, "<script>")
	require.Contains(t, body, `<title>RJ117765 &lt;script&gt;&#34;Title&#34;&lt;/script&gt; | MySite</title>`)
	require.Contains(t, body, `<meta name="description" content="Circle &amp; &#34;VA&#34; &gt; desc" />`)
	require.Contains(t, body, `<meta property="og:image" content="https://img.example/cover.jpg?a=1&amp;b=&#34;2&#34;" />`)

	// JMComic feed rotation 301 & ephemeral feed noindex, follow
	env.jm.resolveFn = func(ctx context.Context, relPath string) (driver.SEOMeta, error) {
		switch relPath {
		case "/今日推荐/JM42 Old":
			return driver.SEOMeta{RedirectRelPath: "/所有漫画/2026/10/07/JM42 New"}, nil
		case "/标签/Action":
			return driver.SEOMeta{NoIndex: true, Title: "Action"}, nil
		case "/所有漫画/2026/10/07/JM42 New":
			return driver.SEOMeta{CanonicalRelPath: "/所有漫画/2026/10/07/JM42 New", Title: "JM42 New"}, nil
		default:
			return driver.SEOMeta{NotFound: true}, nil
		}
	}

	rec = env.do(http.MethodGet, "/jm/%E4%BB%8A%E6%97%A5%E6%8E%A8%E8%8D%90/JM42%20Old")
	require.Equal(t, http.StatusMovedPermanently, rec.Code)
	require.Equal(t, "/jm/%E6%89%80%E6%9C%89%E6%BC%AB%E7%94%BB/2026/10/07/JM42%20New", rec.Header().Get("Location"))

	rec = env.do(http.MethodGet, "/jm/%E6%A0%87%E7%AD%BE/Action")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "noindex, follow", rec.Header().Get("X-Robots-Tag"))
	require.Contains(t, rec.Body.String(), `<meta name="robots" content="noindex, follow" />`)

	rec = env.do(http.MethodGet, "/jm/%E6%89%80%E6%9C%89%E6%BC%AB%E7%94%BB/2026/10/07/JM42%20New?view=reader")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "noindex, follow", rec.Header().Get("X-Robots-Tag"))
	require.Contains(t, rec.Body.String(), `<link rel="canonical" href="https://openlist.example/jm/%E6%89%80%E6%9C%89%E6%BC%AB%E7%94%BB/2026/10/07/JM42%20New" />`)

	rec = env.do(http.MethodGet, "/jm/nonexistent")
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Equal(t, "noindex", rec.Header().Get("X-Robots-Tag"))
}

func TestSEOHiddenPasswordDisabledGuestAndSubpath(t *testing.T) {
	env := setupSEOTestEnv(t)
	called := false
	env.jm.resolveFn = func(ctx context.Context, relPath string) (driver.SEOMeta, error) {
		called = true
		return driver.SEOMeta{
			RedirectRelPath: "/所有漫画/secret-target",
			Title:           "Secret Title",
			Description:     "Secret Description",
		}, nil
	}

	jmMeta := &model.Meta{Path: "/jm", Hide: "^hidden$", HSub: true, Password: "pw", PSub: true}
	require.NoError(t, op.CreateMeta(jmMeta))

	// Hidden path -> 404 + noindex, ResolveSEO never called
	rec := env.do(http.MethodGet, "/jm/hidden")
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Equal(t, "noindex", rec.Header().Get("X-Robots-Tag"))
	require.Contains(t, rec.Body.String(), `<meta name="robots" content="noindex" />`)
	require.False(t, called)

	// Password-protected path -> 200 + noindex, zero metadata leak and no 301 redirect
	rec = env.do(http.MethodGet, "/jm/protected")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "noindex", rec.Header().Get("X-Robots-Tag"))
	require.Contains(t, rec.Body.String(), `<meta name="robots" content="noindex" />`)
	require.NotContains(t, rec.Body.String(), "Secret Title")
	require.NotContains(t, rec.Body.String(), "Secret Description")
	require.False(t, called)

	// Child metadata with empty Password/Hide must NOT shadow parent Hide or PSub password!
	require.NoError(t, op.CreateMeta(&model.Meta{Path: "/jm/hidden", Readme: "child readme"}))
	rec = env.do(http.MethodGet, "/jm/hidden")
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.False(t, called)

	require.NoError(t, op.CreateMeta(&model.Meta{Path: "/jm/open", Readme: "open note"}))
	require.NoError(t, op.CreateMeta(&model.Meta{Path: "/jm/work", Readme: "work note"}))
	rec = env.do(http.MethodGet, "/jm/open")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "noindex", rec.Header().Get("X-Robots-Tag"))
	require.False(t, called)

	// URL subpath prefix + guest.BasePath once parent password restriction is lifted
	jmMeta.Password = ""
	jmMeta.PSub = false
	require.NoError(t, op.UpdateMeta(jmMeta))
	conf.URL = &url.URL{Path: "/sub"}
	env.guest.BasePath = "/jm"
	require.NoError(t, op.UpdateUser(env.guest))
	env.jm.resolveFn = func(ctx context.Context, relPath string) (driver.SEOMeta, error) {
		return driver.SEOMeta{CanonicalRelPath: "/work", Title: "Public Work"}, nil
	}
	rec = env.do(http.MethodGet, "/sub/open")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `<link rel="canonical" href="https://openlist.example/sub/work" />`)

	// Disabled guest -> 200, no leak
	env.guest.Disabled = true
	require.NoError(t, op.UpdateUser(env.guest))
	called = false
	rec = env.do(http.MethodGet, "/sub/open")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Empty(t, rec.Header().Get("X-Robots-Tag"))
	require.False(t, called)
}
