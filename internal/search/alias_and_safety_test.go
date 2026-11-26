package search

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/alias"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/search/bleve"
	"github.com/OpenListTeam/OpenList/v4/internal/search/searcher"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	blevelib "github.com/blevesearch/bleve/v2"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestNilInstanceSafety(t *testing.T) {
	old := instance
	instance = nil
	t.Cleanup(func() { instance = old })

	require.ErrorIs(t, Del(context.Background(), "/any"), errs.SearchNotAvailable)
	require.ErrorIs(t, Clear(context.Background()), errs.SearchNotAvailable)
	require.Equal(t, searcher.Config{}, Config(context.Background()))
	require.ErrorIs(t, Index(context.Background(), "/a", &model.Object{Name: "x"}), errs.SearchNotAvailable)
	require.ErrorIs(t, BatchIndex(context.Background(), []ObjWithParent{{Parent: "/a", Obj: &model.Object{Name: "x"}}}), errs.SearchNotAvailable)

	// Update must return cleanly without panicking when instance == nil.
	Update(context.Background(), "/a", []model.Obj{&model.Object{Name: "x"}})
}

func TestBleveFederationRespectsParentScope(t *testing.T) {
	indexMapping := blevelib.NewIndexMapping()
	searchNodeMapping := blevelib.NewDocumentMapping()
	searchNodeMapping.AddFieldMappingsAt("is_dir", blevelib.NewBooleanFieldMapping())
	searchNodeMapping.AddFieldMappingsAt("parent", blevelib.NewTextFieldMapping())
	searchNodeMapping.AddFieldMappingsAt("name", blevelib.NewKeywordFieldMapping())
	indexMapping.AddDocumentMapping("SearchNode", searchNodeMapping)
	bIndex, err := blevelib.NewMemOnly(indexMapping)
	require.NoError(t, err)
	t.Cleanup(func() { _ = bIndex.Close() })

	batch := bIndex.NewBatch()
	require.NoError(t, batch.Index("1", model.SearchNode{Parent: "/Other", Name: "report.txt"}))
	require.NoError(t, batch.Index("2", model.SearchNode{Parent: "/Drive", Name: "report.txt"}))
	require.NoError(t, batch.Index("3", model.SearchNode{Parent: "/Cache", Name: "report.txt"})) // stale copy
	require.NoError(t, bIndex.Batch(batch))

	old := instance
	instance = &bleve.Bleve{BIndex: bIndex}
	t.Cleanup(func() { instance = old })

	cacheDrv := &localSearchStub{
		Storage: model.Storage{MountPath: "/Cache", Status: op.WORK},
		nodes:   []model.SearchNode{{Parent: "/sub", Name: "report.txt"}},
	}

	// Searching inside /Cache must NOT leak /Other or /Drive from Bleve!
	nodes, total, err := searchWithStorages(context.Background(), model.SearchReq{
		Parent:   "/Cache",
		Keywords: "report.txt",
		PageReq:  model.PageReq{Page: 1, PerPage: 10},
	}, nil, []driver.Driver{cacheDrv})
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	require.Equal(t, []model.SearchNode{{Parent: "/Cache/sub", Name: "report.txt"}}, nodes)

	// Searching inside /Other must ONLY return /Other/report.txt.
	nodes, total, err = searchWithStorages(context.Background(), model.SearchReq{
		Parent:   "/Other",
		Keywords: "report.txt",
		PageReq:  model.PageReq{Page: 1, PerPage: 10},
	}, nil, []driver.Driver{cacheDrv})
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	require.Equal(t, []model.SearchNode{{Parent: "/Other", Name: "report.txt"}}, nodes)

	// Searching "/" federates Bleve (/Other, /Drive) + live /Cache while suppressing stale /Cache entry.
	nodes, total, err = searchWithStorages(context.Background(), model.SearchReq{
		Parent:   "/",
		Keywords: "report.txt",
		PageReq:  model.PageReq{Page: 1, PerPage: 10},
	}, nil, []driver.Driver{cacheDrv})
	require.NoError(t, err)
	require.EqualValues(t, 3, total)
	require.ElementsMatch(t, []model.SearchNode{
		{Parent: "/Drive", Name: "report.txt"},
		{Parent: "/Other", Name: "report.txt"},
		{Parent: "/Cache/sub", Name: "report.txt"},
	}, nodes)
}

type aliasStub struct {
	driver.Driver
	model.Storage
	targets []driver.AliasTarget
}

func (a *aliasStub) GetStorage() *model.Storage         { return &a.Storage }
func (a *aliasStub) SetStorage(v model.Storage)         { a.Storage = v }
func (a *aliasStub) AliasTargets() []driver.AliasTarget { return a.targets }

func TestAliasCachedSearchMapsParentAndAccessPaths(t *testing.T) {
	old := instance
	instance = nil
	t.Cleanup(func() { instance = old })

	asmrDrv := &localSearchStub{
		Storage: model.Storage{MountPath: "/ASMR_DLSite", Status: op.WORK},
		nodes: []model.SearchNode{
			{
				Parent:      "/100",
				Name:        "RJ123",
				IsDir:       true,
				AccessPath:  "/tags/ASMR/RJ123",
				AccessPaths: []string{"/tags/ASMR/RJ123", "/tags/Voice/RJ123"},
			},
		},
	}
	jmDrv := &localSearchStub{
		Storage: model.Storage{MountPath: "/JMComic", Status: op.WORK},
		nodes: []model.SearchNode{
			{
				Parent:      "/所有漫画/2026",
				Name:        "JM42",
				IsDir:       true,
				AccessPath:  "/今日推荐/JM42",
				AccessPaths: []string{"/今日推荐/JM42", "/所有漫画/2026/JM42"},
			},
		},
	}
	driveDrv := &struct {
		driver.Driver
		model.Storage
	}{Storage: model.Storage{MountPath: "/Drive", Status: op.WORK}}
	_ = driveDrv

	multiAlias := &aliasStub{
		Storage: model.Storage{MountPath: "/Public", Status: op.WORK},
		targets: []driver.AliasTarget{
			{AliasSubPath: "/ASMR", BackingPath: "/ASMR_DLSite"},
			{AliasSubPath: "/JM", BackingPath: "/JMComic/所有漫画"},
			{AliasSubPath: "/Drive", BackingPath: "/Drive"},
		},
	}
	singleAlias := &aliasStub{
		Storage: model.Storage{MountPath: "/OnlyASMR", Status: op.WORK},
		targets: []driver.AliasTarget{
			{AliasSubPath: "/", BackingPath: "/ASMR_DLSite"},
		},
	}

	storages := []driver.Driver{asmrDrv, jmDrv, multiAlias, singleAlias}

	// Multi-root Alias maps /ASMR and /JM sub-mount properly.
	nodes, total, err := searchWithStorages(context.Background(), model.SearchReq{
		Parent:   "/Public",
		Keywords: "RJ123",
		PageReq:  model.PageReq{Page: 1, PerPage: 10},
	}, nil, storages)
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	require.Equal(t, []model.SearchNode{{
		Parent:      "/Public/ASMR/100",
		Name:        "RJ123",
		IsDir:       true,
		AccessPath:  "/Public/ASMR/tags/ASMR/RJ123",
		AccessPaths: []string{"/Public/ASMR/tags/ASMR/RJ123", "/Public/ASMR/tags/Voice/RJ123"},
	}}, nodes)

	// Sub-mount Alias (/Public/JM -> /JMComic/所有漫画) scopes to /所有漫画 and drops outside AccessPaths (/今日推荐).
	nodes, total, err = searchWithStorages(context.Background(), model.SearchReq{
		Parent:   "/Public/JM",
		Keywords: "JM42",
		PageReq:  model.PageReq{Page: 1, PerPage: 10},
	}, nil, storages)
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	require.Equal(t, []model.SearchNode{{
		Parent:      "/Public/JM/2026",
		Name:        "JM42",
		IsDir:       true,
		AccessPath:  "/Public/JM/2026/JM42",
		AccessPaths: []string{"/Public/JM/2026/JM42"},
	}}, nodes)

	// Single-root Alias maps directly to /OnlyASMR.
	nodes, total, err = searchWithStorages(context.Background(), model.SearchReq{
		Parent:   "/OnlyASMR/100",
		Keywords: "RJ123",
		PageReq:  model.PageReq{Page: 1, PerPage: 10},
	}, nil, storages)
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	require.Equal(t, "/OnlyASMR/100", nodes[0].Parent)

	// isPathBackedExclusively distinguishes mixed multi-root vs single-target subpath.
	require.False(t, isPathBackedExclusively("/Public", storages, isCachedSearcherDriver))
	require.False(t, isPathBackedExclusively("/Public/Drive", storages, isCachedSearcherDriver))
	require.True(t, isPathBackedExclusively("/Public/ASMR", storages, isCachedSearcherDriver))
	require.True(t, isPathBackedExclusively("/OnlyASMR", storages, isCachedSearcherDriver))

	// Cycle guard on AliasTargetProvider.
	cycA := &aliasStub{
		Storage: model.Storage{MountPath: "/CycA", Status: op.WORK},
		targets: []driver.AliasTarget{{AliasSubPath: "/", BackingPath: "/CycB"}},
	}
	cycB := &aliasStub{
		Storage: model.Storage{MountPath: "/CycB", Status: op.WORK},
		targets: []driver.AliasTarget{{AliasSubPath: "/", BackingPath: "/CycA"}},
	}
	require.False(t, isPathBackedExclusively("/CycA", []driver.Driver{cycA, cycB}, isCachedSearcherDriver))
	require.Empty(t, collectCachedSearchSources([]driver.Driver{cycA, cycB}))

	// DisableIndex or IgnorePaths prevents CachedSearcher exposure via Alias.
	hasAliasPrefix := func(sources []cachedSearchSource, prefix string) bool {
		for _, s := range sources {
			if s.publicPrefix == prefix {
				return true
			}
		}
		return false
	}
	multiAlias.DisableIndex = true
	require.False(t, hasAliasPrefix(collectCachedSearchSources([]driver.Driver{asmrDrv, multiAlias}), "/Public/ASMR"))
	multiAlias.DisableIndex = false
	asmrDrv.DisableIndex = true
	require.Empty(t, collectCachedSearchSources([]driver.Driver{asmrDrv, multiAlias}))
	asmrDrv.DisableIndex = false

	priorIgnore := conf.SlicesMap[conf.IgnorePaths]
	conf.SlicesMap[conf.IgnorePaths] = []string{"/Public/ASMR"}
	t.Cleanup(func() { conf.SlicesMap[conf.IgnorePaths] = priorIgnore })
	require.False(t, hasAliasPrefix(collectCachedSearchSources([]driver.Driver{asmrDrv, multiAlias}), "/Public/ASMR"))
}

const (
	walkableFakeDriverName = "SearchWalkableFake"
	cachedFakeDriverName   = "SearchCachedFake"
)

var (
	searchTestEnvOnce sync.Once
	searchFakeMu      sync.RWMutex
	searchFakeTrees   = map[string]map[string][]model.Obj{}
	searchFakeSeq     uint64
)

type walkableFakeDriver struct {
	model.Storage
	addition driver.RootPath
}

func (d *walkableFakeDriver) Config() driver.Config {
	return driver.Config{Name: walkableFakeDriverName, NoCache: true, DefaultRoot: "/"}
}
func (d *walkableFakeDriver) GetAddition() driver.Additional { return &d.addition }
func (d *walkableFakeDriver) Init(ctx context.Context) error { return nil }
func (d *walkableFakeDriver) Drop(ctx context.Context) error { return nil }
func (d *walkableFakeDriver) GetRoot(ctx context.Context) (model.Obj, error) {
	return &model.Object{Name: "root", Path: "/", IsFolder: true}, nil
}
func (d *walkableFakeDriver) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	searchFakeMu.RLock()
	defer searchFakeMu.RUnlock()
	tree := searchFakeTrees[d.GetStorage().MountPath]
	return tree[dir.GetPath()], nil
}
func (d *walkableFakeDriver) Link(ctx context.Context, file model.Obj, args model.LinkArgs) (*model.Link, error) {
	return nil, errs.NotImplement
}

type cachedFakeDriver struct {
	walkableFakeDriver
	searchNodes []model.SearchNode
}

func (d *cachedFakeDriver) Config() driver.Config {
	return driver.Config{Name: cachedFakeDriverName, NoCache: true, DefaultRoot: "/"}
}
func (d *cachedFakeDriver) SearchCached(ctx context.Context, req model.SearchReq, emit func(model.SearchNode) error) error {
	for _, n := range d.searchNodes {
		if driver.CachedSearchMatch(req, n) {
			if err := emit(n); err != nil {
				return err
			}
		}
	}
	return nil
}
func (d *cachedFakeDriver) ListCached(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	return d.List(ctx, dir, args)
}

var _ driver.CachedSearcher = (*cachedFakeDriver)(nil)
var _ driver.CachedTree = (*cachedFakeDriver)(nil)

type recordingSearcher struct {
	mu          sync.Mutex
	autoUpdate  bool
	indexed     []model.SearchNode
	delPrefixes []string
	existing    map[string][]model.SearchNode
}

func (r *recordingSearcher) Config() searcher.Config {
	return searcher.Config{Name: "recording", AutoUpdate: r.autoUpdate}
}
func (r *recordingSearcher) Search(ctx context.Context, req model.SearchReq) ([]model.SearchNode, int64, error) {
	return nil, 0, nil
}
func (r *recordingSearcher) Index(ctx context.Context, node model.SearchNode) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.indexed = append(r.indexed, node)
	return nil
}
func (r *recordingSearcher) BatchIndex(ctx context.Context, nodes []model.SearchNode) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.indexed = append(r.indexed, nodes...)
	return nil
}
func (r *recordingSearcher) Get(ctx context.Context, parent string) ([]model.SearchNode, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.existing[parent], nil
}
func (r *recordingSearcher) Del(ctx context.Context, prefix string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.delPrefixes = append(r.delPrefixes, prefix)
	return nil
}
func (r *recordingSearcher) Release(ctx context.Context) error { return nil }
func (r *recordingSearcher) Clear(ctx context.Context) error   { return nil }

func ensureSearchOPTestEnv(t *testing.T) {
	t.Helper()
	searchTestEnvOnce.Do(func() {
		dB, err := gorm.Open(sqlite.Open("file:search_alias_test?mode=memory&cache=shared"), &gorm.Config{})
		if err != nil {
			panic(err)
		}
		conf.Conf = conf.DefaultConfig("data")
		db.Init(dB)
		if _, err := db.GetUserByRole(model.ADMIN); err != nil {
			_ = db.CreateUser(&model.User{Username: "admin", Role: model.ADMIN, BasePath: "/"})
		}
		op.RegisterDriver(func() driver.Driver { return &walkableFakeDriver{} })
		op.RegisterDriver(func() driver.Driver { return &cachedFakeDriver{} })
		op.RegisterDriver(func() driver.Driver { return &alias.Alias{} })
	})
}

func TestBuildIndexAndUpdateWithCachedSearcherNestedMountsAndAlias(t *testing.T) {
	ensureSearchOPTestEnv(t)
	seq := atomic.AddUint64(&searchFakeSeq, 1)

	cacheMount := fmt.Sprintf("/bi-cache-%d", seq)
	nestedMount := cacheMount + "/nested"
	driveMount := fmt.Sprintf("/bi-drive-%d", seq)
	publicMount := fmt.Sprintf("/bi-public-%d", seq)

	searchFakeMu.Lock()
	searchFakeTrees[cacheMount] = map[string][]model.Obj{
		"/": {&model.Object{Name: "cached_item.mp3", Path: "/cached_item.mp3"}},
	}
	searchFakeTrees[nestedMount] = map[string][]model.Obj{
		"/": {&model.Object{Name: "nested_file.txt", Path: "/nested_file.txt"}},
	}
	searchFakeTrees[driveMount] = map[string][]model.Obj{
		"/": {&model.Object{Name: "drive_doc.txt", Path: "/drive_doc.txt"}},
	}
	searchFakeMu.Unlock()
	t.Cleanup(func() {
		searchFakeMu.Lock()
		delete(searchFakeTrees, cacheMount)
		delete(searchFakeTrees, nestedMount)
		delete(searchFakeTrees, driveMount)
		searchFakeMu.Unlock()
	})

	createStorage := func(s model.Storage) {
		id, err := op.CreateStorage(context.Background(), s)
		require.NoError(t, err)
		t.Cleanup(func() { _ = op.DeleteStorageById(context.Background(), id) })
	}

	createStorage(model.Storage{Driver: cachedFakeDriverName, MountPath: cacheMount, Addition: `{}`})
	createStorage(model.Storage{Driver: walkableFakeDriverName, MountPath: nestedMount, Addition: `{}`})
	createStorage(model.Storage{Driver: walkableFakeDriverName, MountPath: driveMount, Addition: `{}`})
	aliasAdd, err := json.Marshal(alias.Addition{Paths: fmt.Sprintf("ASMR:%s\nDrive:%s", cacheMount, driveMount)})
	require.NoError(t, err)
	createStorage(model.Storage{Driver: "Alias", MountPath: publicMount, Addition: string(aliasAdd)})

	// Available returns true for Alias pointing to CachedSearcher when instance == nil.
	oldInst := currentInstance()
	setInstance(nil)
	t.Cleanup(func() { setInstance(oldInst) })
	require.True(t, Available(publicMount))
	require.True(t, Available(publicMount+"/ASMR"))
	require.False(t, Available(publicMount+"/Drive"))

	rec := &recordingSearcher{autoUpdate: true}
	setInstance(rec)

	require.NoError(t, BuildIndex(context.Background(), []string{"/"}, nil, -1, false))

	rec.mu.Lock()
	delPrefixes := append([]string(nil), rec.delPrefixes...)
	indexed := append([]model.SearchNode(nil), rec.indexed...)
	rec.mu.Unlock()

	// Stale index entries under both direct CachedSearcher and Alias-backed CachedSearcher must be deleted.
	require.Contains(t, delPrefixes, cacheMount)
	require.Contains(t, delPrefixes, publicMount+"/ASMR")

	indexedPaths := make([]string, 0, len(indexed))
	for _, n := range indexed {
		indexedPaths = append(indexedPaths, n.Parent+"/"+n.Name)
	}
	// CachedSearcher's own files and Alias/ASMR must NOT be indexed; nested mount and Alias/Drive MUST be indexed!
	require.NotContains(t, indexedPaths, cacheMount+"/cached_item.mp3")
	require.NotContains(t, indexedPaths, publicMount+"/ASMR/cached_item.mp3")
	require.Contains(t, indexedPaths, nestedMount+"/nested_file.txt")
	require.Contains(t, indexedPaths, driveMount+"/drive_doc.txt")
	require.Contains(t, indexedPaths, publicMount+"/Drive/drive_doc.txt")

	// Index, BatchIndex, and Update skip CachedSearcher / CachedTree paths (direct and via Alias).
	rec.mu.Lock()
	rec.indexed = nil
	rec.mu.Unlock()
	WriteProgress(&model.IndexProgress{IsDone: true, LastDoneTime: func() *time.Time { now := time.Now(); return &now }()})
	require.NoError(t, op.SaveSettingItem(&model.SettingItem{Key: conf.AutoUpdateIndex, Value: "true", Type: conf.TypeBool}))
	_ = setting.GetBool(conf.AutoUpdateIndex)

	require.NoError(t, Index(context.Background(), cacheMount, &model.Object{Name: "a.mp3"}))
	require.NoError(t, Index(context.Background(), publicMount+"/ASMR", &model.Object{Name: "b.mp3"}))
	require.NoError(t, BatchIndex(context.Background(), []ObjWithParent{
		{Parent: cacheMount, Obj: &model.Object{Name: "c.mp3"}},
		{Parent: publicMount + "/ASMR", Obj: &model.Object{Name: "d.mp3"}},
		{Parent: publicMount + "/Drive", Obj: &model.Object{Name: "e.txt"}},
	}))
	Update(context.Background(), cacheMount, []model.Obj{&model.Object{Name: "f.mp3"}})
	Update(context.Background(), publicMount+"/ASMR", []model.Obj{&model.Object{Name: "g.mp3"}})

	rec.mu.Lock()
	defer rec.mu.Unlock()
	require.Equal(t, []model.SearchNode{{Parent: publicMount + "/Drive", Name: "e.txt"}}, rec.indexed)
}
