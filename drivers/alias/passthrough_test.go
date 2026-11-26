package alias

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/stretchr/testify/require"
)

const passthroughFakeDriverName = "AliasPassthroughFake"

var (
	passthroughRegisterOnce sync.Once
	passthroughMu           sync.RWMutex
	passthroughFixtures     = map[string]*passthroughFakeData{}
	passthroughSeq          uint64
)

type passthroughFakeData struct {
	get     map[string]model.Obj
	reader  map[string]*model.ReaderInfo
	dirInfo map[string]*driver.DirInfo
	seo     map[string]driver.SEOMeta
}

type passthroughFakeDriver struct {
	model.Storage
	addition driver.RootPath
	data     *passthroughFakeData
}

func (d *passthroughFakeDriver) Config() driver.Config {
	return driver.Config{
		Name:        passthroughFakeDriverName,
		NoCache:     true,
		LocalSort:   true,
		DefaultRoot: "/",
	}
}

func (d *passthroughFakeDriver) GetAddition() driver.Additional { return &d.addition }

func (d *passthroughFakeDriver) Init(ctx context.Context) error {
	passthroughMu.RLock()
	defer passthroughMu.RUnlock()
	data, ok := passthroughFixtures[d.GetStorage().MountPath]
	if !ok {
		return fmt.Errorf("missing passthrough fixture for %s", d.GetStorage().MountPath)
	}
	d.data = data
	return nil
}

func (d *passthroughFakeDriver) Drop(ctx context.Context) error {
	d.data = nil
	return nil
}

func (d *passthroughFakeDriver) GetRoot(ctx context.Context) (model.Obj, error) {
	return &model.Object{Name: "root", Path: "/", IsFolder: true, Modified: testModTime}, nil
}

func (d *passthroughFakeDriver) Get(ctx context.Context, path string) (model.Obj, error) {
	if obj, ok := d.data.get[path]; ok {
		return obj, nil
	}
	return nil, errs.ObjectNotFound
}

func (d *passthroughFakeDriver) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	return nil, nil
}

func (d *passthroughFakeDriver) Link(ctx context.Context, file model.Obj, args model.LinkArgs) (*model.Link, error) {
	return nil, errs.NotImplement
}

func (d *passthroughFakeDriver) DirectoryReader(ctx context.Context, actualPath string) (*model.ReaderInfo, error) {
	if info, ok := d.data.reader[actualPath]; ok {
		return info, nil
	}
	return nil, errs.ObjectNotFound
}

func (d *passthroughFakeDriver) DirInfo(ctx context.Context, actualPath string) (*driver.DirInfo, error) {
	if d.data.dirInfo != nil {
		if info, ok := d.data.dirInfo[actualPath]; ok {
			return info.Clone(), nil
		}
	}
	return nil, nil
}

func (d *passthroughFakeDriver) ResolveSEO(ctx context.Context, relPath string) (driver.SEOMeta, error) {
	if meta, ok := d.data.seo[relPath]; ok {
		return meta, nil
	}
	return driver.SEOMeta{NotFound: true}, nil
}

var _ driver.Driver = (*passthroughFakeDriver)(nil)
var _ driver.ReaderDirectory = (*passthroughFakeDriver)(nil)
var _ driver.DirInfoProvider = (*passthroughFakeDriver)(nil)
var _ driver.SEOResolver = (*passthroughFakeDriver)(nil)

func ensurePassthroughTestEnv(t *testing.T) {
	t.Helper()
	ensureAliasTestEnv(t)
	passthroughRegisterOnce.Do(func() {
		op.RegisterDriver(func() driver.Driver {
			return &passthroughFakeDriver{}
		})
	})
}

func createPassthroughBackend(t *testing.T, mount string, data *passthroughFakeData) uint {
	t.Helper()
	passthroughMu.Lock()
	passthroughFixtures[mount] = data
	passthroughMu.Unlock()
	t.Cleanup(func() {
		passthroughMu.Lock()
		delete(passthroughFixtures, mount)
		passthroughMu.Unlock()
	})
	id, err := op.CreateStorage(context.Background(), model.Storage{
		Driver:    passthroughFakeDriverName,
		MountPath: mount,
		Addition:  `{}`,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = op.DeleteStorageById(context.Background(), id)
	})
	return id
}

func createAliasStorage(t *testing.T, mount, paths string) *Alias {
	t.Helper()
	addition, err := json.Marshal(Addition{Paths: paths})
	require.NoError(t, err)
	id, err := op.CreateStorage(context.Background(), model.Storage{
		Driver:    "Alias",
		MountPath: mount,
		Addition:  string(addition),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = op.DeleteStorageById(context.Background(), id)
	})
	s, _, err := op.GetStorageAndActualPath(mount)
	require.NoError(t, err)
	return s.(*Alias)
}

func TestAliasTargetsSingleAndMultiRoot(t *testing.T) {
	ensurePassthroughTestEnv(t)
	seq := atomic.AddUint64(&passthroughSeq, 1)

	single := createAliasStorage(t, fmt.Sprintf("/pt-single-%d", seq), "root:/ASMR_DLSite//")
	require.Equal(t, []driver.AliasTarget{
		{AliasSubPath: "/", BackingPath: "/ASMR_DLSite"},
	}, single.AliasTargets())

	multi := createAliasStorage(t, fmt.Sprintf("/pt-multi-%d", seq), "ASMR:/ASMR_DLSite/\nJM:/JMComic/所有漫画/\nJM:/JMComic_Mirror")
	require.Equal(t, []driver.AliasTarget{
		{AliasSubPath: "/ASMR", BackingPath: "/ASMR_DLSite"},
		{AliasSubPath: "/JM", BackingPath: "/JMComic/所有漫画"},
		{AliasSubPath: "/JM", BackingPath: "/JMComic_Mirror"},
	}, multi.AliasTargets())
}

func TestAliasDirectoryReaderPassthroughAndCycleGuard(t *testing.T) {
	ensurePassthroughTestEnv(t)
	seq := atomic.AddUint64(&passthroughSeq, 1)

	jmMount := fmt.Sprintf("/pt-jm-%d", seq)
	createPassthroughBackend(t, jmMount, &passthroughFakeData{
		get: map[string]model.Obj{
			"/所有漫画/2026/JM42": newFakeDir("/所有漫画/2026/JM42", 0),
		},
		reader: map[string]*model.ReaderInfo{
			"/所有漫画/2026/JM42": {Kind: "jmcomic", Mode: "client", AlbumID: "42"},
		},
	})

	plainFixture := setupAliasFixture(t,
		&fakeThumbData{
			get: map[string]model.Obj{"/plain": newFakeDir("/plain", 0)},
		},
		&fakeThumbData{get: map[string]model.Obj{}},
		false, false,
	)

	multiMount := fmt.Sprintf("/pt-reader-multi-%d", seq)
	multiAlias := createAliasStorage(t, multiMount, fmt.Sprintf("JM:%s/所有漫画\nPlain:%s", jmMount, plainFixture.aliasMount))

	// Virtual multi-root "/" has no reader and must return nil, nil instead of ObjectNotFound.
	info, err := multiAlias.DirectoryReader(context.Background(), "/")
	require.NoError(t, err)
	require.Nil(t, info)

	// Backing ReaderDirectory delegates cleanly.
	info, err = multiAlias.DirectoryReader(context.Background(), "/JM/2026/JM42")
	require.NoError(t, err)
	require.Equal(t, &model.ReaderInfo{Kind: "jmcomic", Mode: "client", AlbumID: "42"}, info)

	// Backing without ReaderDirectory returns nil, nil.
	info, err = multiAlias.DirectoryReader(context.Background(), "/Plain/plain")
	require.NoError(t, err)
	require.Nil(t, info)

	// Missing path propagates ObjectNotFound.
	_, err = multiAlias.DirectoryReader(context.Background(), "/JM/2026/missing")
	require.ErrorIs(t, err, errs.ObjectNotFound)

	// Chained Alias within depth 4 succeeds; exceeding depth 4 returns nil, nil.
	hop1 := createAliasStorage(t, fmt.Sprintf("/pt-hop1-%d", seq), "root:"+multiMount)
	hop2 := createAliasStorage(t, fmt.Sprintf("/pt-hop2-%d", seq), "root:"+hop1.MountPath)
	hop3 := createAliasStorage(t, fmt.Sprintf("/pt-hop3-%d", seq), "root:"+hop2.MountPath)
	info, err = hop3.DirectoryReader(context.Background(), "/JM/2026/JM42")
	require.NoError(t, err)
	require.Equal(t, "42", info.AlbumID)

	hop4 := createAliasStorage(t, fmt.Sprintf("/pt-hop4-%d", seq), "root:"+hop3.MountPath)
	info, err = hop4.DirectoryReader(context.Background(), "/JM/2026/JM42")
	require.NoError(t, err)
	require.Nil(t, info)

	// Self-referencing Alias must not loop infinitely.
	selfMount := fmt.Sprintf("/pt-self-%d", seq)
	selfAlias := createAliasStorage(t, selfMount, "root:"+selfMount)
	_, err = selfAlias.DirectoryReader(context.Background(), "/anything")
	require.ErrorIs(t, err, errs.ObjectNotFound)
}

func TestAliasResolveSEOPassthrough(t *testing.T) {
	ensurePassthroughTestEnv(t)
	seq := atomic.AddUint64(&passthroughSeq, 1)

	jmMount := fmt.Sprintf("/pt-seo-jm-%d", seq)
	createPassthroughBackend(t, jmMount, &passthroughFakeData{
		seo: map[string]driver.SEOMeta{
			"/所有漫画/2026/JM42": {
				CanonicalRelPath: "/所有漫画/2026/JM42",
				Title:            "JM42 Title",
				Description:      "desc",
				Image:            "https://example.com/42.jpg",
			},
			"/所有漫画/2026/JM42-old": {
				RedirectRelPath: "/所有漫画/2026/JM42",
			},
			"/今日推荐/JM42": {
				NoIndex:          true,
				CanonicalRelPath: "/所有漫画/2026/JM42",
				Title:            "JM42 Title",
			},
		},
	})

	// Same-name key/mount test (key "same" -> "/same") and sub-mount ("JM" -> jmMount+"/所有漫画").
	sameMount := "/same"
	createPassthroughBackend(t, sameMount, &passthroughFakeData{
		seo: map[string]driver.SEOMeta{
			"/work": {
				CanonicalRelPath: "/work",
				Title:            "SameNameWork",
			},
		},
	})

	// Multi-root Alias exposing /JM -> jmMount/所有漫画, /Today -> jmMount/今日推荐, /same -> /same.
	pubMount := fmt.Sprintf("/Public-%d", seq)
	pubAlias := createAliasStorage(t, pubMount, fmt.Sprintf("JM:%s/所有漫画\nToday:%s/今日推荐\nsame:%s", jmMount, jmMount, sameMount))

	// Multi-root "/" returns Title from mount base.
	meta, err := pubAlias.ResolveSEO(context.Background(), "/")
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("Public-%d", seq), meta.Title)
	require.False(t, meta.NotFound)

	// Canonical path is remapped to Alias-relative path.
	meta, err = pubAlias.ResolveSEO(context.Background(), "/JM/2026/JM42")
	require.NoError(t, err)
	require.Equal(t, "/JM/2026/JM42", meta.CanonicalRelPath)
	require.Equal(t, "JM42 Title", meta.Title)
	require.Equal(t, "https://example.com/42.jpg", meta.Image)

	// Redirect path is remapped to Alias-relative path.
	meta, err = pubAlias.ResolveSEO(context.Background(), "/JM/2026/JM42-old")
	require.NoError(t, err)
	require.Equal(t, "/JM/2026/JM42", meta.RedirectRelPath)

	// Canonical path outside a single-target sub-mount must be cleared if uncovered,
	// whereas when covered by another root on the same multi-root Alias, rawPathToAliasPathMatched maps it!
	meta, err = pubAlias.ResolveSEO(context.Background(), "/Today/JM42")
	require.NoError(t, err)
	require.True(t, meta.NoIndex)
	require.Equal(t, "/JM/2026/JM42", meta.CanonicalRelPath)

	// Single-root Alias exposing only /今日推荐 clears uncovered canonical pointing to /所有漫画.
	todayOnly := createAliasStorage(t, fmt.Sprintf("/pt-today-%d", seq), "root:"+jmMount+"/今日推荐")
	meta, err = todayOnly.ResolveSEO(context.Background(), "/JM42")
	require.NoError(t, err)
	require.True(t, meta.NoIndex)
	require.Empty(t, meta.CanonicalRelPath)

	// Same-name key/mount ("same:/same") still resolves ResolvePublicPath & ResolveSEO properly.
	meta, err = pubAlias.ResolveSEO(context.Background(), "/same/work")
	require.NoError(t, err)
	require.Equal(t, "/same/work", meta.CanonicalRelPath)
	pubPath, covered := pubAlias.ResolvePublicPath("/same/work")
	require.True(t, covered)
	require.Equal(t, pubMount+"/same/work", pubPath)

	// Missing path and unknown root key return NotFound.
	meta, err = pubAlias.ResolveSEO(context.Background(), "/JM/missing")
	require.NoError(t, err)
	require.True(t, meta.NotFound)

	meta, err = pubAlias.ResolveSEO(context.Background(), "/UnknownKey/x")
	require.NoError(t, err)
	require.True(t, meta.NotFound)

	// Cycle guard: Alias A -> Alias B -> Alias A returns NotFound cleanly.
	cycA := fmt.Sprintf("/pt-cycA-%d", seq)
	cycB := fmt.Sprintf("/pt-cycB-%d", seq)
	aliasA := createAliasStorage(t, cycA, "root:"+cycB)
	_ = createAliasStorage(t, cycB, "root:"+cycA)
	meta, err = aliasA.ResolveSEO(context.Background(), "/loop")
	require.NoError(t, err)
	require.True(t, meta.NotFound)
}

func TestAliasDirInfoAndProviderResolverPassthrough(t *testing.T) {
	ensurePassthroughTestEnv(t)
	seq := atomic.AddUint64(&passthroughSeq, 1)

	galMount := fmt.Sprintf("/pt-gal-%d", seq)
	createPassthroughBackend(t, galMount, &passthroughFakeData{
		get: map[string]model.Obj{
			"/ADV/Work1": newFakeDir("/ADV/Work1", 0),
		},
		dirInfo: map[string]*driver.DirInfo{
			"/ADV/Work1": {
				SourceNote:       "gal source",
				ArchivePasswords: []string{"pw1"},
				Cover:            "cover.png",
			},
		},
	})

	addition, err := json.Marshal(Addition{
		Paths:               "Gal:" + galMount + "/ADV",
		ProviderPassThrough: true,
	})
	require.NoError(t, err)
	aliasMount := fmt.Sprintf("/pt-gal-alias-%d", seq)
	id, err := op.CreateStorage(context.Background(), model.Storage{
		Driver:    "Alias",
		MountPath: aliasMount,
		Addition:  string(addition),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = op.DeleteStorageById(context.Background(), id) })

	s, _, err := op.GetStorageAndActualPath(aliasMount)
	require.NoError(t, err)
	al := s.(*Alias)

	di, err := al.DirInfo(context.Background(), "/Work1")
	require.NoError(t, err)
	require.Equal(t, &driver.DirInfo{
		SourceNote:       "gal source",
		ArchivePasswords: []string{"pw1"},
		Cover:            "cover.png",
	}, di)
	require.Equal(t, passthroughFakeDriverName, al.ResolveProvider(context.Background(), "/Work1"))

	al.ProviderPassThrough = false
	require.Empty(t, al.ResolveProvider(context.Background(), "/Work1"))
}
