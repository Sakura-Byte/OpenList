package op

import (
	stdpath "path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/pkg/singleflight"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/OpenListTeam/go-cache"
	"github.com/pkg/errors"
	"gorm.io/gorm"
)

var metaCache = cache.NewMemCache(cache.WithShards[*model.Meta](2))
var metaSnapshotMu sync.Mutex
var metaSnapshot []model.Meta
var metaSnapshotLoaded bool
var metaSnapshotDB *gorm.DB

// Coordinate invalidation with cache fills from reads that started before a save.
var metaCacheMu sync.Mutex
var metaCacheGeneration uint64
var metaCacheDB *gorm.DB

func invalidateMetaCache(paths ...string) {
	metaSnapshotMu.Lock()
	metaSnapshot = nil
	metaSnapshotLoaded = false
	metaSnapshotDB = nil
	metaSnapshotMu.Unlock()
	metaCacheMu.Lock()
	defer metaCacheMu.Unlock()
	metaCacheGeneration++
	metaCache.Del(paths...)
	for _, path := range paths {
		metaG.Forget(path)
	}
}

func invalidateAllMetaCache() {
	metaSnapshotMu.Lock()
	metaSnapshot = nil
	metaSnapshotLoaded = false
	metaSnapshotDB = nil
	metaSnapshotMu.Unlock()
	metaCacheMu.Lock()
	defer metaCacheMu.Unlock()
	metaCacheGeneration++
	metaCache.Clear()
	metaCacheDB = nil
}

// Coalesce concurrent reads; invalidation forgets calls started before a save.
var metaG singleflight.Group[*model.Meta]

func cleanArchivePasswords(pws []string) []string {
	if len(pws) == 0 {
		return nil
	}
	out := make([]string, 0, len(pws))
	seen := make(map[string]struct{}, len(pws))
	for _, pw := range pws {
		pw = strings.TrimSpace(pw)
		if pw == "" {
			continue
		}
		if _, exists := seen[pw]; exists {
			continue
		}
		seen[pw] = struct{}{}
		out = append(out, pw)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func GetNearestMeta(path string) (*model.Meta, error) {
	return getNearestMeta(utils.FixAndCleanPath(path))
}

func getNearestMeta(reqPath string) (*model.Meta, error) {
	metas, err := getMetaSnapshot()
	if err != nil {
		return nil, err
	}

	type ancEntry struct {
		meta      model.Meta
		cleanPath string
		isExact   bool
	}

	var ancMetas []ancEntry
	cur := reqPath
	for {
		var exactMatch *model.Meta
		var ciMatch *model.Meta
		for i := range metas {
			mp := utils.FixAndCleanPath(metas[i].Path)
			if mp == cur {
				exactMatch = &metas[i]
			}
			if strings.EqualFold(mp, cur) {
				if ciMatch != nil {
					return nil, errors.Errorf("multiple metas match %q case-insensitively", cur)
				}
				ciMatch = &metas[i]
			}
		}
		chosen := exactMatch
		if chosen == nil {
			chosen = ciMatch
		}
		if chosen != nil {
			cleanChosen := utils.FixAndCleanPath(chosen.Path)
			ancMetas = append(ancMetas, ancEntry{
				meta:      *chosen,
				cleanPath: cleanChosen,
				isExact:   strings.EqualFold(cleanChosen, reqPath),
			})
		}
		if cur == "/" {
			break
		}
		cur = stdpath.Dir(cur)
	}

	if len(ancMetas) == 0 {
		return nil, errs.MetaNotFound
	}

	nearest := ancMetas[0]
	resolved := &model.Meta{
		ID:   nearest.meta.ID,
		Path: nearest.meta.Path,
	}

	var (
		gotPassword         bool
		gotReadUsers        bool
		gotWriteUsers       bool
		gotWrite            bool
		gotHeader           bool
		stoppedHeader       bool
		gotReadme           bool
		stoppedReadme       bool
		gotSourceNote       bool
		gotArchivePasswords bool
		coveringHides       []string
		anySubHide          bool
	)

	for idx, entry := range ancMetas {
		m := entry.meta
		isExact := entry.isExact
		pws := cleanArchivePasswords(m.ArchivePasswords)

		if !gotPassword && m.Password != "" && (isExact || m.PSub) {
			resolved.Password = m.Password
			resolved.PSub = m.PSub
			gotPassword = true
		}
		if !gotReadUsers && len(m.ReadUsers) > 0 && (isExact || m.ReadUsersSub) {
			resolved.ReadUsers = slices.Clone(m.ReadUsers)
			resolved.ReadUsersSub = m.ReadUsersSub
			gotReadUsers = true
		}
		if !gotWriteUsers && len(m.WriteUsers) > 0 && (isExact || m.WriteUsersSub) {
			resolved.WriteUsers = slices.Clone(m.WriteUsers)
			resolved.WriteUsersSub = m.WriteUsersSub
			gotWriteUsers = true
		}
		if m.Write && (isExact || m.WSub) {
			if !gotWrite {
				resolved.Write = true
				resolved.WSub = m.WSub
				gotWrite = true
			} else if m.WSub {
				resolved.WSub = true
			}
		}

		if !gotHeader && !stoppedHeader {
			if m.Header != "" && (isExact || m.HeaderSub) {
				resolved.Header = m.Header
				resolved.HeaderSub = m.HeaderSub
				if isExact && m.StopHeader {
					resolved.StopHeader = true
				}
				gotHeader = true
			} else if m.StopHeader {
				resolved.StopHeader = true
				stoppedHeader = true
			}
		}

		if !gotReadme && !stoppedReadme {
			if m.Readme != "" && (isExact || m.RSub) {
				resolved.Readme = m.Readme
				resolved.RSub = m.RSub
				if isExact && m.StopReadme {
					resolved.StopReadme = true
				}
				gotReadme = true
			} else if m.StopReadme {
				resolved.StopReadme = true
				stoppedReadme = true
			}
		}

		if !gotSourceNote && m.SourceNote != "" && (isExact || m.SourceSub) {
			resolved.SourceNote = m.SourceNote
			resolved.SourceSub = m.SourceSub
			gotSourceNote = true
		}

		if !gotArchivePasswords && len(pws) > 0 && (isExact || m.ArchivePasswordsSub) {
			resolved.ArchivePasswords = pws
			resolved.ArchivePasswordsSub = m.ArchivePasswordsSub
			gotArchivePasswords = true
		}

		if m.Hide != "" {
			resolved.HideRules = append(resolved.HideRules, model.HideRule{
				Path: entry.cleanPath,
				Hide: m.Hide,
				HSub: m.HSub,
			})
			if isExact || m.HSub {
				coveringHides = append(coveringHides, m.Hide)
				if idx > 0 || m.HSub {
					anySubHide = true
				}
			}
		}
	}

	if len(coveringHides) > 0 {
		resolved.Hide = strings.Join(coveringHides, "\n")
		resolved.HSub = anySubHide
	}

	return resolved, nil
}

func getMetaSnapshot() ([]model.Meta, error) {
	metaSnapshotMu.Lock()
	defer metaSnapshotMu.Unlock()
	currentDB := db.GetDb()
	if currentDB == nil {
		return nil, errs.MetaNotFound
	}
	if metaSnapshotLoaded && metaSnapshotDB == currentDB {
		return metaSnapshot, nil
	}
	metas, err := db.GetAllMetas()
	if err != nil {
		return nil, err
	}
	for i := range metas {
		metas[i].ArchivePasswords = cleanArchivePasswords(metas[i].ArchivePasswords)
	}
	metaSnapshot = metas
	metaSnapshotLoaded = true
	metaSnapshotDB = currentDB
	return metaSnapshot, nil
}

func ensureMetaCacheDB() {
	currentDB := db.GetDb()
	metaCacheMu.Lock()
	if metaCacheDB != currentDB {
		metaCacheGeneration++
		metaCache.Clear()
		metaCacheDB = currentDB
	}
	metaCacheMu.Unlock()
}

func GetMetaByPath(path string) (*model.Meta, error) {
	return getMetaByPath(utils.FixAndCleanPath(path))
}
func getMetaByPath(path string) (*model.Meta, error) {
	ensureMetaCacheDB()
	meta, ok := metaCache.Get(path)
	if ok {
		if meta == nil {
			return meta, errs.MetaNotFound
		}
		return meta, nil
	}
	meta, err, _ := metaG.Do(path, func() (*model.Meta, error) {
		metaCacheMu.Lock()
		generation := metaCacheGeneration
		metaCacheMu.Unlock()
		_meta, err := db.GetMetaByPath(path)
		metaCacheMu.Lock()
		defer metaCacheMu.Unlock()
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				if generation == metaCacheGeneration {
					metaCache.Set(path, nil)
				}
				return nil, errs.MetaNotFound
			}
			return nil, err
		}
		_meta.ArchivePasswords = cleanArchivePasswords(_meta.ArchivePasswords)
		if generation == metaCacheGeneration {
			metaCache.Set(path, _meta, cache.WithEx[*model.Meta](time.Hour))
		}
		return _meta, nil
	})
	return meta, err
}

func DeleteMetaById(id uint) error {
	old, err := db.GetMetaById(id)
	if err != nil {
		return err
	}
	if err := db.DeleteMetaById(id); err != nil {
		return err
	}
	invalidateMetaCache(old.Path)
	return nil
}

func UpdateMeta(u *model.Meta) error {
	u.Path = utils.FixAndCleanPath(u.Path)
	u.ArchivePasswords = cleanArchivePasswords(u.ArchivePasswords)
	old, err := db.GetMetaById(u.ID)
	if err != nil {
		return err
	}
	if err := db.UpdateMeta(u); err != nil {
		return err
	}
	invalidateMetaCache(old.Path, u.Path)
	return nil
}

func CreateMeta(u *model.Meta) error {
	u.Path = utils.FixAndCleanPath(u.Path)
	u.ArchivePasswords = cleanArchivePasswords(u.ArchivePasswords)
	if err := db.CreateMeta(u); err != nil {
		return err
	}
	invalidateMetaCache(u.Path)
	return nil
}

func UpdateMetasGrid(metas []model.MetaGridUpdate) error {
	for i := range metas {
		metas[i].Path = utils.FixAndCleanPath(metas[i].Path)
		metas[i].ArchivePasswords = cleanArchivePasswords(metas[i].ArchivePasswords)
	}
	paths, err := db.UpdateMetasGrid(metas)
	if err != nil {
		return err
	}
	invalidateMetaCache(paths...)
	return nil
}

func GetMetaById(id uint) (*model.Meta, error) {
	m, err := db.GetMetaById(id)
	if err != nil {
		return nil, err
	}
	m.ArchivePasswords = cleanArchivePasswords(m.ArchivePasswords)
	return m, nil
}

func GetMetas(pageIndex, pageSize int) (metas []model.Meta, count int64, err error) {
	metas, count, err = db.GetMetas(pageIndex, pageSize)
	if err != nil {
		return nil, 0, err
	}
	for i := range metas {
		metas[i].ArchivePasswords = cleanArchivePasswords(metas[i].ArchivePasswords)
	}
	return metas, count, nil
}
