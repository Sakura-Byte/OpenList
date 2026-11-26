package search

import (
	"context"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/search/searcher"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/OpenList/v4/pkg/mq"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	mapset "github.com/deckarep/golang-set/v2"
	log "github.com/sirupsen/logrus"
)

var (
	Quit = atomic.Pointer[chan struct{}]{}
)

func Running() bool {
	return Quit.Load() != nil
}

func BuildIndex(ctx context.Context, indexPaths, ignorePaths []string, maxDepth int, count bool) error {
	ctx = driver.WithCachedTraversal(ctx)
	var (
		err      error
		objCount uint64 = 0
		fi       model.Obj
	)
	useListR := setting.GetBool(conf.EnableListRForIndexScan)
	log.Infof("build index for: %+v", indexPaths)
	log.Infof("ignore paths: %+v", ignorePaths)
	quit := make(chan struct{}, 1)
	if !Quit.CompareAndSwap(nil, &quit) {
		// other goroutine is running
		return errs.BuildIndexIsRunning
	}
	for !cachedTreeIndexMu.TryLock() {
		select {
		case <-ctx.Done():
			Quit.CompareAndSwap(&quit, nil)
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	defer cachedTreeIndexMu.Unlock()
	var (
		indexMQ = mq.NewInMemoryMQ[ObjWithParent]()
		running = atomic.Bool{} // current goroutine running
		wg      = &sync.WaitGroup{}
	)
	running.Store(true)
	wg.Add(1)
	go func() {
		ticker := time.NewTicker(time.Second)
		defer func() {
			Quit.Store(nil)
			wg.Done()
			// notify walk to exit when StopIndex api called
			running.Store(false)
			ticker.Stop()
		}()
		tickCount := 0
		for {
			select {
			case <-ticker.C:
				tickCount += 1
				if indexMQ.Len() < 1000 && tickCount != 5 {
					continue
				} else if tickCount >= 5 {
					tickCount = 0
				}
				log.Infof("index obj count: %d", objCount)
				indexMQ.ConsumeAll(func(messages []mq.Message[ObjWithParent]) {
					if len(messages) != 0 {
						log.Debugf("current index: %s", messages[len(messages)-1].Content.Parent)
					}
					if err = BatchIndex(ctx, utils.MustSliceConvert(messages,
						func(src mq.Message[ObjWithParent]) ObjWithParent {
							return src.Content
						})); err != nil {
						log.Errorf("build index in batch error: %+v", err)
					} else {
						objCount = objCount + uint64(len(messages))
					}
					if count {
						WriteProgress(&model.IndexProgress{
							ObjCount:     objCount,
							IsDone:       false,
							LastDoneTime: nil,
						})
					}
				})

			case <-quit:
				log.Debugf("build index for %+v received quit", indexPaths)
				eMsg := ""
				now := time.Now()
				originErr := err
				indexMQ.ConsumeAll(func(messages []mq.Message[ObjWithParent]) {
					if err = BatchIndex(ctx, utils.MustSliceConvert(messages,
						func(src mq.Message[ObjWithParent]) ObjWithParent {
							return src.Content
						})); err != nil {
						log.Errorf("build index in batch error: %+v", err)
					} else {
						objCount = objCount + uint64(len(messages))
					}
					if originErr != nil {
						log.Errorf("build index error: %+v", originErr)
						eMsg = originErr.Error()
					} else {
						log.Infof("success build index, count: %d", objCount)
					}
					if count {
						WriteProgress(&model.IndexProgress{
							ObjCount:     objCount,
							IsDone:       true,
							LastDoneTime: &now,
							Error:        eMsg,
						})
					}
				})
				log.Debugf("build index for %+v quit success", indexPaths)
				return
			}
		}
	}()
	defer func() {
		if !running.Load() || Quit.Load() != &quit {
			log.Debugf("build index for %+v stopped by StopIndex", indexPaths)
			return
		}
		select {
		// avoid goroutine leak
		case quit <- struct{}{}:
		default:
		}
		wg.Wait()
	}()
	admin, err := op.GetAdmin()
	if err != nil {
		return err
	}
	walkCtx := driver.WithCachedTraversal(context.WithValue(ctx, conf.UserKey, admin))
	if count {
		WriteProgress(&model.IndexProgress{
			ObjCount: 0,
			IsDone:   false,
		})
	}
	for _, indexPath := range indexPaths {
		currentRootPath := utils.FixAndCleanPath(indexPath)
		var walkFn func(indexPath string, info model.Obj) error
		walkFn = func(indexPath string, info model.Obj) error {
			if !running.Load() {
				return filepath.SkipDir
			}
			for _, avoidPath := range ignorePaths {
				if strings.HasPrefix(indexPath, avoidPath) {
					return filepath.SkipDir
				}
			}
			allStorages := op.GetAllStorages()
			if isPathBackedExclusively(indexPath, allStorages, isCachedSearcherDriver) {
				if inst := currentInstance(); inst != nil {
					_ = inst.Del(ctx, indexPath)
				}
				childMounts := nestedNonCachedMounts(indexPath, allStorages, ignorePaths)
				for _, childMount := range childMounts {
					if maxDepth >= 0 && pathDepthDiff(currentRootPath, childMount) > maxDepth {
						continue
					}
					childDepth := -1
					if maxDepth >= 0 {
						childDepth = maxDepth - pathDepthDiff(currentRootPath, childMount)
					}
					childInfo, err := fs.Get(walkCtx, childMount, &fs.GetArgs{})
					if err != nil {
						return err
					}
					if err := fs.WalkFSParallel(walkCtx, childDepth, childMount, childInfo, walkFn, conf.Conf.MaxConcurrency); err != nil {
						return err
					}
				}
				return filepath.SkipDir
			}
			if storage, _, err := op.GetStorageAndActualPath(indexPath); err == nil {
				if storage.GetStorage().DisableIndex {
					return filepath.SkipDir
				}
			}
			// ignore root
			if indexPath == "/" {
				return nil
			}
			indexMQ.Publish(mq.Message[ObjWithParent]{
				Content: ObjWithParent{
					Obj:    info,
					Parent: path.Dir(indexPath),
				},
			})

			if !useListR || !info.IsDir() {
				return nil
			}
			storage, actualPath, err := op.GetStorageAndActualPath(indexPath)
			if err != nil {
				return nil
			}
			if _, ok := storage.(driver.ListRer); !ok {
				return nil
			}
			// Keep default WalkFS traversal when the current path has virtual storage children
			// or Alias-backed CachedSearcher subtrees. This avoids skipping nested mount points
			// or walking CachedSearcher subtrees through ListR.
			if len(op.GetStorageVirtualFilesByPath(indexPath)) > 0 || hasCachedSearcherDescendant(indexPath, allStorages) {
				return nil
			}
			remainingDepth := maxDepth
			if maxDepth >= 0 {
				remainingDepth = maxDepth - pathDepthDiff(currentRootPath, indexPath)
				if remainingDepth < 0 {
					remainingDepth = 0
				}
			}
			err = op.WalkStorageRecursive(walkCtx, storage, actualPath, remainingDepth, model.ListArgs{},
				true, nil, func(parent string, objs []model.Obj) error {
					if !running.Load() {
						return context.Canceled
					}
					parentPath := utils.GetFullPath(storage.GetStorage().MountPath, parent)
					for i := range objs {
						fullPath := path.Join(parentPath, objs[i].GetName())
						skip := false
						for _, avoidPath := range ignorePaths {
							if strings.HasPrefix(fullPath, avoidPath) {
								skip = true
								break
							}
						}
						if skip {
							continue
						}
						indexMQ.Publish(mq.Message[ObjWithParent]{
							Content: ObjWithParent{
								Obj:    objs[i],
								Parent: parentPath,
							},
						})
					}
					return nil
				})
			if err != nil {
				return err
			}
			return filepath.SkipDir
		}
		fi, err = fs.Get(ctx, indexPath, &fs.GetArgs{})
		if err != nil {
			return err
		}
		err = fs.WalkFSParallel(walkCtx, maxDepth, indexPath, fi, walkFn, conf.Conf.MaxConcurrency)
		if err != nil {
			return err
		}
	}
	return nil
}

func pathDepthDiff(base, target string) int {
	base = utils.FixAndCleanPath(base)
	target = utils.FixAndCleanPath(target)
	if base == target {
		return 0
	}
	rel := strings.TrimPrefix(target, utils.PathAddSeparatorSuffix(base))
	if rel == target || rel == "" {
		return 0
	}
	return strings.Count(rel, "/") + 1
}

func nestedNonCachedMounts(parentPath string, storages []driver.Driver, ignorePaths []string) []string {
	parentPath = utils.FixAndCleanPath(parentPath)
	seen := make(map[string]bool)
	var candidates []string
	for _, s := range storages {
		if s == nil || s.GetStorage().Status != op.WORK || s.GetStorage().DisableIndex {
			continue
		}
		mount := nativeMount(s)
		if mount == parentPath || !utils.IsSubPath(parentPath, mount) {
			continue
		}
		ignored := false
		for _, avoidPath := range ignorePaths {
			if strings.HasPrefix(mount, avoidPath) {
				ignored = true
				break
			}
		}
		if ignored || seen[mount] {
			continue
		}
		if isPathBackedExclusively(mount, storages, isCachedSearcherDriver) {
			continue
		}
		seen[mount] = true
		candidates = append(candidates, mount)
	}
	// Filter out mounts already covered by a shallower non-CachedSearcher child mount
	// (unless a CachedSearcher mount separates them), so WalkFSParallel does not walk them twice.
	var topMounts []string
	for _, mount := range candidates {
		covered := false
		for _, other := range candidates {
			if other == mount || !utils.IsSubPath(other, mount) {
				continue
			}
			// Check if any CachedSearcher mount sits between other and mount
			interveningCache := false
			for _, s := range storages {
				if s == nil || s.GetStorage().Status != op.WORK {
					continue
				}
				sm := nativeMount(s)
				if sm != other && sm != mount && utils.IsSubPath(other, sm) && utils.IsSubPath(sm, mount) &&
					isPathBackedExclusively(sm, storages, isCachedSearcherDriver) {
					interveningCache = true
					break
				}
			}
			if !interveningCache {
				covered = true
				break
			}
		}
		if !covered {
			topMounts = append(topMounts, mount)
		}
	}
	return topMounts
}

func Del(ctx context.Context, prefix string) error {
	inst := currentInstance()
	if inst == nil {
		return errs.SearchNotAvailable
	}
	return inst.Del(ctx, prefix)
}

func Clear(ctx context.Context) error {
	inst := currentInstance()
	if inst == nil {
		return errs.SearchNotAvailable
	}
	return inst.Clear(ctx)
}

func Config(ctx context.Context) searcher.Config {
	inst := currentInstance()
	if inst == nil {
		return searcher.Config{}
	}
	return inst.Config()
}

func Update(ctx context.Context, parent string, objs []model.Obj) {
	// Cache-native searches need no index writes. Other cached-tree drivers
	// publish their snapshots through the dedicated update hook.
	if isCachedTreePath(parent) || isCachedSearcherPath(parent) {
		return
	}
	inst := currentInstance()
	if inst == nil || !inst.Config().AutoUpdate || !setting.GetBool(conf.AutoUpdateIndex) || Running() {
		return
	}
	if isIgnorePath(parent) {
		return
	}
	// only update when index have built
	progress, err := Progress()
	if err != nil {
		log.Errorf("update search index error while get progress: %+v", err)
		return
	}
	if !progress.IsDone {
		return
	}

	// Use task queue for Meilisearch to avoid race conditions with async indexing
	if msInstance, ok := inst.(interface {
		EnqueueUpdate(parent string, objs []model.Obj)
	}); ok {
		// Enqueue task for async processing (diff calculation happens at consumption time)
		msInstance.EnqueueUpdate(parent, objs)
		return
	}

	unlock := lockUpdate(parent)
	defer unlock()

	nodes, err := inst.Get(ctx, parent)
	if err != nil {
		log.Errorf("update search index error while get nodes: %+v", err)
		return
	}
	now := mapset.NewSet[string]()
	for i := range objs {
		now.Add(objs[i].GetName())
	}
	old := mapset.NewSet[string]()
	for i := range nodes {
		old.Add(nodes[i].Name)
	}
	// delete data that no longer exists
	toDelete := old.Difference(now)
	toAdd := now.Difference(old)
	for i := range nodes {
		if toDelete.Contains(nodes[i].Name) && !op.HasStorage(path.Join(parent, nodes[i].Name)) {
			log.Debugf("delete index: %s", path.Join(parent, nodes[i].Name))
			err = inst.Del(ctx, path.Join(parent, nodes[i].Name))
			if err != nil {
				log.Errorf("update search index error while del old node: %+v", err)
				return
			}
		}
	}
	// collect files and folders to add in batch
	var toAddObjs []ObjWithParent
	for i := range objs {
		if toAdd.Contains(objs[i].GetName()) {
			log.Debugf("add index: %s", path.Join(parent, objs[i].GetName()))
			toAddObjs = append(toAddObjs, ObjWithParent{
				Parent: parent,
				Obj:    objs[i],
			})
		}
	}
	// batch index all files and folders at once
	if len(toAddObjs) > 0 {
		err = BatchIndex(ctx, toAddObjs)
		if err != nil {
			log.Errorf("update search index error while batch index new nodes: %+v", err)
			return
		}
	}
}

func init() {
	op.RegisterObjsUpdateHook(Update)
}
