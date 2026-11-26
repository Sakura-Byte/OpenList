package alias

import (
	"context"
	stdpath "path"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
)

const maxAliasHopDepth = 4

type aliasHopKey struct{}

type aliasHopState struct {
	depth int
	seen  map[string]bool
}

func enterAliasHop(ctx context.Context, mountPath string) (context.Context, bool) {
	mountKey := utils.GetActualMountPath(mountPath)
	state, _ := ctx.Value(aliasHopKey{}).(aliasHopState)
	if state.depth >= maxAliasHopDepth || state.seen[mountKey] {
		return ctx, false
	}
	nextSeen := make(map[string]bool, len(state.seen)+1)
	for k, v := range state.seen {
		nextSeen[k] = v
	}
	nextSeen[mountKey] = true
	return context.WithValue(ctx, aliasHopKey{}, aliasHopState{
		depth: state.depth + 1,
		seen:  nextSeen,
	}), true
}

func hasVisitedAlias(ctx context.Context, mountPath string) bool {
	state, ok := ctx.Value(aliasHopKey{}).(aliasHopState)
	if !ok {
		return false
	}
	return state.seen[utils.GetActualMountPath(mountPath)]
}

func (d *Alias) AliasTargets() []driver.AliasTarget {
	rootOrder, pathMap := d.snapshotRoots()
	if len(rootOrder) == 0 {
		return nil
	}
	if len(rootOrder) == 1 {
		dsts := pathMap[rootOrder[0]]
		targets := make([]driver.AliasTarget, 0, len(dsts))
		for _, dst := range dsts {
			targets = append(targets, driver.AliasTarget{
				AliasSubPath: "/",
				BackingPath:  utils.FixAndCleanPath(dst),
			})
		}
		return targets
	}
	var targets []driver.AliasTarget
	for _, k := range rootOrder {
		subPath := utils.FixAndCleanPath("/" + k)
		for _, dst := range pathMap[k] {
			targets = append(targets, driver.AliasTarget{
				AliasSubPath: subPath,
				BackingPath:  utils.FixAndCleanPath(dst),
			})
		}
	}
	return targets
}

func (d *Alias) DirectoryReader(ctx context.Context, actualPath string) (*model.ReaderInfo, error) {
	actualPath = utils.FixAndCleanPath(actualPath)
	rootOrder, _ := d.snapshotRoots()
	if len(rootOrder) > 1 && actualPath == "/" {
		return nil, nil
	}
	nextCtx, ok := enterAliasHop(ctx, d.GetStorage().MountPath)
	if !ok {
		return nil, nil
	}
	backingPath, err := d.ResolveBackingPath(nextCtx, actualPath)
	if err != nil {
		return nil, err
	}
	storage, backingActualPath, err := op.GetStorageAndActualPath(backingPath)
	if err != nil {
		return nil, err
	}
	if storage == d || hasVisitedAlias(nextCtx, storage.GetStorage().MountPath) {
		return nil, nil
	}
	rd, ok := storage.(driver.ReaderDirectory)
	if !ok {
		return nil, nil
	}
	return rd.DirectoryReader(nextCtx, backingActualPath)
}

func (d *Alias) DirInfo(ctx context.Context, actualPath string) (*driver.DirInfo, error) {
	actualPath = utils.FixAndCleanPath(actualPath)
	rootOrder, _ := d.snapshotRoots()
	if len(rootOrder) > 1 && actualPath == "/" {
		return nil, nil
	}
	nextCtx, ok := enterAliasHop(ctx, d.GetStorage().MountPath)
	if !ok {
		return nil, nil
	}
	backingPath, err := d.ResolveBackingPath(nextCtx, actualPath)
	if err != nil {
		return nil, err
	}
	storage, backingActualPath, err := op.GetStorageAndActualPath(backingPath)
	if err != nil {
		return nil, err
	}
	if storage == d || hasVisitedAlias(nextCtx, storage.GetStorage().MountPath) {
		return nil, nil
	}
	dip, ok := storage.(driver.DirInfoProvider)
	if !ok {
		return nil, nil
	}
	return dip.DirInfo(nextCtx, backingActualPath)
}

func (d *Alias) ResolveProvider(ctx context.Context, actualPath string) string {
	if !d.ProviderPassThrough {
		return ""
	}
	actualPath = utils.FixAndCleanPath(actualPath)
	rootOrder, _ := d.snapshotRoots()
	if len(rootOrder) > 1 && actualPath == "/" {
		return ""
	}
	nextCtx, ok := enterAliasHop(ctx, d.GetStorage().MountPath)
	if !ok {
		return ""
	}
	backingPath, err := d.ResolveBackingPath(nextCtx, actualPath)
	if err != nil {
		return ""
	}
	storage, backingActualPath, err := op.GetStorageAndActualPath(backingPath)
	if err != nil || storage == d || hasVisitedAlias(nextCtx, storage.GetStorage().MountPath) {
		return ""
	}
	if pr, ok := storage.(driver.ProviderResolver); ok {
		if resolved := pr.ResolveProvider(nextCtx, backingActualPath); resolved != "" {
			return resolved
		}
	}
	return storage.Config().Name
}

func (d *Alias) ResolveSEO(ctx context.Context, relPath string) (driver.SEOMeta, error) {
	relPath = utils.FixAndCleanPath(relPath)
	rootOrder, _ := d.snapshotRoots()
	if relPath == "/" && len(rootOrder) > 1 {
		return driver.SEOMeta{
			Title: stdpath.Base(utils.GetActualMountPath(d.GetStorage().MountPath)),
		}, nil
	}
	roots, sub := d.getRootsAndPath(relPath)
	if len(roots) == 0 {
		return driver.SEOMeta{NotFound: true}, nil
	}
	nextCtx, ok := enterAliasHop(ctx, d.GetStorage().MountPath)
	if !ok {
		return driver.SEOMeta{NotFound: true}, nil
	}
	for _, root := range roots {
		rawPath := stdpath.Join(root, sub)
		backingStorage, backingActualPath, err := op.GetStorageAndActualPath(rawPath)
		if err != nil || backingStorage == d || hasVisitedAlias(nextCtx, backingStorage.GetStorage().MountPath) {
			continue
		}
		sr, ok := backingStorage.(driver.SEOResolver)
		if !ok {
			return driver.SEOMeta{}, nil
		}
		meta, err := sr.ResolveSEO(nextCtx, backingActualPath)
		if err != nil {
			return meta, err
		}
		backingMount := utils.GetActualMountPath(backingStorage.GetStorage().MountPath)
		if meta.RedirectRelPath != "" {
			rawFull := utils.GetFullPath(backingMount, meta.RedirectRelPath)
			if mapped, covered := d.rawPathToAliasPathMatched(rawFull); covered {
				meta.RedirectRelPath = mapped
			} else {
				meta.RedirectRelPath = ""
			}
		}
		if meta.CanonicalRelPath != "" {
			rawFull := utils.GetFullPath(backingMount, meta.CanonicalRelPath)
			if mapped, covered := d.rawPathToAliasPathMatched(rawFull); covered {
				meta.CanonicalRelPath = mapped
			} else {
				meta.CanonicalRelPath = ""
			}
		}
		if !meta.NotFound || meta.RedirectRelPath != "" {
			return meta, nil
		}
	}
	return driver.SEOMeta{NotFound: true}, nil
}

var _ driver.AliasTargetProvider = (*Alias)(nil)
var _ driver.ReaderDirectory = (*Alias)(nil)
var _ driver.DirInfoProvider = (*Alias)(nil)
var _ driver.ProviderResolver = (*Alias)(nil)
var _ driver.SEOResolver = (*Alias)(nil)
