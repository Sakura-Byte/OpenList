package search

import (
	"context"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/search/searcher"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
)

const maxAliasResolveDepth = 4

func nativeMount(d driver.Driver) string { return utils.GetActualMountPath(d.GetStorage().MountPath) }
func overlaps(a, b string) bool          { return utils.IsSubPath(a, b) || utils.IsSubPath(b, a) }

func isUsableSearchStorage(d driver.Driver) bool {
	return d != nil && d.GetStorage().Status == op.WORK && !d.GetStorage().DisableIndex && !isIgnorePath(nativeMount(d))
}

func ownerInStorages(storages []driver.Driver, p string) (driver.Driver, string) {
	p = utils.FixAndCleanPath(p)
	var found driver.Driver
	length := -1
	for _, d := range storages {
		if d == nil {
			continue
		}
		mount := nativeMount(d)
		if utils.IsSubPath(mount, p) && len(mount) > length {
			found, length = d, len(mount)
		}
	}
	if found == nil {
		return nil, ""
	}
	mount := nativeMount(found)
	return found, utils.FixAndCleanPath(strings.TrimPrefix(p, mount))
}

func isPathBackedExclusively(p string, storages []driver.Driver, match func(driver.Driver) bool) bool {
	return isPathBackedExclusivelyDepth(utils.FixAndCleanPath(p), storages, match, 0, map[string]bool{})
}

func isPathBackedExclusivelyDepth(p string, storages []driver.Driver, match func(driver.Driver) bool, depth int, seen map[string]bool) bool {
	if depth > maxAliasResolveDepth {
		return false
	}
	d, actual := ownerInStorages(storages, p)
	if d == nil {
		return false
	}
	if match(d) {
		return true
	}
	atp, ok := d.(driver.AliasTargetProvider)
	if !ok {
		return false
	}
	mount := nativeMount(d)
	if seen[mount] {
		return false
	}
	nextSeen := make(map[string]bool, len(seen)+1)
	for k, v := range seen {
		nextSeen[k] = v
	}
	nextSeen[mount] = true

	targets := atp.AliasTargets()
	if len(targets) == 0 {
		return false
	}
	matched := false
	for _, t := range targets {
		sub := utils.FixAndCleanPath(t.AliasSubPath)
		if !utils.IsSubPath(sub, actual) {
			continue
		}
		matched = true
		rel := utils.RelativePath(sub, actual)
		backing := utils.FixAndCleanPath(path.Join(utils.FixAndCleanPath(t.BackingPath), rel))
		if !isPathBackedExclusivelyDepth(backing, storages, match, depth+1, nextSeen) {
			return false
		}
	}
	if matched {
		return true
	}
	childMatched := false
	for _, t := range targets {
		sub := utils.FixAndCleanPath(t.AliasSubPath)
		if !utils.IsSubPath(actual, sub) {
			continue
		}
		childMatched = true
		if !isPathBackedExclusivelyDepth(utils.FixAndCleanPath(t.BackingPath), storages, match, depth+1, nextSeen) {
			return false
		}
	}
	return childMatched
}

func hasCachedSearcherDescendant(p string, storages []driver.Driver) bool {
	return hasCachedSearcherDescendantDepth(utils.FixAndCleanPath(p), storages, 0, map[string]bool{})
}

func hasCachedSearcherDescendantDepth(p string, storages []driver.Driver, depth int, seen map[string]bool) bool {
	if depth > maxAliasResolveDepth {
		return false
	}
	d, actual := ownerInStorages(storages, p)
	if d == nil {
		return false
	}
	if _, ok := d.(driver.CachedSearcher); ok {
		return true
	}
	atp, ok := d.(driver.AliasTargetProvider)
	if !ok {
		return false
	}
	mount := nativeMount(d)
	if seen[mount] {
		return false
	}
	nextSeen := make(map[string]bool, len(seen)+1)
	for k, v := range seen {
		nextSeen[k] = v
	}
	nextSeen[mount] = true

	for _, t := range atp.AliasTargets() {
		sub := utils.FixAndCleanPath(t.AliasSubPath)
		if utils.IsSubPath(sub, actual) {
			rel := utils.RelativePath(sub, actual)
			backing := utils.FixAndCleanPath(path.Join(utils.FixAndCleanPath(t.BackingPath), rel))
			if hasCachedSearcherDescendantDepth(backing, storages, depth+1, nextSeen) {
				return true
			}
		} else if utils.IsSubPath(actual, sub) {
			if hasCachedSearcherDescendantDepth(utils.FixAndCleanPath(t.BackingPath), storages, depth+1, nextSeen) {
				return true
			}
		}
	}
	return false
}

func isCachedSearcherDriver(d driver.Driver) bool {
	_, ok := d.(driver.CachedSearcher)
	return ok
}

func isCachedTreeDriver(d driver.Driver) bool {
	_, ok := d.(driver.CachedTree)
	return ok
}

func isCachedSearcherPath(p string) bool {
	return isPathBackedExclusively(p, op.GetAllStorages(), isCachedSearcherDriver)
}

func isCachedTreePath(p string) bool {
	return isPathBackedExclusively(p, op.GetAllStorages(), isCachedTreeDriver)
}

type cachedSearchSource struct {
	rootStorage    driver.Driver
	publicPrefix   string
	backingStorage driver.Driver
	searcher       driver.CachedSearcher
	backingMount   string
	backingSubRoot string
	viaAlias       bool
}

func collectCachedSearchSources(storages []driver.Driver) []cachedSearchSource {
	sorted := make([]driver.Driver, 0, len(storages))
	for _, d := range storages {
		if d != nil {
			sorted = append(sorted, d)
		}
	}
	sort.Slice(sorted, func(i, j int) bool { return nativeMount(sorted[i]) < nativeMount(sorted[j]) })

	var sources []cachedSearchSource
	for _, d := range sorted {
		if !isUsableSearchStorage(d) {
			continue
		}
		mount := nativeMount(d)
		if cs, ok := d.(driver.CachedSearcher); ok {
			sources = append(sources, cachedSearchSource{
				rootStorage:    d,
				publicPrefix:   mount,
				backingStorage: d,
				searcher:       cs,
				backingMount:   mount,
				backingSubRoot: "/",
			})
			continue
		}
		if atp, ok := d.(driver.AliasTargetProvider); ok {
			seen := map[string]bool{mount: true}
			for _, t := range atp.AliasTargets() {
				pubPrefix := utils.FixAndCleanPath(path.Join(mount, utils.FixAndCleanPath(t.AliasSubPath)))
				sources = append(sources, resolveBackingCachedSources(d, pubPrefix, utils.FixAndCleanPath(t.BackingPath), sorted, 1, seen)...)
			}
		}
	}
	return sources
}

func resolveBackingCachedSources(rootStorage driver.Driver, publicPrefix, backingPath string, storages []driver.Driver, depth int, seen map[string]bool) []cachedSearchSource {
	if depth > maxAliasResolveDepth || isIgnorePath(publicPrefix) || isIgnorePath(backingPath) {
		return nil
	}
	bs, actual := ownerInStorages(storages, backingPath)
	if bs == nil || !isUsableSearchStorage(bs) {
		return nil
	}
	bMount := nativeMount(bs)
	if seen[bMount] {
		return nil
	}
	if cs, ok := bs.(driver.CachedSearcher); ok {
		return []cachedSearchSource{{
			rootStorage:    rootStorage,
			publicPrefix:   publicPrefix,
			backingStorage: bs,
			searcher:       cs,
			backingMount:   bMount,
			backingSubRoot: actual,
			viaAlias:       true,
		}}
	}
	atp, ok := bs.(driver.AliasTargetProvider)
	if !ok {
		return nil
	}
	nextSeen := make(map[string]bool, len(seen)+1)
	for k, v := range seen {
		nextSeen[k] = v
	}
	nextSeen[bMount] = true

	var sources []cachedSearchSource
	for _, t := range atp.AliasTargets() {
		sub := utils.FixAndCleanPath(t.AliasSubPath)
		if utils.IsSubPath(sub, actual) {
			rel := utils.RelativePath(sub, actual)
			nextBacking := utils.FixAndCleanPath(path.Join(utils.FixAndCleanPath(t.BackingPath), rel))
			sources = append(sources, resolveBackingCachedSources(rootStorage, publicPrefix, nextBacking, storages, depth+1, nextSeen)...)
		} else if utils.IsSubPath(actual, sub) {
			rel := utils.RelativePath(actual, sub)
			nextPublic := utils.FixAndCleanPath(path.Join(publicPrefix, rel))
			sources = append(sources, resolveBackingCachedSources(rootStorage, nextPublic, utils.FixAndCleanPath(t.BackingPath), storages, depth+1, nextSeen)...)
		}
	}
	return sources
}

func mapSourceRelativePath(src cachedSearchSource, relPath string) (string, bool) {
	relPath = utils.FixAndCleanPath(relPath)
	if !utils.IsSubPath(src.backingSubRoot, relPath) {
		return "", false
	}
	subRel := utils.RelativePath(src.backingSubRoot, relPath)
	return utils.FixAndCleanPath(path.Join(src.publicPrefix, subRel)), true
}

// Available includes local driver searches even when no index engine is enabled.
func Available(parent string) bool {
	if currentInstance() != nil {
		return true
	}
	parent = utils.FixAndCleanPath(parent)
	for _, src := range collectCachedSearchSources(op.GetAllStorages()) {
		if overlaps(parent, src.publicPrefix) {
			return true
		}
	}
	return false
}

func SearchFiltered(ctx context.Context, req model.SearchReq, filter searcher.Filter) ([]model.SearchNode, int64, error) {
	return searchWithStorages(ctx, req, filter, op.GetAllStorages())
}

func searchWithStorages(ctx context.Context, req model.SearchReq, filter searcher.Filter, storages []driver.Driver) ([]model.SearchNode, int64, error) {
	if err := req.Validate(); err != nil {
		return nil, 0, err
	}
	req.Parent = utils.FixAndCleanPath(req.Parent)
	allSources := collectCachedSearchSources(storages)
	var sources []cachedSearchSource
	for _, src := range allSources {
		if overlaps(req.Parent, src.publicPrefix) {
			sources = append(sources, src)
		}
	}
	inst := currentInstance()
	if len(sources) == 0 {
		if inst == nil {
			return nil, 0, errs.SearchNotAvailable
		}
		return searchIndexedFiltered(ctx, req, func(n model.SearchNode) bool {
			if !utils.IsSubPath(req.Parent, n.Parent) {
				return false
			}
			if isPathBackedExclusively(path.Join(n.Parent, n.Name), storages, isCachedSearcherDriver) {
				return false
			}
			return filter == nil || filter(n)
		})
	}

	from := int64(req.Page-1) * int64(req.PerPage)
	var total int64
	out := []model.SearchNode{}
	seen := map[string]bool{}
	accept := func(n model.SearchNode) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !utils.IsSubPath(req.Parent, n.Parent) {
			return nil
		}
		p := path.Join(n.Parent, n.Name)
		if seen[p] || isIgnorePath(p) || filter != nil && !filter(n) {
			return nil
		}
		seen[p] = true
		if total >= from && int64(len(out)) < int64(req.PerPage) {
			out = append(out, n)
		}
		total++
		return nil
	}

	// Keep the configured index for other providers; suppress any old copies of
	// local-cache results before permissions, totals and pagination are computed.
	if inst != nil {
		indexedReq := req
		indexedReq.Page = 1
		indexedReq.PerPage = model.MaxInt
		nodes, _, err := searchIndexedFiltered(ctx, indexedReq, func(n model.SearchNode) bool {
			if !utils.IsSubPath(req.Parent, n.Parent) {
				return false
			}
			p := path.Join(n.Parent, n.Name)
			if isIgnorePath(p) || isPathBackedExclusively(p, storages, isCachedSearcherDriver) {
				return false
			}
			return filter == nil || filter(n)
		})
		if err != nil {
			return nil, 0, err
		}
		for _, n := range nodes {
			if err := accept(n); err != nil {
				return nil, 0, err
			}
		}
	}

	for _, src := range sources {
		local := req
		local.Parent = src.backingSubRoot
		if utils.IsSubPath(src.publicPrefix, req.Parent) {
			rel := utils.RelativePath(src.publicPrefix, req.Parent)
			local.Parent = utils.FixAndCleanPath(path.Join(src.backingSubRoot, rel))
		}
		err := src.searcher.SearchCached(ctx, local, func(n model.SearchNode) error {
			mappedParent, ok := mapSourceRelativePath(src, n.Parent)
			if !ok {
				return nil
			}
			n.Parent = mappedParent

			if len(n.AccessPaths) > 0 {
				mappedPaths := make([]string, 0, len(n.AccessPaths))
				for _, ap := range n.AccessPaths {
					if mappedAP, ok := mapSourceRelativePath(src, ap); ok {
						mappedPaths = append(mappedPaths, mappedAP)
					} else if !src.viaAlias {
						mappedPaths = append(mappedPaths, utils.GetFullPath(src.backingMount, ap))
					}
				}
				n.AccessPaths = mappedPaths
			}
			if n.AccessPath != "" {
				if mappedAP, ok := mapSourceRelativePath(src, n.AccessPath); ok {
					n.AccessPath = mappedAP
				} else if !src.viaAlias {
					n.AccessPath = utils.GetFullPath(src.backingMount, n.AccessPath)
				} else if len(n.AccessPaths) > 0 {
					n.AccessPath = n.AccessPaths[0]
				} else {
					n.AccessPath = ""
				}
			} else if len(n.AccessPaths) > 0 {
				n.AccessPath = n.AccessPaths[0]
			}

			ownerStorage, _ := ownerInStorages(storages, path.Join(n.Parent, n.Name))
			if ownerStorage != src.rootStorage {
				return nil
			}
			return accept(n)
		})
		if err != nil {
			return nil, 0, fmt.Errorf("search %s cache: %w", src.publicPrefix, err)
		}
	}
	return out, total, nil
}
