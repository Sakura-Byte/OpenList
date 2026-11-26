package asmrone

import (
	"context"
	"database/sql"
	"errors"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

const listRBatchSize = 100

func decListRDepth(depth int) int {
	if depth < 0 {
		return -1
	}
	return depth - 1
}

func (d *ASMRONE) ListR(ctx context.Context, dir model.Obj, args model.ListArgs, maxDepth int, callback driver.ListRCallback) error {
	_ = args
	if maxDepth == 0 || callback == nil {
		return nil
	}
	return d.walkCached(ctx, dir, maxDepth, callback)
}

func (d *ASMRONE) ListRForUpdateSite(ctx context.Context, dir model.Obj, args model.ListArgs, maxDepth int, callback driver.UpdateSiteChunkCallback) error {
	_ = args
	if maxDepth == 0 || callback == nil {
		return nil
	}
	return d.walkCached(ctx, dir, maxDepth, func(parent string, objs []model.Obj) error {
		if len(objs) == 0 {
			return nil
		}
		entries := make([]driver.UpdateSiteEntry, 0, len(objs))
		for _, obj := range objs {
			thumb := ""
			if o, ok := obj.(*object); ok {
				thumb = o.cover
			}
			entries = append(entries, driver.UpdateSiteEntry{
				VisiblePath: obj.GetPath(),
				ParentPath:  parent,
				Name:        obj.GetName(),
				IsDir:       obj.IsDir(),
				Size:        obj.GetSize(),
				Modified:    obj.ModTime(),
				Thumb:       thumb,
			})
		}
		return callback(driver.UpdateSiteChunk{Entries: entries})
	})
}

func (d *ASMRONE) walkCached(ctx context.Context, dir model.Obj, maxDepth int, emit driver.ListRCallback) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.store == nil || d.store.db == nil {
		return errors.New("ASMR.ONE storage is not initialized")
	}
	rawPath := "/"
	if dir != nil && dir.GetPath() != "" {
		rawPath = dir.GetPath()
	}
	p := path.Clean("/" + strings.TrimPrefix(rawPath, "/"))
	if p == "/" {
		ranges, err := d.store.ranges(ctx)
		if err != nil {
			return err
		}
		if len(ranges) == 0 {
			return nil
		}
		rangeObjs := make([]model.Obj, 0, len(ranges))
		for _, info := range ranges {
			rangeObjs = append(rangeObjs, rangeObject(info))
		}
		if err := emit("/", rangeObjs); err != nil {
			return err
		}
		if maxDepth == 1 {
			return nil
		}
		return d.walkWorkBatches(ctx, "", decListRDepth(maxDepth), emit)
	}

	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	if len(parts) == 1 {
		if _, err := d.store.rangeByName(ctx, parts[0]); errors.Is(err, sql.ErrNoRows) {
			return errs.ObjectNotFound
		} else if err != nil {
			return err
		}
		return d.walkWorkBatches(ctx, parts[0], maxDepth, emit)
	}

	w, err := d.store.byName(ctx, parts[1])
	if errors.Is(err, sql.ErrNoRows) {
		return errs.ObjectNotFound
	}
	if err != nil {
		return err
	}
	if parts[0] != w.rangeName() {
		return errs.ObjectNotFound
	}
	if len(parts) == 2 {
		return d.walkWorkSubtree(ctx, w, maxDepth, emit)
	}
	matched, _, err := findTrackInWork(w, parts[2:])
	if errors.Is(err, errs.ObjectNotFound) {
		if len(parts) == 3 && ((parts[2] == "README.md" && !hasTopLevelTitleFold(w.Tracks, "readme.md")) || (parts[2] == "cover.jpg" && w.Cover != "" && !hasTopLevelTitleFold(w.Tracks, "cover.jpg"))) {
			return errs.NotFolder
		}
		return errs.ObjectNotFound
	}
	if err != nil {
		return err
	}
	if !matched.isDir() {
		return errs.NotFolder
	}
	return d.walkTrackChildren(ctx, w, p, matched.Children, maxDepth, emit)
}

func (d *ASMRONE) walkWorkBatches(ctx context.Context, rangeName string, maxDepth int, emit driver.ListRCallback) error {
	if maxDepth == 0 {
		return nil
	}
	childDepth := decListRDepth(maxDepth)
	withTracks := childDepth != 0
	lastID := int64(1<<63 - 1)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := d.store.worksBatch(ctx, lastID, rangeName, withTracks, listRBatchSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		lastID = int64(batch[len(batch)-1].ID)

		if rangeName != "" {
			objs := make([]model.Obj, 0, len(batch))
			for _, w := range batch {
				objs = append(objs, workObject(w))
			}
			if err := emit("/"+rangeName, objs); err != nil {
				return err
			}
		} else {
			grouped := make(map[string][]model.Obj)
			order := make([]string, 0)
			for _, w := range batch {
				rn := w.rangeName()
				if _, ok := grouped[rn]; !ok {
					order = append(order, rn)
				}
				grouped[rn] = append(grouped[rn], workObject(w))
			}
			for _, rn := range order {
				if err := emit("/"+rn, grouped[rn]); err != nil {
					return err
				}
			}
		}

		if childDepth != 0 {
			for _, w := range batch {
				if err := d.walkWorkSubtree(ctx, w, childDepth, emit); err != nil {
					return err
				}
			}
		}
	}
}

func (d *ASMRONE) walkWorkSubtree(ctx context.Context, w cachedWork, maxDepth int, emit driver.ListRCallback) error {
	if maxDepth == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	workPath := w.path()
	children, err := d.workChildren(ctx, w, workPath, true)
	if err != nil {
		return err
	}
	if len(children) > 0 {
		if err := emit(workPath, children); err != nil {
			return err
		}
	}
	if maxDepth == 1 {
		return nil
	}
	nextDepth := decListRDepth(maxDepth)
	for _, n := range w.Tracks {
		if !n.isDir() {
			continue
		}
		if err := d.walkTrackChildren(ctx, w, path.Join(workPath, n.Title), n.Children, nextDepth, emit); err != nil {
			return err
		}
	}
	return nil
}

func (d *ASMRONE) walkTrackChildren(ctx context.Context, w cachedWork, parent string, nodes []track, maxDepth int, emit driver.ListRCallback) error {
	if maxDepth == 0 || len(nodes) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	objs := make([]model.Obj, 0, len(nodes))
	for _, n := range nodes {
		objs = append(objs, nodeObject(w, n, parent))
	}
	if err := emit(parent, objs); err != nil {
		return err
	}
	if maxDepth == 1 {
		return nil
	}
	nextDepth := decListRDepth(maxDepth)
	for _, n := range nodes {
		if !n.isDir() {
			continue
		}
		if err := d.walkTrackChildren(ctx, w, path.Join(parent, n.Title), n.Children, nextDepth, emit); err != nil {
			return err
		}
	}
	return nil
}

var _ driver.ListRer = (*ASMRONE)(nil)
var _ driver.UpdateSiteListRer = (*ASMRONE)(nil)
