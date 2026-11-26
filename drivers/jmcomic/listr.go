package jmcomic

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func (d *JMComic) ListR(ctx context.Context, dir model.Obj, args model.ListArgs, maxDepth int, callback driver.ListRCallback) error {
	if maxDepth == 0 || callback == nil {
		return nil
	}
	return d.walkCanonical(ctx, dir, maxDepth, func(parent string, entries []*object) error {
		objs := make([]model.Obj, len(entries))
		for i, o := range entries {
			objs[i] = o
		}
		return callback(parent, objs)
	})
}

func (d *JMComic) ListRForUpdateSite(ctx context.Context, dir model.Obj, args model.ListArgs, maxDepth int, callback driver.UpdateSiteChunkCallback) error {
	if maxDepth == 0 || callback == nil {
		return nil
	}
	const chunkSize = 256
	buf := make([]driver.UpdateSiteEntry, 0, chunkSize)
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		chunk := driver.UpdateSiteChunk{Entries: buf}
		buf = make([]driver.UpdateSiteEntry, 0, chunkSize)
		return callback(chunk)
	}
	err := d.walkCanonical(ctx, dir, maxDepth, func(parent string, entries []*object) error {
		for _, o := range entries {
			buf = append(buf, driver.UpdateSiteEntry{
				VisiblePath: o.Path,
				ParentPath:  parent,
				Name:        o.Name,
				IsDir:       o.IsDir(),
				Size:        o.Size,
				Modified:    o.Modified,
				Thumb:       o.cover,
			})
			if len(buf) >= chunkSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

func (d *JMComic) walkCanonical(ctx context.Context, dir model.Obj, maxDepth int, emit func(parent string, entries []*object) error) error {
	c, done, err := d.begin(ctx)
	if err != nil {
		return err
	}
	defer done()

	rootPath := "/"
	if dir != nil && dir.GetPath() != "" {
		rootPath = path.Clean("/" + strings.TrimPrefix(dir.GetPath(), "/"))
	}
	if rootPath != "/" && rootPath != "/所有漫画" && !strings.HasPrefix(rootPath, "/所有漫画/") {
		return nil
	}

	rootPrefix := strings.TrimRight(rootPath, "/") + "/"
	withinDepth := func(entryPath string) bool {
		if maxDepth < 0 {
			return true
		}
		if !strings.HasPrefix(entryPath, rootPrefix) {
			return false
		}
		depth := strings.Count(strings.TrimPrefix(entryPath, rootPrefix), "/") + 1
		return depth <= maxDepth
	}

	if rootPath == "/" {
		if err := emit("/", []*object{folder("/所有漫画")}); err != nil {
			return err
		}
		if maxDepth == 1 {
			return nil
		}
	}

	emitAlbumChildren := func(a cachedAlbum, trees map[string]chapterTree, collector *batchCollector) {
		canon := a.Album.canonical()
		obj := d.albumObject(a.Album, a.Album.datePath())
		if withinDepth(canon) {
			collector.add(a.Album.datePath(), obj)
		}
		readmePath := path.Join(canon, "README.md")
		if withinDepth(readmePath) {
			readme := albumReadme(a.Album, a.Detail, d.Mode)
			collector.add(canon, &object{
				Object:  model.Object{ID: obj.ID + "/readme", Name: "README.md", Path: readmePath, Size: int64(len(readme))},
				content: readme,
			})
		}
		if d.Mode == "server" {
			if cover := d.coverURL(a.Album); cover != "" {
				coverPath := path.Join(canon, "cover.jpg")
				if withinDepth(coverPath) {
					collector.add(canon, &object{
						Object:  model.Object{ID: obj.ID + "/cover", Name: "cover.jpg", Path: coverPath, Size: 0},
						albumID: obj.albumID,
						page:    &page{URL: cover},
					})
				}
			}
		}
		if a.Detail == nil {
			return
		}
		for i, ch := range a.Detail.Series {
			cname := ch.name(i)
			chapPath := path.Join(canon, cname)
			if withinDepth(chapPath) {
				v := folder(chapPath)
				v.albumID = obj.albumID
				v.chapterID = string(ch.ID)
				v.ID = "chapter/" + v.chapterID
				v.Modified = obj.Modified
				v.reader = &model.ReaderInfo{Kind: "chapter", Mode: d.Mode, AlbumID: obj.albumID, ChapterID: v.chapterID}
				collector.add(canon, v)
			}
			chapReadmePath := path.Join(chapPath, "README.md")
			if withinDepth(chapReadmePath) {
				readme := albumReadme(a.Album, a.Detail, d.Mode)
				collector.add(chapPath, &object{
					Object:  model.Object{ID: "chapter/" + string(ch.ID) + "/readme", Name: "README.md", Path: chapReadmePath, Size: int64(len(readme))},
					content: readme,
				})
			}
			if d.Mode != "server" {
				continue
			}
			tree, ok := trees[string(ch.ID)]
			if !ok {
				continue
			}
			for _, pg := range tree.Pages {
				pgPath := path.Join(chapPath, pg.Name)
				if !withinDepth(pgPath) {
					continue
				}
				v := pg
				collector.add(chapPath, &object{
					Object:    model.Object{ID: "page/" + string(ch.ID) + "/" + v.Name, Name: v.Name, Path: pgPath, Size: 0, Modified: obj.Modified},
					albumID:   obj.albumID,
					chapterID: string(ch.ID),
					page:      &v,
				})
			}
		}
	}

	// Direct single-album or single-chapter subtree fast path.
	if strings.HasPrefix(rootPath, "/所有漫画/") {
		parts := strings.Split(strings.TrimPrefix(rootPath, "/所有漫画/"), "/")
		var albumPath string
		isAlbum := false
		isChapter := false
		if parts[0] == "日期未知" {
			if len(parts) == 2 {
				isAlbum = true
				albumPath = rootPath
			} else if len(parts) == 3 {
				isChapter = true
				albumPath = path.Join("/所有漫画/日期未知", parts[1])
			} else if len(parts) > 3 {
				return errs.NotFolder
			}
		} else {
			if len(parts) == 4 {
				isAlbum = true
				albumPath = rootPath
			} else if len(parts) == 5 {
				isChapter = true
				albumPath = path.Join("/所有漫画", parts[0], parts[1], parts[2], parts[3])
			} else if len(parts) > 5 {
				return errs.NotFolder
			}
		}
		if isAlbum || isChapter {
			a, err := d.store.byPath(c, albumPath)
			if errors.Is(err, sql.ErrNoRows) {
				return errs.ObjectNotFound
			}
			if err != nil {
				return err
			}
			trees := map[string]chapterTree{}
			if d.Mode == "server" && a.Detail != nil && (isChapter || maxDepth < 0 || maxDepth >= 2) {
				trees, err = d.loadAlbumTreesBatch(c, []string{string(a.Album.ID)})
				if err != nil {
					return err
				}
			}
			if isChapter {
				if a.Detail == nil {
					return errs.ObjectNotFound
				}
				chapSeg := parts[len(parts)-1]
				found := false
				for i, ch := range a.Detail.Series {
					if ch.name(i) == chapSeg {
						found = true
						break
					}
				}
				if !found {
					return errs.ObjectNotFound
				}
			}
			var col batchCollector
			emitAlbumChildren(a, trees, &col)
			return col.flush(c, emit)
		}
	}

	seenDirs := map[string]bool{}
	lastID := ""
	needDetail := maxDepth < 0 || maxDepth >= 2
	needTrees := d.Mode == "server" && (maxDepth < 0 || maxDepth >= 3)

	for {
		if err := c.Err(); err != nil {
			return err
		}
		query := `SELECT id,data,`
		if needDetail {
			query += `detail`
		} else {
			query += `''`
		}
		query += ` FROM albums INDEXED BY sqlite_autoindex_albums_1 WHERE active=1`
		var args []any
		if strings.HasPrefix(rootPath, "/所有漫画/") {
			query += ` AND path >= ? AND path < ?`
			args = append(args, rootPrefix, strings.TrimRight(rootPath, "/")+"0")
		}
		query += ` AND id > ? ORDER BY id LIMIT 100`
		args = append(args, lastID)

		rows, err := d.store.db.QueryContext(c, query, args...)
		if err != nil {
			return err
		}
		var batch []cachedAlbum
		var albumIDs []string
		for rows.Next() {
			var aid, rawAlb, rawDetail string
			if err = rows.Scan(&aid, &rawAlb, &rawDetail); err != nil {
				rows.Close()
				return err
			}
			lastID = aid
			var a cachedAlbum
			if err = json.Unmarshal([]byte(rawAlb), &a.Album); err != nil {
				rows.Close()
				return err
			}
			if rawDetail != "" {
				a.Detail = &detail{}
				if err = json.Unmarshal([]byte(rawDetail), a.Detail); err != nil {
					rows.Close()
					return err
				}
				if needTrees && len(a.Detail.Series) > 0 {
					albumIDs = append(albumIDs, aid)
				}
			}
			batch = append(batch, a)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}

		treesByAlbum := map[string]map[string]chapterTree{}
		if needTrees && len(albumIDs) > 0 {
			allTrees, err := d.loadAlbumTreesBatch(c, albumIDs)
			if err != nil {
				return err
			}
			for _, tr := range allTrees {
				if treesByAlbum[tr.AlbumID] == nil {
					treesByAlbum[tr.AlbumID] = map[string]chapterTree{}
				}
				treesByAlbum[tr.AlbumID][tr.ID] = tr
			}
		}

		var col batchCollector
		for _, a := range batch {
			dateP := a.Album.datePath()
			var ancestors []string
			for cur := dateP; cur != "/" && cur != "/所有漫画" && strings.HasPrefix(cur, rootPrefix); cur = path.Dir(cur) {
				if !seenDirs[cur] {
					seenDirs[cur] = true
					if withinDepth(cur) {
						ancestors = append(ancestors, cur)
					}
				}
			}
			for i := len(ancestors) - 1; i >= 0; i-- {
				col.add(path.Dir(ancestors[i]), folder(ancestors[i]))
			}
			emitAlbumChildren(a, treesByAlbum[string(a.Album.ID)], &col)
		}
		if err := col.flush(c, emit); err != nil {
			return err
		}
	}
}

func (d *JMComic) loadAlbumTreesBatch(ctx context.Context, albumIDs []string) (map[string]chapterTree, error) {
	out := map[string]chapterTree{}
	if len(albumIDs) == 0 {
		return out, nil
	}
	args := make([]any, len(albumIDs))
	for i, id := range albumIDs {
		args[i] = id
	}
	rows, err := d.store.db.QueryContext(ctx, `SELECT id,album_id,data,version FROM chapters WHERE album_id IN (`+placeholders(len(albumIDs))+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid, aid, raw string
		var version int64
		if err = rows.Scan(&cid, &aid, &raw, &version); err != nil {
			return nil, err
		}
		var tr chapterTree
		if err = json.Unmarshal([]byte(raw), &tr); err != nil {
			return nil, err
		}
		tr.ID = cid
		tr.AlbumID = aid
		tr.Version = version
		out[cid] = tr
	}
	return out, rows.Err()
}

type batchCollector struct {
	order   []string
	grouped map[string][]*object
}

func (b *batchCollector) add(parent string, o *object) {
	if b.grouped == nil {
		b.grouped = map[string][]*object{}
	}
	if _, exists := b.grouped[parent]; !exists {
		b.order = append(b.order, parent)
	}
	b.grouped[parent] = append(b.grouped[parent], o)
}

func (b *batchCollector) flush(ctx context.Context, emit func(parent string, entries []*object) error) error {
	for _, parent := range b.order {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := emit(parent, b.grouped[parent]); err != nil {
			return err
		}
	}
	return nil
}

var _ driver.ListRer = (*JMComic)(nil)
var _ driver.UpdateSiteListRer = (*JMComic)(nil)
