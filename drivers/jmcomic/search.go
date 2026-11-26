package jmcomic

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

type wordPair struct {
	plain string
	json  string
}

func makeWordPairs(keywords string) []wordPair {
	words := strings.Fields(strings.ToLower(keywords))
	pairs := make([]wordPair, 0, len(words))
	for _, w := range words {
		b, _ := json.Marshal(w)
		jw := strings.ToLower(string(b[1 : len(b)-1]))
		pairs = append(pairs, wordPair{plain: w, json: jw})
	}
	return pairs
}

func rawMayMatch(raw string, pairs []wordPair) bool {
	if len(pairs) == 0 {
		return true
	}
	lower := strings.ToLower(raw)
	for _, wp := range pairs {
		if !strings.Contains(lower, wp.plain) && (wp.json == wp.plain || !strings.Contains(lower, wp.json)) {
			return false
		}
	}
	return true
}

func hasSyntheticChapterToken(pairs []wordPair) bool {
	for _, wp := range pairs {
		w := wp.plain
		if strings.ContainsAny(w, "[]／＼：") {
			return true
		}
		if len(w) > 0 && len(w) <= 3 {
			allDigits := true
			for i := 0; i < len(w); i++ {
				if w[i] < '0' || w[i] > '9' {
					allDigits = false
					break
				}
			}
			if allDigits {
				return true
			}
		}
	}
	return false
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}

func (d *JMComic) SearchCached(ctx context.Context, req model.SearchReq, emit func(model.SearchNode) error) error {
	ctx, done, err := d.begin(ctx)
	if err != nil {
		return err
	}
	defer done()
	req.Parent = path.Clean("/" + req.Parent)
	canonical := req.Parent == "/" || req.Parent == "/所有漫画" || strings.HasPrefix(req.Parent, "/所有漫画/")
	rawWords := makeWordPairs(req.Keywords)
	readmeCandidate := req.Scope != 1 && driver.CachedSearchMatch(model.SearchReq{Parent: "/", Keywords: req.Keywords, Scope: req.Scope}, model.SearchNode{Parent: "/", Name: "README.md", IsDir: false})
	syntheticChap := req.Scope != 2 && hasSyntheticChapterToken(rawWords)

	var tag *cachedTag
	if strings.HasPrefix(req.Parent, "/标签/") {
		parts := strings.Split(strings.TrimPrefix(req.Parent, "/标签/"), "/")
		v, e := d.store.tag(ctx, path.Join("/标签", parts[0]))
		if e == nil {
			tag = &v
		} else if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
	}

	add := func(p, name string, dir bool, relative string, scopeRoots []string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := model.SearchNode{Parent: p, Name: name, IsDir: dir}
		if len(scopeRoots) == 0 {
			if driver.CachedSearchMatch(req, n) {
				return emit(n)
			}
			return nil
		}
		var accessPaths []string
		for _, sr := range scopeRoots {
			ap := sr
			if relative != "" {
				ap = path.Join(sr, relative)
			}
			candidate := n
			candidate.Parent = path.Dir(ap)
			if driver.CachedSearchMatch(req, candidate) {
				accessPaths = append(accessPaths, ap)
			}
		}
		if len(accessPaths) > 0 {
			n.AccessPaths = accessPaths
			n.AccessPath = accessPaths[0]
			return emit(n)
		}
		return nil
	}

	if req.Scope != 2 {
		if req.Parent == "/" {
			for _, name := range rootNames {
				if err := add("/", name, true, "", nil); err != nil {
					return err
				}
			}
		}
		if req.Parent == "/" || req.Parent == "/推荐" || req.Parent == "/排行榜" || req.Parent == "/分类" {
			var feedPaths []string
			var rows *sql.Rows
			if req.Parent == "/" {
				rows, err = d.store.db.QueryContext(ctx, `SELECT path FROM feeds ORDER BY path`)
			} else {
				rows, err = d.store.db.QueryContext(ctx, `SELECT path FROM feeds WHERE path >= ? AND path < ? ORDER BY path`, req.Parent+"/", req.Parent+"0")
			}
			if err != nil {
				return err
			}
			for rows.Next() {
				var fp string
				if err = rows.Scan(&fp); err != nil {
					rows.Close()
					return err
				}
				if fp == "/今日推荐" || fp == "/最近更新" || strings.HasPrefix(fp, "/标签/") {
					continue
				}
				feedPaths = append(feedPaths, fp)
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return err
			}
			for _, fp := range feedPaths {
				if err := add(path.Dir(fp), path.Base(fp), true, "", nil); err != nil {
					return err
				}
			}
		}
		if req.Parent == "/" || req.Parent == "/标签" {
			tags, err := d.store.tags(ctx)
			if err != nil {
				return err
			}
			for _, t := range tags {
				if err := add("/标签", path.Base(t.Path), true, "", nil); err != nil {
					return err
				}
			}
		}
	}

	// Read in bounded batches so chapter lookups never hold the single SQLite
	// connection while album rows are open. Aliases select members, but emit only
	// canonical paths, avoiding duplicate works across recommendations and tags.
	last := ""
	dateDirs := map[string]bool{}
	for {
		// Reuse the existing ID primary-key index for keyset pagination. The
		// date index would sort all remaining albums again for every batch.
		query := `SELECT id,data,detail FROM albums INDEXED BY sqlite_autoindex_albums_1 WHERE active=1 AND id>?`
		args := []any{last}
		if !canonical {
			prefix := strings.TrimRight(req.Parent, "/") + "/"
			high := strings.TrimRight(req.Parent, "/") + "0"
			query += ` AND (id IN (SELECT id FROM feed_members WHERE path=? OR (path>=? AND path<?) OR substr(?,1,length(path)+1)=path||'/')`
			args = append(args, req.Parent, prefix, high, req.Parent)
			if tag != nil {
				query += ` OR EXISTS(SELECT 1 FROM json_each(CASE WHEN detail='' THEN '{}' ELSE detail END,'$.tags') WHERE trim(value)=?)`
				args = append(args, tag.Name)
			}
			if req.Parent == "/标签" {
				query += ` OR EXISTS(SELECT 1 FROM json_each(CASE WHEN detail='' THEN '{}' ELSE detail END,'$.tags') WHERE type='text' AND trim(value)<>'')`
			}
			query += `)`
		}
		rows, err := d.store.db.QueryContext(ctx, query+` ORDER BY id LIMIT 100`, args...)
		if err != nil {
			return err
		}
		type rawRow struct {
			id, data, detail string
		}
		var batch []rawRow
		for rows.Next() {
			var r rawRow
			if err = rows.Scan(&r.id, &r.data, &r.detail); err != nil {
				rows.Close()
				return err
			}
			batch = append(batch, r)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}

		// Collect batch IDs for optional feed_members and chapters batch queries.
		var feedIDs []any
		var chapAlbumIDs []any
		for _, r := range batch {
			if !canonical && tag == nil {
				feedIDs = append(feedIDs, r.id)
			}
			if d.Mode == "server" && req.Scope != 1 && r.detail != "" {
				chapAlbumIDs = append(chapAlbumIDs, r.id)
			}
		}

		feedsByID := map[string][]string{}
		if len(feedIDs) > 0 {
			fq := `SELECT id,path FROM feed_members WHERE id IN (` + placeholders(len(feedIDs)) + `) ORDER BY id,path`
			frows, err := d.store.db.QueryContext(ctx, fq, feedIDs...)
			if err != nil {
				return err
			}
			for frows.Next() {
				var aid, fp string
				if err = frows.Scan(&aid, &fp); err != nil {
					frows.Close()
					return err
				}
				feedsByID[aid] = append(feedsByID[aid], fp)
			}
			err = frows.Err()
			frows.Close()
			if err != nil {
				return err
			}
		}

		matchedTrees := map[string]map[string]chapterTree{}
		if len(chapAlbumIDs) > 0 {
			cq := `SELECT id,album_id,data FROM chapters WHERE album_id IN (` + placeholders(len(chapAlbumIDs)) + `)`
			crows, err := d.store.db.QueryContext(ctx, cq, chapAlbumIDs...)
			if err != nil {
				return err
			}
			for crows.Next() {
				var cid, aid, cdata string
				if err = crows.Scan(&cid, &aid, &cdata); err != nil {
					crows.Close()
					return err
				}
				if !rawMayMatch(cdata, rawWords) {
					continue
				}
				var tree chapterTree
				if err = json.Unmarshal([]byte(cdata), &tree); err != nil {
					crows.Close()
					return err
				}
				if matchedTrees[aid] == nil {
					matchedTrees[aid] = map[string]chapterTree{}
				}
				matchedTrees[aid][cid] = tree
			}
			err = crows.Err()
			crows.Close()
			if err != nil {
				return err
			}
		}

		for _, r := range batch {
			last = r.id
			var alb album
			if err = json.Unmarshal([]byte(r.data), &alb); err != nil {
				return err
			}
			var dt *detail
			needDetail := r.detail != "" && ((!canonical && (req.Parent == "/标签" || tag != nil)) ||
				len(matchedTrees[r.id]) > 0 ||
				(req.Scope != 2 && (rawMayMatch(r.detail, rawWords) || readmeCandidate || syntheticChap)))
			if needDetail {
				var parsed detail
				if err = json.Unmarshal([]byte(r.detail), &parsed); err != nil {
					return err
				}
				dt = &parsed
			}

			p := alb.canonical()
			if canonical {
				for dir := path.Dir(p); dir != "/" && dir != "/所有漫画"; dir = path.Dir(dir) {
					if !dateDirs[dir] {
						dateDirs[dir] = true
						if err = add(path.Dir(dir), path.Base(dir), true, "", nil); err != nil {
							return err
						}
					}
				}
			}

			var scopeRoots []string
			if !canonical {
				seenScope := map[string]bool{}
				addScope := func(s string) {
					if !seenScope[s] {
						seenScope[s] = true
						scopeRoots = append(scopeRoots, s)
					}
				}
				if tag != nil {
					alias := path.Join(tag.Path, alb.name())
					if req.Parent == tag.Path || req.Parent == alias || strings.HasPrefix(req.Parent, alias+"/") {
						addScope(alias)
					}
				} else if req.Parent == "/标签" {
					if dt != nil {
						for _, name := range dt.Tags {
							if strings.TrimSpace(name) != "" {
								addScope(path.Join(tagPath(name), alb.name()))
							}
						}
					}
					for _, fp := range feedsByID[r.id] {
						if strings.HasPrefix(fp, "/标签/") {
							addScope(path.Join(fp, alb.name()))
						}
					}
				} else {
					for _, fp := range feedsByID[r.id] {
						alias := path.Join(fp, alb.name())
						if req.Parent == fp || strings.HasPrefix(fp, req.Parent+"/") || req.Parent == alias || strings.HasPrefix(req.Parent, alias+"/") {
							addScope(alias)
						}
					}
				}
				if len(scopeRoots) == 0 {
					continue
				}
			}

			if err = add(path.Dir(p), path.Base(p), true, "", scopeRoots); err != nil {
				return err
			}
			if err = add(p, "README.md", false, "README.md", scopeRoots); err != nil {
				return err
			}
			if d.Mode == "server" && d.coverURL(alb) != "" {
				if err = add(p, "cover.jpg", false, "cover.jpg", scopeRoots); err != nil {
					return err
				}
			}
			if dt == nil {
				continue
			}
			albTrees := matchedTrees[r.id]
			for i, c := range dt.Series {
				cname := c.name(i)
				cp := path.Join(p, cname)
				if err = add(p, cname, true, cname, scopeRoots); err != nil {
					return err
				}
				if err = add(cp, "README.md", false, path.Join(cname, "README.md"), scopeRoots); err != nil {
					return err
				}
				if d.Mode != "server" || req.Scope == 1 {
					continue
				}
				tree, ok := albTrees[string(c.ID)]
				if !ok {
					continue
				}
				for _, pg := range tree.Pages {
					if err = add(cp, pg.Name, false, path.Join(cname, pg.Name), scopeRoots); err != nil {
						return err
					}
				}
			}
		}
	}
}

var _ driver.CachedSearcher = (*JMComic)(nil)
