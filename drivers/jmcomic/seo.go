package jmcomic

import (
	"context"
	"database/sql"
	"errors"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
)

func isDigitsLen(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func buildJMDesc(a cachedAlbum) string {
	var parts []string
	parts = append(parts, "JM"+string(a.Album.ID))
	var authors []string
	if a.Detail != nil && len(a.Detail.Authors) > 0 {
		authors = a.Detail.Authors
	} else if a.Album.Author != "" {
		authors = []string{a.Album.Author}
	}
	if len(authors) > 0 {
		parts = append(parts, "作者: "+strings.Join(authors, ", "))
	}
	if a.Detail != nil && len(a.Detail.Tags) > 0 {
		tags := a.Detail.Tags
		if len(tags) > 6 {
			tags = tags[:6]
		}
		parts = append(parts, "标签: "+strings.Join(tags, ", "))
	}
	if a.Detail != nil {
		desc := strings.Join(strings.Fields(a.Detail.Description), " ")
		if desc != "" {
			parts = append(parts, desc)
		}
	}
	out := strings.Join(parts, " | ")
	runes := []rune(out)
	if len(runes) > 200 {
		return string(runes[:197]) + "..."
	}
	return out
}

func (d *JMComic) resolveAlbumSEO(ctx context.Context, a cachedAlbum, tail []string, noIndex bool) (driver.SEOMeta, error) {
	canon := a.Album.canonical()
	img := d.coverURL(a.Album)
	desc := buildJMDesc(a)
	if len(tail) == 0 {
		return driver.SEOMeta{
			CanonicalRelPath: canon,
			NoIndex:          noIndex,
			Title:            a.Album.name(),
			Description:      desc,
			Image:            img,
		}, nil
	}
	if len(tail) == 1 {
		switch tail[0] {
		case "README.md":
			return driver.SEOMeta{
				CanonicalRelPath: path.Join(canon, "README.md"),
				NoIndex:          noIndex,
				Title:            "README.md - " + a.Album.name(),
				Description:      desc,
				Image:            img,
			}, nil
		case "cover.jpg":
			if d.Mode != "server" || img == "" {
				return driver.SEOMeta{NotFound: true}, nil
			}
			return driver.SEOMeta{
				CanonicalRelPath: path.Join(canon, "cover.jpg"),
				NoIndex:          noIndex,
				Title:            "cover.jpg - " + a.Album.name(),
				Description:      desc,
				Image:            img,
			}, nil
		}
	}
	if len(tail) > 2 || a.Detail == nil {
		return driver.SEOMeta{NotFound: true}, nil
	}
	var matchedChap *chapter
	var chapSeg string
	for i := range a.Detail.Series {
		name := a.Detail.Series[i].name(i)
		if name == tail[0] {
			matchedChap = &a.Detail.Series[i]
			chapSeg = name
			break
		}
	}
	if matchedChap == nil {
		return driver.SEOMeta{NotFound: true}, nil
	}
	chapCanon := path.Join(canon, chapSeg)
	if len(tail) == 1 {
		return driver.SEOMeta{
			CanonicalRelPath: chapCanon,
			NoIndex:          noIndex,
			Title:            chapSeg + " - " + a.Album.name(),
			Description:      desc,
			Image:            img,
		}, nil
	}
	if tail[1] == "README.md" {
		return driver.SEOMeta{
			CanonicalRelPath: path.Join(chapCanon, "README.md"),
			NoIndex:          noIndex,
			Title:            "README.md - " + chapSeg,
			Description:      desc,
			Image:            img,
		}, nil
	}
	if d.Mode != "server" {
		return driver.SEOMeta{NotFound: true}, nil
	}
	tree, err := d.store.tree(ctx, string(matchedChap.ID))
	if errors.Is(err, sql.ErrNoRows) {
		return driver.SEOMeta{NotFound: true}, nil
	}
	if err != nil {
		return driver.SEOMeta{}, err
	}
	for _, pg := range tree.Pages {
		if pg.Name == tail[1] {
			return driver.SEOMeta{
				CanonicalRelPath: path.Join(chapCanon, pg.Name),
				NoIndex:          noIndex,
				Title:            pg.Name + " - " + chapSeg,
				Description:      desc,
				Image:            img,
			}, nil
		}
	}
	return driver.SEOMeta{NotFound: true}, nil
}

func (d *JMComic) ResolveSEO(ctx context.Context, relPath string) (driver.SEOMeta, error) {
	c, done, err := d.begin(ctx)
	if err != nil {
		return driver.SEOMeta{}, err
	}
	defer done()

	relPath = path.Clean("/" + strings.TrimPrefix(relPath, "/"))
	if relPath == "/" {
		return driver.SEOMeta{CanonicalRelPath: "/"}, nil
	}
	if relPath == "/所有漫画" {
		return driver.SEOMeta{CanonicalRelPath: "/所有漫画", Title: "所有漫画"}, nil
	}
	if strings.HasPrefix(relPath, "/所有漫画/") {
		parts := strings.Split(strings.TrimPrefix(relPath, "/所有漫画/"), "/")
		isDatePrefix := false
		isAlbumSubtree := false
		var albumPath string
		var tail []string
		if parts[0] == "日期未知" {
			if len(parts) == 1 {
				isDatePrefix = true
			} else {
				isAlbumSubtree = true
				albumPath = path.Join("/所有漫画/日期未知", parts[1])
				tail = parts[2:]
			}
		} else {
			switch len(parts) {
			case 1:
				isDatePrefix = isDigitsLen(parts[0], 4)
			case 2:
				isDatePrefix = isDigitsLen(parts[0], 4) && isDigitsLen(parts[1], 2)
			case 3:
				isDatePrefix = isDigitsLen(parts[0], 4) && isDigitsLen(parts[1], 2) && isDigitsLen(parts[2], 2)
			default:
				if isDigitsLen(parts[0], 4) && isDigitsLen(parts[1], 2) && isDigitsLen(parts[2], 2) {
					isAlbumSubtree = true
					albumPath = path.Join("/所有漫画", parts[0], parts[1], parts[2], parts[3])
					tail = parts[4:]
				}
			}
		}
		if isDatePrefix {
			hasActive, err := d.store.hasActiveAlbums(c)
			if err != nil {
				return driver.SEOMeta{}, err
			}
			if hasActive {
				prefixExists, err := d.store.hasPathPrefix(c, relPath)
				if err != nil {
					return driver.SEOMeta{}, err
				}
				if !prefixExists {
					return driver.SEOMeta{NotFound: true}, nil
				}
			}
			return driver.SEOMeta{CanonicalRelPath: relPath, Title: path.Base(relPath)}, nil
		}
		if !isAlbumSubtree {
			return driver.SEOMeta{NotFound: true}, nil
		}
		a, err := d.store.byPath(c, albumPath)
		if errors.Is(err, sql.ErrNoRows) {
			albumSeg := path.Base(albumPath)
			jmID, ok := extractJMID(albumSeg)
			if !ok {
				return driver.SEOMeta{NotFound: true}, nil
			}
			a, err = d.store.album(c, jmID)
			if errors.Is(err, sql.ErrNoRows) || (err == nil && !a.Active) {
				return driver.SEOMeta{NotFound: true}, nil
			}
			if err != nil {
				return driver.SEOMeta{}, err
			}
			target := a.Album.canonical()
			if len(tail) > 0 {
				if sub, subErr := d.resolveAlbumSEO(c, a, tail, false); subErr == nil && !sub.NotFound && sub.CanonicalRelPath != "" {
					target = sub.CanonicalRelPath
				}
			}
			return driver.SEOMeta{RedirectRelPath: target}, nil
		}
		if err != nil {
			return driver.SEOMeta{}, err
		}
		return d.resolveAlbumSEO(c, a, tail, false)
	}

	parts := strings.Split(strings.TrimPrefix(relPath, "/"), "/")
	root := parts[0]
	var feedPath, albumSeg string
	var tail []string
	isTag := false

	switch root {
	case "今日推荐", "最近更新":
		if len(parts) == 1 {
			return driver.SEOMeta{NoIndex: true, Title: root}, nil
		}
		feedPath = "/" + root
		albumSeg = parts[1]
		tail = parts[2:]
	case "推荐", "排行榜", "分类":
		if len(parts) == 1 {
			return driver.SEOMeta{NoIndex: true, Title: root}, nil
		}
		feedPath = "/" + root + "/" + parts[1]
		if len(parts) == 2 {
			var one int
			err := d.store.db.QueryRowContext(c, `SELECT 1 FROM feeds WHERE path=?`, feedPath).Scan(&one)
			if errors.Is(err, sql.ErrNoRows) {
				return driver.SEOMeta{NotFound: true}, nil
			}
			if err != nil {
				return driver.SEOMeta{}, err
			}
			return driver.SEOMeta{NoIndex: true, Title: parts[1]}, nil
		}
		albumSeg = parts[2]
		tail = parts[3:]
	case "标签":
		if len(parts) == 1 {
			return driver.SEOMeta{NoIndex: true, Title: "标签"}, nil
		}
		feedPath = "/标签/" + parts[1]
		if len(parts) == 2 {
			t, err := d.store.tag(c, feedPath)
			if errors.Is(err, sql.ErrNoRows) {
				return driver.SEOMeta{NotFound: true}, nil
			}
			if err != nil {
				return driver.SEOMeta{}, err
			}
			return driver.SEOMeta{NoIndex: true, Title: t.Name}, nil
		}
		isTag = true
		albumSeg = parts[2]
		tail = parts[3:]
	default:
		return driver.SEOMeta{NotFound: true}, nil
	}

	jmID, ok := extractJMID(albumSeg)
	if !ok {
		return driver.SEOMeta{NotFound: true}, nil
	}
	a, err := d.store.album(c, jmID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !a.Active) {
		return driver.SEOMeta{NotFound: true}, nil
	}
	if err != nil {
		return driver.SEOMeta{}, err
	}

	isMember := false
	var one int
	err = d.store.db.QueryRowContext(c, `SELECT 1 FROM feed_members WHERE path=? AND id=? LIMIT 1`, feedPath, jmID).Scan(&one)
	if err == nil {
		isMember = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return driver.SEOMeta{}, err
	}
	if !isMember && isTag && a.Detail != nil {
		for _, tagName := range a.Detail.Tags {
			if tagPath(tagName) == feedPath {
				isMember = true
				break
			}
		}
	}

	if !isMember || a.Album.name() != albumSeg {
		return driver.SEOMeta{RedirectRelPath: a.Album.canonical()}, nil
	}
	return d.resolveAlbumSEO(c, a, tail, true)
}

var _ driver.SEOResolver = (*JMComic)(nil)
