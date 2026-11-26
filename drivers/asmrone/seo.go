package asmrone

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
)

var (
	workCodePrefixRe = regexp.MustCompile(`(?i)^(RJ|VJ|BJ)(\d+)(?:$|\s)`)
	bracketIDRe      = regexp.MustCompile(`\[(\d+)\](?:\s+\(\d+\))?$`)
)

func workSourceCode(w work) string {
	id := strings.ToUpper(strings.TrimSpace(w.SourceID))
	if id == "" {
		id = fmt.Sprintf("RJ%06d", w.ID)
	}
	return id
}

func extractLeadingWorkCode(name string) string {
	m := workCodePrefixRe.FindStringSubmatch(strings.TrimSpace(name))
	if len(m) != 3 {
		return ""
	}
	return strings.ToUpper(m[1]) + m[2]
}

func extractBracketAPIID(name string) int64 {
	m := bracketIDRe.FindStringSubmatch(strings.TrimSpace(name))
	if len(m) != 2 {
		return 0
	}
	id, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || id <= 0 {
		return 0
	}
	return id
}

func truncateRunes(s string, limit int) string {
	if limit <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= limit {
		return s
	}
	if limit <= 3 {
		return string(runes[:limit])
	}
	return string(runes[:limit-3]) + "..."
}

func buildSEODescription(w work) string {
	var sections []string
	if circle := strings.TrimSpace(w.Circle.Name); circle != "" {
		sections = append(sections, "Circle: "+circle)
	}
	if len(w.VAs) > 0 {
		vas := make([]string, 0, len(w.VAs))
		for _, va := range w.VAs {
			if name := strings.TrimSpace(va.Name); name != "" {
				vas = append(vas, name)
			}
		}
		if len(vas) > 0 {
			sections = append(sections, "Voice actors: "+strings.Join(vas, ", "))
		}
	}
	if len(w.Tags) > 0 {
		tags := make([]string, 0, len(w.Tags))
		for _, tag := range w.Tags {
			if name := strings.TrimSpace(tag.Name); name != "" {
				tags = append(tags, name)
			}
		}
		if len(tags) > 0 {
			sections = append(sections, "Tags: "+strings.Join(tags, ", "))
		}
	}
	if intro := strings.Join(strings.Fields(w.Introduction), " "); intro != "" {
		sections = append(sections, truncateRunes(intro, 200))
	}
	return strings.Join(sections, " | ")
}

func redirectTargetForWork(w cachedWork, subParts []string) string {
	base := w.path()
	if len(subParts) == 0 {
		return base
	}
	if !w.HasTracks {
		return path.Join(append([]string{base}, subParts...)...)
	}
	if len(subParts) == 1 {
		if (subParts[0] == "README.md" && !hasTopLevelTitleFold(w.Tracks, "readme.md")) ||
			(subParts[0] == "cover.jpg" && w.Cover != "" && !hasTopLevelTitleFold(w.Tracks, "cover.jpg")) {
			return path.Join(base, subParts[0])
		}
	}
	if _, _, err := findTrackInWork(w, subParts); err == nil {
		return path.Join(append([]string{base}, subParts...)...)
	}
	return base
}

func (d *ASMRONE) ResolveSEO(ctx context.Context, relPath string) (driver.SEOMeta, error) {
	if d.store == nil || d.store.db == nil {
		return driver.SEOMeta{}, errors.New("ASMR.ONE storage is not initialized")
	}
	relPath = path.Clean("/" + strings.TrimPrefix(relPath, "/"))
	if relPath == "/" {
		return driver.SEOMeta{CanonicalRelPath: "/"}, nil
	}
	parts := strings.Split(strings.TrimPrefix(relPath, "/"), "/")
	if len(parts) == 1 {
		info, err := d.store.rangeByName(ctx, parts[0])
		if errors.Is(err, sql.ErrNoRows) {
			return driver.SEOMeta{NotFound: true}, nil
		}
		if err != nil {
			return driver.SEOMeta{}, err
		}
		return driver.SEOMeta{CanonicalRelPath: "/" + info.Name, Title: info.Name}, nil
	}

	var w cachedWork
	var err error
	if len(parts) == 2 {
		w, err = d.store.byNameMeta(ctx, parts[1])
	} else {
		w, err = d.store.byName(ctx, parts[1])
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return driver.SEOMeta{}, err
	}
	if err == nil && parts[0] == w.rangeName() {
		desc := buildSEODescription(w.work)
		if len(parts) == 2 {
			return driver.SEOMeta{
				CanonicalRelPath: w.path(),
				Title:            w.name(),
				Description:      desc,
				Image:            w.cover(),
			}, nil
		}
		if len(parts) == 3 {
			if (parts[2] == "README.md" && !hasTopLevelTitleFold(w.Tracks, "readme.md")) ||
				(parts[2] == "cover.jpg" && w.Cover != "" && !hasTopLevelTitleFold(w.Tracks, "cover.jpg")) {
				return driver.SEOMeta{
					CanonicalRelPath: relPath,
					Title:            parts[2] + " - " + w.name(),
					Description:      desc,
					Image:            w.cover(),
				}, nil
			}
		}
		if w.HasTracks {
			if _, _, findErr := findTrackInWork(w, parts[2:]); findErr == nil {
				return driver.SEOMeta{
					CanonicalRelPath: relPath,
					Title:            parts[len(parts)-1] + " - " + w.name(),
					Description:      desc,
					Image:            w.cover(),
				}, nil
			}
			return driver.SEOMeta{NotFound: true}, nil
		}
		return driver.SEOMeta{NoIndex: true, Title: parts[len(parts)-1]}, nil
	}

	if err == nil {
		return driver.SEOMeta{RedirectRelPath: redirectTargetForWork(w, parts[2:])}, nil
	}

	code := extractLeadingWorkCode(parts[1])
	if apiID := extractBracketAPIID(parts[1]); apiID > 0 {
		cand, idErr := d.store.byID(ctx, apiID)
		if idErr != nil && !errors.Is(idErr, sql.ErrNoRows) {
			return driver.SEOMeta{}, idErr
		}
		if idErr == nil && cand.Active && (code == "" || strings.EqualFold(code, workSourceCode(cand.work))) {
			return driver.SEOMeta{RedirectRelPath: redirectTargetForWork(cand, parts[2:])}, nil
		}
	}
	if code != "" {
		matches, codeErr := d.store.bySourceCode(ctx, code)
		if codeErr != nil {
			return driver.SEOMeta{}, codeErr
		}
		if len(matches) == 1 {
			return driver.SEOMeta{RedirectRelPath: redirectTargetForWork(matches[0], parts[2:])}, nil
		}
	}
	return driver.SEOMeta{NotFound: true}, nil
}

var _ driver.SEOResolver = (*ASMRONE)(nil)
