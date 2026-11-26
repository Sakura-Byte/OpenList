package asmrone

import (
	"context"
	"database/sql"
	"errors"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
)

func (d *ASMRONE) DirInfo(ctx context.Context, actualPath string) (*driver.DirInfo, error) {
	if d.store == nil || d.store.db == nil {
		return nil, nil
	}
	clean := path.Clean("/" + strings.TrimPrefix(actualPath, "/"))
	if clean == "/" {
		return nil, nil
	}
	parts := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	if len(parts) != 2 {
		return nil, nil
	}
	w, err := d.store.byNameMeta(ctx, parts[1])
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.ObjectNotFound
	}
	if err != nil {
		return nil, err
	}
	if parts[0] != w.rangeName() {
		return nil, errs.ObjectNotFound
	}

	vas := make([]string, 0, len(w.VAs))
	for _, va := range w.VAs {
		if name := strings.TrimSpace(va.Name); name != "" {
			vas = append(vas, name)
		}
	}
	tags := make([]string, 0, len(w.Tags))
	for _, tag := range w.Tags {
		if name := strings.TrimSpace(tag.Name); name != "" {
			tags = append(tags, name)
		}
	}

	cover := w.cover()
	return &driver.DirInfo{
		SourceNote: "",
		Cover:      cover,
		Extra: map[string]any{
			"asmrone_work": map[string]any{
				"id":           int64(w.ID),
				"source_id":    workSourceCode(w.work),
				"title":        w.Title,
				"circle":       w.Circle.Name,
				"release":      w.Release,
				"cover":        cover,
				"vas":          vas,
				"tags":         tags,
				"introduction": w.Introduction,
			},
		},
	}, nil
}

var _ driver.DirInfoProvider = (*ASMRONE)(nil)
