package driver

import (
	"context"
	"maps"
	"slices"
)

// DirInfo carries optional structured directory metadata supplied by a storage driver.
// Explicit site Meta fields always take precedence over DirInfo fallbacks.
type DirInfo struct {
	Readme           string         `json:"readme,omitempty"`
	SourceNote       string         `json:"source_note,omitempty"`
	ArchivePasswords []string       `json:"archive_passwords,omitempty"`
	Cover            string         `json:"cover,omitempty"`
	Extra            map[string]any `json:"extra,omitempty"`
}

func (di *DirInfo) IsEmpty() bool {
	return di == nil || (di.Readme == "" && di.SourceNote == "" && len(di.ArchivePasswords) == 0 && di.Cover == "" && len(di.Extra) == 0)
}

func (di *DirInfo) Clone() *DirInfo {
	if di == nil {
		return nil
	}
	return &DirInfo{
		Readme:           di.Readme,
		SourceNote:       di.SourceNote,
		ArchivePasswords: slices.Clone(di.ArchivePasswords),
		Cover:            di.Cover,
		Extra:            maps.Clone(di.Extra),
	}
}

// DirInfoProvider is implemented by drivers that can expose structured directory
// metadata (readme, source attribution, archive passwords, cover, extra) for actualPath.
type DirInfoProvider interface {
	DirInfo(ctx context.Context, actualPath string) (*DirInfo, error)
}

// ProviderResolver is implemented by delegating drivers (such as Alias with
// ProviderPassThrough enabled) to resolve the effective backing provider name.
type ProviderResolver interface {
	ResolveProvider(ctx context.Context, actualPath string) string
}
