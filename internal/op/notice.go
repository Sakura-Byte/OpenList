package op

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"gorm.io/gorm"
)

const maxNoticeHistory = 20

var (
	noticeSnapshotMu     sync.Mutex
	noticeSnapshot       []model.Notice
	noticeSnapshotLoaded bool
	noticeSnapshotDB     *gorm.DB
)

func invalidateNoticeCache() {
	noticeSnapshotMu.Lock()
	noticeSnapshot = nil
	noticeSnapshotLoaded = false
	noticeSnapshotDB = nil
	noticeSnapshotMu.Unlock()
}

func ComputeNoticeVersionHash(title, summary, content string) string {
	sum := sha256.Sum256([]byte(title + "\n" + summary + "\n" + content))
	return hex.EncodeToString(sum[:])[:12]
}

func NormalizeNotice(n *model.Notice) {
	if n == nil {
		return
	}
	switch strings.ToLower(strings.TrimSpace(n.Severity)) {
	case "info", "warning", "critical":
		n.Severity = strings.ToLower(strings.TrimSpace(n.Severity))
	default:
		n.Severity = "info"
	}
	switch strings.ToLower(strings.TrimSpace(n.DisplayType)) {
	case "auto", "modal", "top_banner", "both":
		n.DisplayType = strings.ToLower(strings.TrimSpace(n.DisplayType))
	default:
		n.DisplayType = "auto"
	}
	switch strings.ToLower(strings.TrimSpace(n.DismissStrategy)) {
	case "until_updated", "24h", "session":
		n.DismissStrategy = strings.ToLower(strings.TrimSpace(n.DismissStrategy))
	default:
		n.DismissStrategy = "until_updated"
	}
	if strings.TrimSpace(n.PathPrefix) == "" {
		n.PathPrefix = "/"
	} else {
		n.PathPrefix = utils.FixAndCleanPath(strings.TrimSpace(n.PathPrefix))
	}
	n.VersionHash = strings.TrimSpace(n.VersionHash)
	if n.VersionHash == "" {
		n.VersionHash = ComputeNoticeVersionHash(n.Title, n.Summary, n.Content)
	}
}

func getNoticeSnapshot() ([]model.Notice, error) {
	noticeSnapshotMu.Lock()
	defer noticeSnapshotMu.Unlock()
	currentDB := db.GetDb()
	if currentDB == nil {
		return nil, nil
	}
	if noticeSnapshotLoaded && noticeSnapshotDB == currentDB {
		out := make([]model.Notice, len(noticeSnapshot))
		copy(out, noticeSnapshot)
		return out, nil
	}
	notices, err := db.GetAllNotices()
	if err != nil {
		return nil, err
	}
	for i := range notices {
		NormalizeNotice(&notices[i])
	}
	noticeSnapshot = notices
	noticeSnapshotLoaded = true
	noticeSnapshotDB = currentDB
	out := make([]model.Notice, len(noticeSnapshot))
	copy(out, noticeSnapshot)
	return out, nil
}

func isNoticeActive(n model.Notice, now time.Time) bool {
	if !n.Enabled {
		return false
	}
	if n.StartAt != nil && n.StartAt.After(now) {
		return false
	}
	if n.EndAt != nil && !n.EndAt.After(now) {
		return false
	}
	return true
}

func GetPublicNotices(now time.Time) (model.PublicNoticesResp, error) {
	resp := model.PublicNoticesResp{
		Active:  make([]model.Notice, 0),
		History: make([]model.Notice, 0),
	}
	notices, err := getNoticeSnapshot()
	if err != nil {
		return resp, err
	}
	for _, item := range notices {
		NormalizeNotice(&item)
		if isNoticeActive(item, now) {
			resp.Active = append(resp.Active, item)
		} else if item.StartAt == nil || !item.StartAt.After(now) {
			resp.History = append(resp.History, item)
		}
	}
	sort.Slice(resp.Active, func(i, j int) bool {
		if resp.Active[i].Sort != resp.Active[j].Sort {
			return resp.Active[i].Sort > resp.Active[j].Sort
		}
		return resp.Active[i].ID > resp.Active[j].ID
	})
	sort.Slice(resp.History, func(i, j int) bool {
		if !resp.History[i].UpdatedAt.Equal(resp.History[j].UpdatedAt) {
			return resp.History[i].UpdatedAt.After(resp.History[j].UpdatedAt)
		}
		return resp.History[i].ID > resp.History[j].ID
	})
	if len(resp.History) > maxNoticeHistory {
		resp.History = resp.History[:maxNoticeHistory]
	}
	return resp, nil
}

func CreateNotice(n *model.Notice) error {
	NormalizeNotice(n)
	if err := db.CreateNotice(n); err != nil {
		return err
	}
	invalidateNoticeCache()
	return nil
}

func UpdateNotice(n *model.Notice) error {
	old, err := db.GetNoticeById(n.ID)
	if err != nil {
		return err
	}
	if n.CreatedAt.IsZero() {
		n.CreatedAt = old.CreatedAt
	}
	trimmedHash := strings.TrimSpace(n.VersionHash)
	oldAutoHash := ComputeNoticeVersionHash(old.Title, old.Summary, old.Content)
	if trimmedHash == "" || (trimmedHash == old.VersionHash && old.VersionHash == oldAutoHash && (n.Title != old.Title || n.Summary != old.Summary || n.Content != old.Content)) {
		n.VersionHash = ComputeNoticeVersionHash(n.Title, n.Summary, n.Content)
	}
	NormalizeNotice(n)
	if err := db.UpdateNotice(n); err != nil {
		return err
	}
	invalidateNoticeCache()
	return nil
}

func DeleteNoticeById(id uint) error {
	if _, err := db.GetNoticeById(id); err != nil {
		return err
	}
	if err := db.DeleteNoticeById(id); err != nil {
		return err
	}
	invalidateNoticeCache()
	return nil
}

func GetNoticeById(id uint) (*model.Notice, error) {
	n, err := db.GetNoticeById(id)
	if err != nil {
		return nil, err
	}
	NormalizeNotice(n)
	return n, nil
}

func GetNotices(pageIndex, pageSize int) ([]model.Notice, int64, error) {
	notices, count, err := db.GetNotices(pageIndex, pageSize)
	if err != nil {
		return nil, 0, err
	}
	for i := range notices {
		NormalizeNotice(&notices[i])
	}
	return notices, count, nil
}
