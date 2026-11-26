package op

import (
	"sort"
	"strings"
	"sync"

	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"gorm.io/gorm"
)

const (
	minPromoCloseDelaySec = 0
	maxPromoCloseDelaySec = 10
)

var (
	promoSnapshotMu     sync.Mutex
	promoSnapshot       []model.Promotion
	promoSnapshotLoaded bool
	promoSnapshotDB     *gorm.DB
)

func invalidatePromotionCache() {
	promoSnapshotMu.Lock()
	promoSnapshot = nil
	promoSnapshotLoaded = false
	promoSnapshotDB = nil
	promoSnapshotMu.Unlock()
}

func ClampPromotionCloseDelay(sec int) int {
	if sec < minPromoCloseDelaySec {
		return minPromoCloseDelaySec
	}
	if sec > maxPromoCloseDelaySec {
		return maxPromoCloseDelaySec
	}
	return sec
}

func NormalizePromotion(p *model.Promotion) {
	if p == nil {
		return
	}
	p.CloseDelaySec = ClampPromotionCloseDelay(p.CloseDelaySec)
	switch strings.ToLower(strings.TrimSpace(p.Slot)) {
	case "popup_ad", "header_banner", "readme_sponsor", "ad_recruit", "subdir_sponsor":
		p.Slot = strings.ToLower(strings.TrimSpace(p.Slot))
	default:
		p.Slot = "header_banner"
	}
	switch strings.ToLower(strings.TrimSpace(p.FreqCap)) {
	case "visit", "session", "12h", "24h":
		p.FreqCap = strings.ToLower(strings.TrimSpace(p.FreqCap))
	default:
		p.FreqCap = "session"
	}
	if strings.TrimSpace(p.PathPrefix) == "" {
		p.PathPrefix = "/"
	} else {
		p.PathPrefix = utils.FixAndCleanPath(strings.TrimSpace(p.PathPrefix))
	}
}

func getPromotionSnapshot() ([]model.Promotion, error) {
	promoSnapshotMu.Lock()
	defer promoSnapshotMu.Unlock()
	currentDB := db.GetDb()
	if currentDB == nil {
		return nil, nil
	}
	if promoSnapshotLoaded && promoSnapshotDB == currentDB {
		out := make([]model.Promotion, len(promoSnapshot))
		copy(out, promoSnapshot)
		return out, nil
	}
	promos, err := db.GetAllPromotions()
	if err != nil {
		return nil, err
	}
	for i := range promos {
		NormalizePromotion(&promos[i])
	}
	promoSnapshot = promos
	promoSnapshotLoaded = true
	promoSnapshotDB = currentDB
	out := make([]model.Promotion, len(promoSnapshot))
	copy(out, promoSnapshot)
	return out, nil
}

func GetPublicPromotions() ([]model.Promotion, error) {
	active := make([]model.Promotion, 0)
	promos, err := getPromotionSnapshot()
	if err != nil {
		return active, err
	}
	for _, item := range promos {
		if !item.Enabled {
			continue
		}
		NormalizePromotion(&item)
		active = append(active, item)
	}
	sort.Slice(active, func(i, j int) bool {
		if active[i].Priority != active[j].Priority {
			return active[i].Priority > active[j].Priority
		}
		return active[i].ID < active[j].ID
	})
	return active, nil
}

func CreatePromotion(p *model.Promotion) error {
	NormalizePromotion(p)
	if err := db.CreatePromotion(p); err != nil {
		return err
	}
	invalidatePromotionCache()
	return nil
}

func UpdatePromotion(p *model.Promotion) error {
	old, err := db.GetPromotionById(p.ID)
	if err != nil {
		return err
	}
	if p.CreatedAt.IsZero() {
		p.CreatedAt = old.CreatedAt
	}
	NormalizePromotion(p)
	if err := db.UpdatePromotion(p); err != nil {
		return err
	}
	invalidatePromotionCache()
	return nil
}

func DeletePromotionById(id uint) error {
	if _, err := db.GetPromotionById(id); err != nil {
		return err
	}
	if err := db.DeletePromotionById(id); err != nil {
		return err
	}
	invalidatePromotionCache()
	return nil
}

func GetPromotionById(id uint) (*model.Promotion, error) {
	p, err := db.GetPromotionById(id)
	if err != nil {
		return nil, err
	}
	NormalizePromotion(p)
	return p, nil
}

func GetPromotions(pageIndex, pageSize int) ([]model.Promotion, int64, error) {
	promos, count, err := db.GetPromotions(pageIndex, pageSize)
	if err != nil {
		return nil, 0, err
	}
	for i := range promos {
		NormalizePromotion(&promos[i])
	}
	return promos, count, nil
}
