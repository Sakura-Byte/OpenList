package model

import "time"

type Promotion struct {
	ID            uint      `json:"id" gorm:"primaryKey"`
	Slot          string    `json:"slot"`
	Title         string    `json:"title"`
	Subtitle      string    `json:"subtitle"`
	Body          string    `json:"body" gorm:"type:text"`
	Image         string    `json:"image"`
	CTAUrl        string    `json:"cta_url"`
	CTAText       string    `json:"cta_text"`
	TrackName     string    `json:"track_name"`
	TrackPiece    string    `json:"track_piece"`
	CloseDelaySec int       `json:"close_delay_sec"`
	AllowSnooze   bool      `json:"allow_snooze"`
	FreqCap       string    `json:"freq_cap"`
	PathPrefix    string    `json:"path_prefix"`
	Priority      int       `json:"priority"`
	Enabled       bool      `json:"enabled"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}
