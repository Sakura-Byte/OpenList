package model

import "time"

type Notice struct {
	ID              uint       `json:"id" gorm:"primaryKey"`
	Title           string     `json:"title"`
	Summary         string     `json:"summary"`
	Content         string     `json:"content" gorm:"type:text"`
	VersionHash     string     `json:"version_hash"`
	Severity        string     `json:"severity"`
	DisplayType     string     `json:"display_type"`
	DismissStrategy string     `json:"dismiss_strategy"`
	PathPrefix      string     `json:"path_prefix"`
	StartAt         *time.Time `json:"start_at"`
	EndAt           *time.Time `json:"end_at"`
	Sort            int        `json:"sort"`
	Enabled         bool       `json:"enabled"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

type PublicNoticesResp struct {
	Active  []Notice `json:"active"`
	History []Notice `json:"history"`
}
