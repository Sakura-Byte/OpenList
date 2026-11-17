package galgames

import (
	"fmt"
	"strings"
	"time"
)

// fileAttributes is one entry of GET /v1/files (JSON:API "files" resource).
type fileAttributes struct {
	ID         int64      `json:"id"`
	ShareCode  string     `json:"shareCode"`
	Name       string     `json:"name"`
	Path       string     `json:"path"`
	Kind       string     `json:"kind"` // "dir" or "file"
	Size       int64      `json:"size"`
	TotalBytes int64      `json:"totalBytes"`
	ChildCount int64      `json:"childCount"`
	ModifiedAt *time.Time `json:"modifiedAt"`
}

type listResponse struct {
	Data []struct {
		Type       string         `json:"type"`
		ID         string         `json:"id"`
		Attributes fileAttributes `json:"attributes"`
	} `json:"data"`
	Meta struct {
		Path     string `json:"path"`
		Total    int    `json:"total"`
		Page     int    `json:"page"`
		PageSize int    `json:"pageSize"`
		HasNext  bool   `json:"hasNext"`
	} `json:"meta"`
}

// problem is the RFC 9457 (application/problem+json) error body the API returns.
type problem struct {
	Code   string              `json:"code"`
	Title  string              `json:"title"`
	Detail string              `json:"detail"`
	Status int                 `json:"status"`
	Issues map[string][]string `json:"issues"`
}

func (p problem) Error() string {
	msg := p.Title
	if p.Detail != "" {
		msg += ": " + p.Detail
	}
	for field, issues := range p.Issues {
		msg += fmt.Sprintf(" [%s: %s]", field, strings.Join(issues, "; "))
	}
	if p.Code != "" {
		msg = p.Code + " " + msg
	}
	return fmt.Sprintf("gal.games API %d: %s", p.Status, msg)
}
