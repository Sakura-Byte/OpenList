package galgames

import (
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
)

const defaultSourceNote = "来自 梓澪の妙妙屋（gal.games），本站不保证第三方资源质量"

// Addition configures a mount of the gal.games (梓澪の妙妙屋, formerly zi0/zi8)
// public file library.
type Addition struct {
	driver.RootPath
	APIURL     string `json:"api_url" type:"string" required:"true" default:"https://api.gal.games/v1" help:"Base URL of the public JSON API, including /v1"`
	PageSize   int    `json:"page_size" type:"number" default:"200" help:"Items requested per listing page, 1-200"`
	SourceNote string `json:"source_note" type:"string" default:"来自 梓澪の妙妙屋（gal.games），本站不保证第三方资源质量" help:"Default source attribution shown on directories"`
}

var config = driver.Config{
	Name:        "GalGames",
	LocalSort:   true,
	NoUpload:    true,
	DefaultRoot: "/",
}

func init() {
	op.RegisterDriver(func() driver.Driver {
		return &GalGames{}
	})
}
