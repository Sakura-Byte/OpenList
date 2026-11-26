package driver

import (
	"context"
	"strings"
)

type crawlerTraversalKey struct{}

func WithCrawlerTraversal(ctx context.Context) context.Context {
	return context.WithValue(ctx, crawlerTraversalKey{}, true)
}

func IsCrawlerTraversal(ctx context.Context) bool {
	v, _ := ctx.Value(crawlerTraversalKey{}).(bool)
	return v
}

var crawlerTokens = []string{
	"googlebot", "inspectiontool", "googleother", "adsbot-google", "mediapartners-google",
	"bingbot", "adidxbot", "msnbot",
	"slurp", "duckduckbot", "baiduspider", "yandexbot", "yandeximages",
	"applebot", "bytespider", "petalbot", "sogou", "360spider", "yisouspider",
	"semrushbot", "ahrefsbot", "mj12bot", "dotbot", "facebookexternalhit",
	"twitterbot", "telegrambot", "discordbot", "slackbot", "whatsapp", "linkedinbot",
}

func IsCrawlerUserAgent(ua string) bool {
	if ua == "" {
		return false
	}
	lower := strings.ToLower(ua)
	for _, token := range crawlerTokens {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

type SEOMeta struct {
	// RedirectRelPath, when non-empty, indicates the requested storage-relative path
	// moved/renamed (e.g. RJ/VJ/BJ title change or JM title/date/feed rotation) and
	// should 301-redirect to RedirectRelPath (relative to this storage root).
	RedirectRelPath string
	// CanonicalRelPath, when non-empty, is the canonical storage-relative path
	// (e.g. "/所有漫画/2026/10/07/JM42 Title").
	CanonicalRelPath string
	// NoIndex marks ephemeral/feed/tag/ranking pages or unverified paths for "noindex, follow".
	NoIndex     bool
	NotFound    bool
	Title       string
	Description string
	Image       string
}

// SEOResolver resolves SEO metadata, canonical paths, and rename redirects
// strictly from local driver cache without upstream network I/O.
type SEOResolver interface {
	ResolveSEO(ctx context.Context, relPath string) (SEOMeta, error)
}
