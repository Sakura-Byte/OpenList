package static

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
	"github.com/pkg/errors"
)

const (
	seoMaxDescRunes       = 160
	seoListingTimeout     = 75 * time.Millisecond
	defaultNoscriptPhrase = "<noscript>you need to enable javascript to run this app.</noscript>"
)

var (
	htmlCommentRe     = regexp.MustCompile(`(?s)<!--.*?-->`)
	scriptStyleTagRe  = regexp.MustCompile(`(?is)<(script|style)\b[^>]*>.*?</(script|style)>`)
	fencedCodeBlockRe = regexp.MustCompile("(?s)```.*?```")
	mdImageRe         = regexp.MustCompile(`!\[[^\]]*\]\([^)]*\)`)
	mdLinkRe          = regexp.MustCompile(`\[([^\]]+)\]\([^)]*\)`)
	bareURLRe         = regexp.MustCompile(`https?://[^\s<>)"']+`)
	ghAlertMarkerRe   = regexp.MustCompile(`(?i)\[!(?:NOTE|TIP|IMPORTANT|WARNING|CAUTION)\]`)
	htmlTagRe         = regexp.MustCompile(`<[^>]+>`)
	tableSepLineRe    = regexp.MustCompile(`(?m)^\s*\|?(?:\s*:?-+:?\s*\|)+\s*:?-+:?\s*\|?\s*$`)
	mdInlineStyleRe   = regexp.MustCompile(`[*_~` + "`" + `]+`)
	mdBlockCharRe     = regexp.MustCompile(`[#>|]+`)
)

type breadcrumbCrumb struct {
	Name string
	URL  string
}

type seoInjection struct {
	title        string
	heading      string
	description  string
	canonical    string
	siteName     string
	ogTitle      string
	ogDesc       string
	ogImage      string
	ogURL        string
	ogType       string
	robots       string
	jsonLD       string
	noscriptHTML string
}

func serveIndexHTML(c *gin.Context) {
	routePath, ok := stripBaseRoutePath(c.Request.URL.Path)
	if !ok {
		writeSEOHTML(c, http.StatusNotFound, conf.IndexHtml, seoInjection{robots: "noindex"})
		return
	}
	cleanRoute := utils.FixAndCleanPath(routePath)

	if strings.HasPrefix(cleanRoute, "/@manage") {
		writeSEOHTML(c, http.StatusOK, conf.ManageHtml, seoInjection{robots: "noindex, nofollow"})
		return
	}
	if strings.HasPrefix(cleanRoute, "/@login") {
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{robots: "noindex, nofollow"})
		return
	}
	if strings.HasPrefix(cleanRoute, "/@") {
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{})
		return
	}

	guest, err := op.GetGuest()
	if err != nil || guest == nil || guest.Disabled {
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{})
		return
	}

	vfsPath, err := guest.JoinPath(routePath)
	if err != nil {
		writeSEOHTML(c, http.StatusNotFound, conf.IndexHtml, seoInjection{robots: "noindex"})
		return
	}

	meta, metaErr := op.GetNearestMeta(vfsPath)
	if metaErr != nil && !errors.Is(errors.Cause(metaErr), errs.MetaNotFound) {
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{})
		return
	}
	if common.IsHidden(guest, meta, vfsPath) {
		writeSEOHTML(c, http.StatusNotFound, conf.IndexHtml, seoInjection{robots: "noindex"})
		return
	}
	if !common.CanAccess(guest, meta, vfsPath, "") {
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{robots: "noindex"})
		return
	}

	view := c.Query("view")
	viewNoIndex := view == "reader" || view == "files"
	siteTitle := strings.TrimSpace(setting.GetStr(conf.SiteTitle))
	siteDesc := CleanSEOText(setting.GetStr(conf.SiteDescription))

	ctx := driver.WithCrawlerTraversal(c.Request.Context())

	if vfsPath == "/" {
		robots := ""
		if viewNoIndex {
			robots = "noindex, follow"
		}
		var desc string
		if storage, actualPath, sErr := op.GetStorageAndActualPath("/"); sErr == nil {
			if sr, ok := storage.(driver.SEOResolver); ok {
				if resolved, rErr := sr.ResolveSEO(ctx, actualPath); rErr == nil && resolved.Description != "" {
					desc = resolved.Description
				}
			}
		}
		if desc == "" {
			desc = buildTier2MetaDescription(meta, "/")
		}
		if desc == "" && siteDesc != "" {
			desc = siteDesc
		}
		if desc == "" {
			desc, _ = buildTier3FSDescription(ctx, "/", guest, meta)
		}
		if desc == "" {
			desc = siteTitle
		}
		canonRoute := vfsToRoutePath(guest, "/")
		canonURL := buildCanonicalURL(c, canonRoute)
		heading := siteTitle
		if heading == "" {
			heading = "OpenList"
		}
		inj := seoInjection{
			title:       siteTitle,
			heading:     heading,
			description: desc,
			canonical:   canonURL,
			siteName:    siteTitle,
			ogTitle:     heading,
			ogDesc:      desc,
			ogURL:       canonURL,
			ogType:      "website",
			robots:      robots,
		}
		if robots == "" {
			crumbs := buildBreadcrumbs(c, siteTitle, canonRoute)
			inj.jsonLD = buildSEOJSONLD(heading, desc, canonURL, false, crumbs)
			inj.noscriptHTML = buildNoscriptHTML(heading, desc, crumbs)
		}
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, inj)
		return
	}

	storage, actualPath, err := op.GetStorageAndActualPath(vfsPath)
	if err != nil {
		if errors.Is(errors.Cause(err), errs.StorageNotFound) {
			if len(op.GetStorageVirtualFilesByPath(vfsPath)) == 0 {
				writeSEOHTML(c, http.StatusNotFound, conf.IndexHtml, seoInjection{robots: "noindex"})
				return
			}
			var title string
			heading := path.Base(vfsPath)
			if cleanRoute != "/" {
				title = formatPageTitle(heading, siteTitle)
			}
			robots := ""
			if viewNoIndex {
				robots = "noindex, follow"
			}
			desc := buildTier2MetaDescription(meta, vfsPath)
			if desc == "" {
				desc, _ = buildTier3FSDescription(ctx, vfsPath, guest, meta)
			}
			if desc == "" {
				desc = resolveTier4Description(siteDesc, siteTitle)
			}
			canonRoute := vfsToRoutePath(guest, vfsPath)
			canonURL := buildCanonicalURL(c, canonRoute)
			inj := seoInjection{
				title:       title,
				heading:     heading,
				description: desc,
				canonical:   canonURL,
				siteName:    siteTitle,
				ogTitle:     title,
				ogDesc:      desc,
				ogURL:       canonURL,
				ogType:      "website",
				robots:      robots,
			}
			if robots == "" {
				crumbs := buildBreadcrumbs(c, siteTitle, canonRoute)
				inj.jsonLD = buildSEOJSONLD(heading, desc, canonURL, false, crumbs)
				inj.noscriptHTML = buildNoscriptHTML(heading, desc, crumbs)
			}
			writeSEOHTML(c, http.StatusOK, conf.IndexHtml, inj)
			return
		}
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{})
		return
	}

	publicAliasPath := findPublicAliasPath(guest, vfsPath)
	canonicalVFS := vfsPath
	noIndex := viewNoIndex || publicAliasPath != ""
	var seoMeta driver.SEOMeta

	if sr, ok := storage.(driver.SEOResolver); ok {
		resolved, seoErr := sr.ResolveSEO(ctx, actualPath)
		if seoErr == nil {
			if resolved.RedirectRelPath != "" {
				targetVFS := utils.GetFullPath(utils.GetActualMountPath(storage.GetStorage().MountPath), resolved.RedirectRelPath)
				if publicAliasPath != "" {
					if aliasTarget := findPublicAliasPath(guest, targetVFS); aliasTarget != "" {
						targetVFS = aliasTarget
					}
				}
				if !utils.IsSubPath(guest.BasePath, targetVFS) {
					writeSEOHTML(c, http.StatusNotFound, conf.IndexHtml, seoInjection{robots: "noindex"})
					return
				}
				tMeta, tErr := op.GetNearestMeta(targetVFS)
				if tErr != nil && !errors.Is(errors.Cause(tErr), errs.MetaNotFound) {
					writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{robots: "noindex"})
					return
				}
				if common.IsHidden(guest, tMeta, targetVFS) {
					writeSEOHTML(c, http.StatusNotFound, conf.IndexHtml, seoInjection{robots: "noindex"})
					return
				}
				if !common.CanAccess(guest, tMeta, targetVFS, "") {
					writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{robots: "noindex"})
					return
				}
				if !utils.PathEqual(targetVFS, vfsPath) {
					targetRoute := addBaseRoutePath(vfsToRoutePath(guest, targetVFS))
					targetURL := utils.EncodePath(targetRoute, true)
					if c.Request.URL.RawQuery != "" {
						targetURL += "?" + c.Request.URL.RawQuery
					}
					c.Redirect(http.StatusMovedPermanently, targetURL)
					return
				}
			}
			if resolved.NotFound {
				if len(op.GetStorageVirtualFilesByPath(vfsPath)) == 0 {
					writeSEOHTML(c, http.StatusNotFound, conf.IndexHtml, seoInjection{robots: "noindex"})
					return
				}
				resolved = driver.SEOMeta{Title: path.Base(vfsPath)}
			}
			seoMeta = resolved
			if seoMeta.CanonicalRelPath != "" {
				cand := utils.GetFullPath(utils.GetActualMountPath(storage.GetStorage().MountPath), seoMeta.CanonicalRelPath)
				if isGuestAccessible(guest, cand) {
					canonicalVFS = cand
				}
			}
			if seoMeta.NoIndex {
				noIndex = true
			}
		}
	}

	if aliasCanon := findPublicAliasPath(guest, canonicalVFS); aliasCanon != "" {
		canonicalVFS = aliasCanon
	} else if publicAliasPath != "" && canonicalVFS == vfsPath {
		canonicalVFS = publicAliasPath
	}

	desc := seoMeta.Description
	isFile := false
	if desc == "" {
		desc = buildTier2MetaDescription(meta, vfsPath)
	}
	if desc == "" {
		var detectedFile bool
		desc, detectedFile = buildTier3FSDescription(ctx, vfsPath, guest, meta)
		isFile = detectedFile
	} else {
		isFile = detectIsFileFast(ctx, vfsPath, guest, meta)
	}
	if desc == "" {
		desc = resolveTier4Description(siteDesc, siteTitle)
	}

	title := seoMeta.Title
	if title == "" && cleanRoute != "/" {
		title = path.Base(vfsPath)
	}
	heading := title
	if heading == "" {
		heading = siteTitle
	}
	pageTitle := formatPageTitle(title, siteTitle)
	canonRoute := vfsToRoutePath(guest, canonicalVFS)
	canonURL := buildCanonicalURL(c, canonRoute)
	image := seoMeta.Image
	if strings.HasPrefix(image, "/") {
		if origin := requestOrigin(c); origin != "" {
			image = origin + image
		}
	}
	robots := ""
	if noIndex {
		robots = "noindex, follow"
	}
	ogType := "website"
	if isFile {
		ogType = "article"
	}

	inj := seoInjection{
		title:       pageTitle,
		heading:     heading,
		description: desc,
		canonical:   canonURL,
		siteName:    siteTitle,
		ogTitle:     pageTitle,
		ogDesc:      desc,
		ogImage:     image,
		ogURL:       canonURL,
		ogType:      ogType,
		robots:      robots,
	}
	if robots == "" {
		crumbs := buildBreadcrumbs(c, siteTitle, canonRoute)
		inj.jsonLD = buildSEOJSONLD(heading, desc, canonURL, isFile, crumbs)
		inj.noscriptHTML = buildNoscriptHTML(heading, desc, crumbs)
	}
	writeSEOHTML(c, http.StatusOK, conf.IndexHtml, inj)
}

func resolveTier4Description(siteDesc, siteTitle string) string {
	if siteDesc != "" {
		return siteDesc
	}
	return siteTitle
}

// buildTier2MetaDescription extracts a clean plain-text summary strictly from
// resolved site Meta (SourceNote, Header, Readme), physically isolated from
// promotions and notices, and stripping any data-nosnippet subtrees.
func buildTier2MetaDescription(meta *model.Meta, vfsPath string) string {
	if meta == nil {
		return ""
	}
	var parts []string
	if meta.SourceNote != "" && common.MetaCoversPath(meta.Path, vfsPath, meta.SourceSub) {
		if cleaned := CleanSEOText(meta.SourceNote); cleaned != "" {
			parts = append(parts, cleaned)
		}
	}
	if meta.Header != "" && common.MetaCoversPath(meta.Path, vfsPath, meta.HeaderSub) && !isSingleRemoteURL(meta.Header) {
		if cleaned := CleanSEOText(meta.Header); cleaned != "" {
			parts = append(parts, cleaned)
		}
	}
	if meta.Readme != "" && common.MetaCoversPath(meta.Path, vfsPath, meta.RSub) && !isSingleRemoteURL(meta.Readme) {
		if cleaned := CleanSEOText(meta.Readme); cleaned != "" {
			parts = append(parts, cleaned)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return truncateSEORunes(strings.Join(parts, " · "), seoMaxDescRunes)
}

func isSingleRemoteURL(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if strings.ContainsAny(trimmed, " \t\r\n") {
		return false
	}
	return strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://")
}

// StripDataNosnippet removes HTML elements carrying the data-nosnippet attribute
// (including nested matching tags) so embedded sponsor blocks never leak into SEO.
func StripDataNosnippet(input string) string {
	if !strings.Contains(strings.ToLower(input), "data-nosnippet") {
		return input
	}
	var out strings.Builder
	out.Grow(len(input))

	i := 0
	n := len(input)
	for i < n {
		ltRel := strings.IndexByte(input[i:], '<')
		if ltRel < 0 {
			out.WriteString(input[i:])
			break
		}
		lt := i + ltRel
		out.WriteString(input[i:lt])

		gtRel := strings.IndexByte(input[lt:], '>')
		if gtRel < 0 {
			out.WriteString(input[lt:])
			break
		}
		gt := lt + gtRel
		rawTag := input[lt : gt+1]
		tagName, isClosing, selfClosing, hasNoSnippet := parseHTMLTagHeader(rawTag)
		if !isClosing && tagName != "" && hasNoSnippet {
			if selfClosing || isVoidHTMLTag(tagName) {
				i = gt + 1
				continue
			}
			depth := 1
			cursor := gt + 1
			for cursor < n && depth > 0 {
				nextLtRel := strings.IndexByte(input[cursor:], '<')
				if nextLtRel < 0 {
					cursor = n
					break
				}
				nextLt := cursor + nextLtRel
				nextGtRel := strings.IndexByte(input[nextLt:], '>')
				if nextGtRel < 0 {
					cursor = n
					break
				}
				nextGt := nextLt + nextGtRel
				innerTag := input[nextLt : nextGt+1]
				innerName, innerClosing, innerSelf, _ := parseHTMLTagHeader(innerTag)
				if strings.EqualFold(innerName, tagName) {
					if innerClosing {
						depth--
					} else if !innerSelf && !isVoidHTMLTag(innerName) {
						depth++
					}
				}
				cursor = nextGt + 1
			}
			i = cursor
			continue
		}
		out.WriteString(rawTag)
		i = gt + 1
	}
	return out.String()
}

func parseHTMLTagHeader(rawTag string) (name string, isClosing bool, selfClosing bool, hasNoSnippet bool) {
	if len(rawTag) < 3 || rawTag[0] != '<' || rawTag[len(rawTag)-1] != '>' {
		return "", false, false, false
	}
	inner := strings.TrimSpace(rawTag[1 : len(rawTag)-1])
	if inner == "" || strings.HasPrefix(inner, "!") || strings.HasPrefix(inner, "?") {
		return "", false, false, false
	}
	if strings.HasSuffix(inner, "/") {
		selfClosing = true
		inner = strings.TrimSpace(inner[:len(inner)-1])
	}
	if strings.HasPrefix(inner, "/") {
		isClosing = true
		inner = strings.TrimSpace(inner[1:])
	}
	endName := 0
	for endName < len(inner) {
		ch := inner[endName]
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' || ch == '/' {
			break
		}
		endName++
	}
	if endName == 0 {
		return "", false, false, false
	}
	name = strings.ToLower(inner[:endName])
	attrs := strings.ToLower(inner[endName:])
	if idx := strings.Index(attrs, "data-nosnippet"); idx >= 0 {
		beforeOK := idx == 0 || isHTMLAttrBoundary(attrs[idx-1])
		afterIdx := idx + len("data-nosnippet")
		afterOK := afterIdx == len(attrs) || isHTMLAttrBoundary(attrs[afterIdx]) || attrs[afterIdx] == '='
		if beforeOK && afterOK {
			hasNoSnippet = true
		}
	}
	return name, isClosing, selfClosing, hasNoSnippet
}

func isHTMLAttrBoundary(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' || ch == '/' || ch == '"' || ch == '\''
}

func isVoidHTMLTag(tag string) bool {
	switch tag {
	case "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr":
		return true
	default:
		return false
	}
}

// CleanSEOText strips data-nosnippet blocks, scripts/styles, Markdown syntax,
// bare URLs, HTML tags, and decorative emoji clutter, returning collapsed text.
func CleanSEOText(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	s := StripDataNosnippet(raw)
	s = htmlCommentRe.ReplaceAllString(s, " ")
	s = scriptStyleTagRe.ReplaceAllString(s, " ")
	s = fencedCodeBlockRe.ReplaceAllString(s, " ")
	s = mdImageRe.ReplaceAllString(s, " ")
	s = mdLinkRe.ReplaceAllString(s, "$1")
	s = bareURLRe.ReplaceAllString(s, " ")
	s = ghAlertMarkerRe.ReplaceAllString(s, " ")
	s = tableSepLineRe.ReplaceAllString(s, " ")
	s = htmlTagRe.ReplaceAllString(s, " ")
	s = html.UnescapeString(s)
	s = mdInlineStyleRe.ReplaceAllString(s, "")
	s = mdBlockCharRe.ReplaceAllString(s, " ")
	s = strings.Map(func(r rune) rune {
		if isDecorativeEmojiRune(r) {
			return ' '
		}
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return ""
	}
	return truncateSEORunes(strings.Join(fields, " "), seoMaxDescRunes)
}

func isDecorativeEmojiRune(r rune) bool {
	switch {
	case r >= 0x1F300 && r <= 0x1FAFF:
		return true
	case r >= 0x2600 && r <= 0x27BF:
		return true
	case r >= 0xFE00 && r <= 0xFE0F:
		return true
	case r == 0x200D || r == 0x20E3:
		return true
	default:
		return false
	}
}

func truncateSEORunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(strings.TrimSpace(s))
	if len(runes) <= maxRunes {
		return string(runes)
	}
	if maxRunes <= 1 {
		return string(runes[:maxRunes])
	}
	return strings.TrimSpace(string(runes[:maxRunes-1])) + "…"
}

func detectIsFileFast(baseCtx context.Context, vfsPath string, guest *model.User, meta *model.Meta) bool {
	if vfsPath == "/" {
		return false
	}
	tCtx, cancel := context.WithTimeout(baseCtx, seoListingTimeout)
	defer cancel()
	tCtx = context.WithValue(tCtx, conf.UserKey, guest)
	tCtx = context.WithValue(tCtx, conf.MetaKey, meta)
	obj, err := fs.Get(tCtx, vfsPath, &fs.GetArgs{NoLog: true})
	return err == nil && obj != nil && !obj.IsDir()
}

func buildTier3FSDescription(baseCtx context.Context, vfsPath string, guest *model.User, meta *model.Meta) (string, bool) {
	tCtx, cancel := context.WithTimeout(baseCtx, seoListingTimeout)
	defer cancel()
	tCtx = context.WithValue(tCtx, conf.UserKey, guest)
	tCtx = context.WithValue(tCtx, conf.MetaKey, meta)

	if vfsPath != "/" {
		if obj, err := fs.Get(tCtx, vfsPath, &fs.GetArgs{NoLog: true}); err == nil && obj != nil && !obj.IsDir() {
			parts := []string{obj.GetName(), formatHumanBytes(obj.GetSize()), describeFileCategory(obj.GetName())}
			if !obj.ModTime().IsZero() && obj.ModTime().Year() > 1971 {
				parts = append(parts, obj.ModTime().UTC().Format("2006-01-02"))
			}
			return truncateSEORunes(strings.Join(parts, " · "), seoMaxDescRunes), true
		}
	}

	objs, err := fs.List(tCtx, vfsPath, &fs.ListArgs{NoLog: true})
	if err != nil || len(objs) == 0 {
		return "", false
	}

	var dirCount, fileCount int
	sampleNames := make([]string, 0, 4)
	for _, obj := range objs {
		if obj == nil {
			continue
		}
		if obj.IsDir() {
			dirCount++
		} else {
			if strings.EqualFold(obj.GetName(), "readme.md") {
				continue
			}
			fileCount++
		}
		if len(sampleNames) < 4 {
			sampleNames = append(sampleNames, obj.GetName())
		}
	}
	if dirCount == 0 && fileCount == 0 {
		return "", false
	}

	var countSummary string
	switch {
	case dirCount > 0 && fileCount > 0:
		countSummary = fmt.Sprintf("包含 %d 个文件夹、%d 个文件", dirCount, fileCount)
	case dirCount > 0:
		countSummary = fmt.Sprintf("包含 %d 个文件夹", dirCount)
	default:
		countSummary = fmt.Sprintf("包含 %d 个文件", fileCount)
	}
	if len(sampleNames) > 0 {
		suffix := ""
		if dirCount+fileCount > len(sampleNames) {
			suffix = " 等"
		}
		countSummary += "：" + strings.Join(sampleNames, "、") + suffix
	}
	return truncateSEORunes(countSummary, seoMaxDescRunes), false
}

func formatHumanBytes(size int64) string {
	if size < 1024 {
		return fmt.Sprintf("%d B", max(size, 0))
	}
	units := []string{"KB", "MB", "GB", "TB"}
	val := float64(size)
	uIdx := -1
	for val >= 1024 && uIdx+1 < len(units) {
		val /= 1024
		uIdx++
	}
	if val >= 100 {
		return fmt.Sprintf("%.0f %s", val, units[uIdx])
	}
	return fmt.Sprintf("%.1f %s", val, units[uIdx])
}

func describeFileCategory(filename string) string {
	ext := utils.Ext(filename)
	switch utils.GetFileType(filename) {
	case conf.VIDEO:
		return "视频文件"
	case conf.AUDIO:
		return "音频文件"
	case conf.IMAGE:
		return "图片文件"
	case conf.TEXT:
		return "文本文件"
	}
	switch ext {
	case "zip", "7z", "rar", "tar", "gz", "bz2", "xz", "001":
		return "压缩包"
	case "pdf":
		return "PDF 文档"
	case "epub", "mobi", "azw3", "cbz":
		return "电子书"
	case "iso", "mdf":
		return "光盘镜像"
	case "exe", "msi", "apk", "dmg":
		return "安装包"
	default:
		if ext != "" {
			return strings.ToUpper(ext) + " 文件"
		}
		return "文件"
	}
}

func buildBreadcrumbs(c *gin.Context, siteTitle, routePath string) []breadcrumbCrumb {
	homeName := siteTitle
	if homeName == "" {
		homeName = "Home"
	}
	clean := utils.FixAndCleanPath(routePath)
	crumbs := []breadcrumbCrumb{
		{Name: homeName, URL: buildCanonicalURL(c, "/")},
	}
	if clean == "/" {
		return crumbs
	}
	segments := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	acc := ""
	for _, seg := range segments {
		if seg == "" {
			continue
		}
		acc += "/" + seg
		crumbs = append(crumbs, breadcrumbCrumb{
			Name: seg,
			URL:  buildCanonicalURL(c, acc),
		})
	}
	return crumbs
}

func buildSEOJSONLD(name, desc, canonURL string, isFile bool, crumbs []breadcrumbCrumb) string {
	items := make([]map[string]any, 0, len(crumbs))
	for i, c := range crumbs {
		entry := map[string]any{
			"@type":    "ListItem",
			"position": i + 1,
			"name":     c.Name,
		}
		if c.URL != "" {
			entry["item"] = c.URL
		}
		items = append(items, entry)
	}
	entityType := "CollectionPage"
	if isFile {
		entityType = "MediaObject"
	}
	entity := map[string]any{
		"@type": entityType,
		"name":  name,
	}
	if desc != "" {
		entity["description"] = desc
	}
	if canonURL != "" {
		entity["url"] = canonURL
	}
	graph := map[string]any{
		"@context": "https://schema.org",
		"@graph": []any{
			map[string]any{
				"@type":           "BreadcrumbList",
				"itemListElement": items,
			},
			entity,
		},
	}
	raw, err := json.Marshal(graph)
	if err != nil {
		return ""
	}
	return jsLineSepReplacer.Replace(string(raw))
}

func buildNoscriptHTML(heading, desc string, crumbs []breadcrumbCrumb) string {
	var b strings.Builder
	b.WriteString("<noscript><main>")
	if heading != "" {
		b.WriteString("<h1>" + html.EscapeString(heading) + "</h1>")
	}
	if desc != "" {
		b.WriteString("<p>" + html.EscapeString(desc) + "</p>")
	}
	if len(crumbs) > 0 {
		b.WriteString(`<nav aria-label="Breadcrumb">`)
		for i, crumb := range crumbs {
			if i > 0 {
				b.WriteString(" / ")
			}
			b.WriteString(`<a href="` + html.EscapeString(crumb.URL) + `">` + html.EscapeString(crumb.Name) + `</a>`)
		}
		b.WriteString("</nav>")
	}
	b.WriteString("</main></noscript>")
	return b.String()
}

func baseURLPath() string {
	if conf.URL == nil || conf.URL.Path == "" || conf.URL.Path == "/" {
		return ""
	}
	base := utils.FixAndCleanPath(conf.URL.Path)
	if base == "/" {
		return ""
	}
	return strings.TrimSuffix(base, "/")
}

func stripBaseRoutePath(reqPath string) (string, bool) {
	if reqPath == "" {
		reqPath = "/"
	}
	base := baseURLPath()
	if base != "" {
		if reqPath == base {
			return "/", true
		}
		if strings.HasPrefix(reqPath, base+"/") {
			reqPath = strings.TrimPrefix(reqPath, base)
		} else {
			return "", false
		}
	}
	if !strings.HasPrefix(reqPath, "/") {
		reqPath = "/" + reqPath
	}
	return reqPath, true
}

func addBaseRoutePath(routePath string) string {
	routePath = utils.FixAndCleanPath(routePath)
	base := baseURLPath()
	if base == "" {
		return routePath
	}
	if routePath == "/" {
		return base
	}
	return base + routePath
}

func vfsToRoutePath(guest *model.User, vfsPath string) string {
	if guest == nil {
		return utils.FixAndCleanPath(vfsPath)
	}
	rel := utils.RelativePath(guest.BasePath, vfsPath)
	if rel == "" {
		return "/"
	}
	return "/" + rel
}

func requestOrigin(c *gin.Context) string {
	if conf.Conf != nil && (strings.HasPrefix(conf.Conf.SiteURL, "http://") || strings.HasPrefix(conf.Conf.SiteURL, "https://")) {
		if u, err := url.Parse(conf.Conf.SiteURL); err == nil && u.Scheme != "" && u.Host != "" {
			return u.Scheme + "://" + u.Host
		}
	}
	if conf.URL != nil && conf.URL.Scheme != "" && conf.URL.Host != "" {
		return conf.URL.Scheme + "://" + conf.URL.Host
	}
	if c != nil && c.Request != nil {
		host := c.Request.Header.Get("X-Forwarded-Host")
		if host == "" {
			host = c.Request.Host
		}
		if host != "" {
			scheme := "http"
			if c.Request.TLS != nil || strings.EqualFold(c.Request.Header.Get("X-Forwarded-Proto"), "https") {
				scheme = "https"
			}
			return scheme + "://" + host
		}
	}
	return ""
}

func buildCanonicalURL(c *gin.Context, routePath string) string {
	encoded := utils.EncodePath(addBaseRoutePath(routePath), true)
	if origin := requestOrigin(c); origin != "" {
		return origin + encoded
	}
	return encoded
}

func formatPageTitle(title, siteTitle string) string {
	switch {
	case title != "" && siteTitle != "":
		return title + " | " + siteTitle
	case title != "":
		return title
	default:
		return siteTitle
	}
}

func findPublicAliasPath(guest *model.User, rawVFSPath string) string {
	rawVFSPath = utils.FixAndCleanPath(rawVFSPath)
	best := ""
	for _, s := range op.GetAllStorages() {
		st := s.GetStorage()
		if st == nil || st.Disabled || st.Status != op.WORK {
			continue
		}
		pubResolver, ok := s.(driver.PublicPathResolver)
		if !ok {
			continue
		}
		pubPath, ok := pubResolver.ResolvePublicPath(rawVFSPath)
		if !ok || pubPath == "" {
			continue
		}
		pubPath = utils.FixAndCleanPath(pubPath)
		if utils.PathEqual(pubPath, rawVFSPath) {
			continue
		}
		if !isGuestAccessible(guest, pubPath) {
			continue
		}
		if best == "" || len(pubPath) < len(best) || (len(pubPath) == len(best) && pubPath < best) {
			best = pubPath
		}
	}
	return best
}

func isGuestAccessible(guest *model.User, vfsPath string) bool {
	if guest == nil || guest.Disabled {
		return false
	}
	vfsPath = utils.FixAndCleanPath(vfsPath)
	if !utils.IsSubPath(guest.BasePath, vfsPath) {
		return false
	}
	meta, err := op.GetNearestMeta(vfsPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		return false
	}
	if common.IsHidden(guest, meta, vfsPath) {
		return false
	}
	return common.CanAccess(guest, meta, vfsPath, "")
}

func injectSEOHTML(doc string, inj seoInjection) string {
	var extra strings.Builder
	if inj.title != "" {
		escapedTitle := "<title>" + html.EscapeString(inj.title) + "</title>"
		lower := strings.ToLower(doc)
		start := strings.Index(lower, "<title>")
		end := -1
		if start >= 0 {
			if relEnd := strings.Index(lower[start:], "</title>"); relEnd >= 0 {
				end = start + relEnd + len("</title>")
			}
		}
		if start >= 0 && end > start {
			doc = doc[:start] + escapedTitle + doc[end:]
		} else {
			extra.WriteString(escapedTitle)
		}
	}
	if inj.robots != "" {
		extra.WriteString(`<meta name="robots" content="` + html.EscapeString(inj.robots) + `" />`)
	}
	if inj.description != "" {
		extra.WriteString(`<meta name="description" content="` + html.EscapeString(inj.description) + `" />`)
	}
	if inj.canonical != "" {
		extra.WriteString(`<link rel="canonical" href="` + html.EscapeString(inj.canonical) + `" />`)
	}
	if inj.siteName != "" && (inj.canonical != "" || inj.ogTitle != "") {
		extra.WriteString(`<meta property="og:site_name" content="` + html.EscapeString(inj.siteName) + `" />`)
	}
	if inj.ogType != "" {
		extra.WriteString(`<meta property="og:type" content="` + html.EscapeString(inj.ogType) + `" />`)
	}
	if inj.ogTitle != "" {
		extra.WriteString(`<meta property="og:title" content="` + html.EscapeString(inj.ogTitle) + `" />`)
	}
	if inj.ogDesc != "" {
		extra.WriteString(`<meta property="og:description" content="` + html.EscapeString(inj.ogDesc) + `" />`)
	}
	if inj.ogImage != "" {
		extra.WriteString(`<meta property="og:image" content="` + html.EscapeString(inj.ogImage) + `" />`)
	}
	if inj.ogURL != "" {
		extra.WriteString(`<meta property="og:url" content="` + html.EscapeString(inj.ogURL) + `" />`)
	}
	if inj.canonical != "" || inj.ogTitle != "" || inj.ogImage != "" {
		card := "summary"
		if inj.ogImage != "" {
			card = "summary_large_image"
		}
		extra.WriteString(`<meta name="twitter:card" content="` + card + `" />`)
	}
	if inj.robots == "" && inj.jsonLD != "" {
		extra.WriteString(`<script type="application/ld+json">` + inj.jsonLD + `</script>`)
	}

	if inj.robots == "" && inj.noscriptHTML != "" {
		lowerDoc := strings.ToLower(doc)
		if nsIdx := strings.Index(lowerDoc, defaultNoscriptPhrase); nsIdx >= 0 {
			doc = doc[:nsIdx] + inj.noscriptHTML + doc[nsIdx+len(defaultNoscriptPhrase):]
		}
	}

	if extra.Len() == 0 {
		return doc
	}
	tags := extra.String()
	lower := strings.ToLower(doc)
	if idx := strings.Index(lower, "</head>"); idx >= 0 {
		return doc[:idx] + tags + doc[idx:]
	}
	if idx := strings.Index(lower, "<body"); idx >= 0 {
		return doc[:idx] + "<head>" + tags + "</head>" + doc[idx:]
	}
	if idx := strings.Index(lower, "</html>"); idx >= 0 {
		return doc[:idx] + "<head>" + tags + "</head>" + doc[idx:]
	}
	return doc + tags
}

func writeSEOHTML(c *gin.Context, status int, baseHTML string, inj seoInjection) {
	if inj.robots != "" {
		c.Header("X-Robots-Tag", inj.robots)
	}
	c.Header("Content-Type", "text/html; charset=utf-8")
	c.Status(status)
	if c.Request.Method != http.MethodHead {
		_, _ = c.Writer.WriteString(injectSEOHTML(baseHTML, inj))
	}
	c.Writer.Flush()
	c.Writer.WriteHeaderNow()
}
