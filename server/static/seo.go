package static

import (
	"html"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
	"github.com/pkg/errors"
)

type seoInjection struct {
	title       string
	description string
	canonical   string
	ogTitle     string
	ogDesc      string
	ogImage     string
	ogURL       string
	robots      string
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
	siteTitle := setting.GetStr(conf.SiteTitle)

	if vfsPath == "/" {
		robots := ""
		if viewNoIndex {
			robots = "noindex, follow"
		}
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{
			canonical: buildCanonicalURL(c, vfsToRoutePath(guest, "/")),
			robots:    robots,
		})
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
			if cleanRoute != "/" {
				title = formatPageTitle(path.Base(vfsPath), siteTitle)
			}
			robots := ""
			if viewNoIndex {
				robots = "noindex, follow"
			}
			canonURL := buildCanonicalURL(c, vfsToRoutePath(guest, vfsPath))
			writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{
				title:     title,
				canonical: canonURL,
				ogTitle:   title,
				ogURL:     canonURL,
				robots:    robots,
			})
			return
		}
		writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{})
		return
	}

	ctx := driver.WithCrawlerTraversal(c.Request.Context())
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

	title := seoMeta.Title
	if title == "" && cleanRoute != "/" {
		title = path.Base(vfsPath)
	}
	pageTitle := formatPageTitle(title, siteTitle)
	canonURL := buildCanonicalURL(c, vfsToRoutePath(guest, canonicalVFS))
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

	writeSEOHTML(c, http.StatusOK, conf.IndexHtml, seoInjection{
		title:       pageTitle,
		description: seoMeta.Description,
		canonical:   canonURL,
		ogTitle:     pageTitle,
		ogDesc:      seoMeta.Description,
		ogImage:     image,
		ogURL:       canonURL,
		robots:      robots,
	})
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
