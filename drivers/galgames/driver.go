package galgames

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	stdpath "path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
)

const (
	defaultAPIURL   = "https://api.gal.games/v1"
	maxPageSize     = 200
	maxListPages    = 500
	linkCacheExpiry = 30 * time.Minute
	maxReadmeBytes  = 64 << 10
)

var readmePasswordPattern = regexp.MustCompile(`(?im)^[>\-\*\s]*(?:解压密码|解压码|密码)\s*[:：]\s*([^\r\n]+)`)

type shallowDirSnapshot struct {
	readmePath string
	coverName  string
	cachedAt   time.Time
}

type cachedDirInfoEntry struct {
	info     *driver.DirInfo
	cachedAt time.Time
}

// GalGames lists the public file library of gal.games. Listing uses
// GET /files?path=…&page=…&pageSize=…; downloads use GET /files/download?path=…,
// which answers 302 with a presigned (7-day) object-storage URL.
type GalGames struct {
	model.Storage
	Addition

	mu          sync.RWMutex
	shallowDirs map[string]shallowDirSnapshot
	dirInfos    map[string]cachedDirInfoEntry
}

func (d *GalGames) Config() driver.Config {
	return config
}

func (d *GalGames) GetAddition() driver.Additional {
	return &d.Addition
}

func (d *GalGames) Init(ctx context.Context) error {
	changed := false
	apiURL := strings.TrimRight(strings.TrimSpace(d.APIURL), "/")
	if apiURL == "" {
		apiURL = defaultAPIURL
	}
	u, err := url.Parse(apiURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid gal.games API URL %q", d.APIURL)
	}
	if apiURL != d.APIURL {
		d.APIURL = apiURL
		changed = true
	}
	if d.PageSize <= 0 || d.PageSize > maxPageSize {
		d.PageSize = maxPageSize
		changed = true
	}
	root := utils.FixAndCleanPath(d.RootFolderPath)
	if root != d.RootFolderPath {
		d.RootFolderPath = root
		changed = true
	}
	if changed {
		op.MustSaveDriverStorage(d)
	}
	_, err = d.listPage(ctx, apiPath(d.RootFolderPath), 1, 1)
	return err
}

func (d *GalGames) Drop(ctx context.Context) error {
	d.mu.Lock()
	d.shallowDirs = nil
	d.dirInfos = nil
	d.mu.Unlock()
	return nil
}

func (d *GalGames) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	dirPath := utils.FixAndCleanPath(dir.GetPath())
	p := apiPath(dirPath)
	var objs []model.Obj
	for page := 1; page <= maxListPages; page++ {
		resp, err := d.listPage(ctx, p, page, d.PageSize)
		if err != nil {
			return nil, err
		}
		for _, item := range resp.Data {
			objs = append(objs, toObj(item.Attributes))
		}
		if !resp.Meta.HasNext || len(resp.Data) == 0 {
			d.recordShallowDir(dirPath, objs, args.Refresh)
			return objs, nil
		}
	}
	return nil, fmt.Errorf("gal.games listing of %q exceeded %d pages", p, maxListPages)
}

func (d *GalGames) recordShallowDir(dirPath string, objs []model.Obj, refresh bool) shallowDirSnapshot {
	dirPath = utils.FixAndCleanPath(dirPath)
	var snap shallowDirSnapshot
	snap.cachedAt = time.Now()
	for _, obj := range objs {
		if obj == nil || obj.IsDir() {
			continue
		}
		name := obj.GetName()
		if snap.readmePath == "" && strings.EqualFold(name, "readme.md") {
			snap.readmePath = obj.GetPath()
			if snap.readmePath == "" {
				snap.readmePath = stdpath.Join(dirPath, name)
			}
		}
		if isCoverImageName(name) {
			lower := strings.ToLower(name)
			if snap.coverName == "" || strings.HasPrefix(lower, "cover.") || strings.HasPrefix(lower, "folder.") {
				snap.coverName = name
			}
		}
	}
	d.mu.Lock()
	if d.shallowDirs == nil {
		d.shallowDirs = make(map[string]shallowDirSnapshot)
	}
	d.shallowDirs[dirPath] = snap
	if refresh && d.dirInfos != nil {
		delete(d.dirInfos, dirPath)
	}
	d.mu.Unlock()
	return snap
}

func isCoverImageName(name string) bool {
	switch strings.ToLower(stdpath.Ext(name)) {
	case ".jpg", ".jpeg", ".png", ".webp", ".avif":
		return true
	default:
		return false
	}
}

func (d *GalGames) effectiveSourceNote() string {
	note := strings.TrimSpace(d.SourceNote)
	if note == "" {
		return defaultSourceNote
	}
	return note
}

func (d *GalGames) DirInfo(ctx context.Context, actualPath string) (*driver.DirInfo, error) {
	root := d.GetRootPath()
	if root == "" {
		root = "/"
	}
	dirPath := utils.FixAndCleanPath(stdpath.Join(root, actualPath))

	d.mu.RLock()
	if entry, ok := d.dirInfos[dirPath]; ok && time.Since(entry.cachedAt) < linkCacheExpiry {
		cloned := entry.info.Clone()
		d.mu.RUnlock()
		return cloned, nil
	}
	snap, hasSnap := d.shallowDirs[dirPath]
	if hasSnap && time.Since(snap.cachedAt) >= linkCacheExpiry {
		hasSnap = false
	}
	d.mu.RUnlock()

	if !hasSnap && strings.TrimSpace(d.APIURL) != "" {
		pageSize := d.PageSize
		if pageSize <= 0 || pageSize > maxPageSize {
			pageSize = maxPageSize
		}
		resp, err := d.listPage(ctx, apiPath(dirPath), 1, pageSize)
		if err != nil {
			if errs.IsObjectNotFound(err) {
				return nil, err
			}
		} else {
			pageObjs := make([]model.Obj, 0, len(resp.Data))
			for _, item := range resp.Data {
				pageObjs = append(pageObjs, toObj(item.Attributes))
			}
			snap = d.recordShallowDir(dirPath, pageObjs, false)
		}
	}

	info := &driver.DirInfo{
		SourceNote: d.effectiveSourceNote(),
		Cover:      snap.coverName,
	}
	if snap.readmePath != "" {
		if readmeText, err := d.fetchReadme(ctx, snap.readmePath); err == nil && readmeText != "" {
			info.Readme = readmeText
			info.ArchivePasswords = parseReadmePasswords(readmeText)
		}
	}

	d.mu.Lock()
	if d.dirInfos == nil {
		d.dirInfos = make(map[string]cachedDirInfoEntry)
	}
	d.dirInfos[dirPath] = cachedDirInfoEntry{
		info:     info.Clone(),
		cachedAt: time.Now(),
	}
	d.mu.Unlock()

	if info.IsEmpty() {
		return nil, nil
	}
	return info, nil
}

func (d *GalGames) fetchReadme(ctx context.Context, readmePath string) (string, error) {
	link, err := d.Link(ctx, &model.Object{
		Path: readmePath,
		Name: stdpath.Base(readmePath),
	}, model.LinkArgs{})
	if err != nil || link == nil || link.URL == "" {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link.URL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", base.UserAgent)
	client := *base.APIClientFor(d)
	client.Timeout = base.DefaultTimeout
	res, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return "", fmt.Errorf("gal.games readme status %d", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxReadmeBytes))
	if err != nil {
		return "", err
	}
	if !utf8.Valid(raw) {
		return "", nil
	}
	return strings.TrimSpace(string(raw)), nil
}

func parseReadmePasswords(content string) []string {
	matches := readmePasswordPattern.FindAllStringSubmatch(content, -1)
	if len(matches) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]struct{}, len(matches))
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		candidate := strings.TrimSpace(m[1])
		candidate = strings.Trim(candidate, "`*\"' ")
		if candidate == "" || candidate == "无" || strings.EqualFold(candidate, "none") {
			continue
		}
		if _, ok := seen[candidate]; ok {
			continue
		}
		seen[candidate] = struct{}{}
		out = append(out, candidate)
	}
	return out
}

func (d *GalGames) Link(ctx context.Context, file model.Obj, args model.LinkArgs) (*model.Link, error) {
	if file.IsDir() {
		return nil, errs.NotFile
	}
	u := d.APIURL + "/files/download?" + url.Values{"path": {apiPath(file.GetPath())}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", base.UserAgent)
	// Copy the storage's API client so the proxy policy still applies, but stop
	// at the first redirect: resty's NoRedirect client reports the 302 as an
	// error and retries it.
	client := *base.APIClientFor(d)
	client.Timeout = base.DefaultTimeout
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("gal.games download request failed: %w", err)
	}
	defer res.Body.Close()
	switch status := res.StatusCode; {
	case status >= 300 && status < 400:
		loc := res.Header.Get("Location")
		if loc == "" {
			return nil, fmt.Errorf("gal.games download answered %d without Location", status)
		}
		target, err := res.Request.URL.Parse(loc)
		if err != nil {
			return nil, fmt.Errorf("gal.games download returned bad Location %q: %w", loc, err)
		}
		exp := linkCacheExpiry
		return &model.Link{URL: target.String(), Expiration: &exp}, nil
	case status >= 400:
		body, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
		return nil, apiError(status, body)
	default:
		return nil, fmt.Errorf("gal.games download answered %d instead of a redirect", status)
	}
}

func (d *GalGames) listPage(ctx context.Context, p string, page, pageSize int) (*listResponse, error) {
	req := base.RestyFor(d).R().
		SetContext(ctx).
		SetHeader("Accept", "application/vnd.api+json, application/json").
		SetQueryParam("pageSize", strconv.Itoa(pageSize))
	if p != "" {
		req.SetQueryParam("path", p)
	}
	if page > 1 {
		req.SetQueryParam("page", strconv.Itoa(page))
	}
	res, err := req.Get(d.APIURL + "/files")
	if err != nil {
		return nil, fmt.Errorf("gal.games list request failed: %w", err)
	}
	if res.StatusCode() != http.StatusOK {
		return nil, apiError(res.StatusCode(), res.Body())
	}
	var out listResponse
	if err := utils.Json.Unmarshal(res.Body(), &out); err != nil {
		return nil, fmt.Errorf("gal.games list response is not JSON: %w", err)
	}
	return &out, nil
}

// apiPath converts an OpenList path ("/a/b") to the API's form ("a/b"; root is "").
func apiPath(p string) string {
	return strings.Trim(utils.FixAndCleanPath(p), "/")
}

func toObj(a fileAttributes) model.Obj {
	isDir := a.Kind == "dir"
	size := a.Size
	if isDir {
		size = a.TotalBytes
	}
	var modified time.Time
	if a.ModifiedAt != nil {
		modified = *a.ModifiedAt
	}
	p := a.Path
	if p == "" {
		p = a.Name
	}
	return &model.Object{
		ID:       strconv.FormatInt(a.ID, 10),
		Name:     a.Name,
		Path:     "/" + strings.TrimLeft(p, "/"),
		Size:     size,
		Modified: modified,
		IsFolder: isDir,
	}
}

func apiError(status int, body []byte) error {
	var p problem
	if err := utils.Json.Unmarshal(body, &p); err == nil && (p.Title != "" || p.Code != "") {
		if p.Status == 0 {
			p.Status = status
		}
		if status == http.StatusNotFound {
			return fmt.Errorf("%w: %s", errs.ObjectNotFound, p.Error())
		}
		return p
	}
	snippet := strings.TrimSpace(string(body))
	if len(snippet) > 200 {
		snippet = snippet[:200]
	}
	return fmt.Errorf("gal.games API %d: %s", status, snippet)
}

var _ driver.Driver = (*GalGames)(nil)
var _ driver.DirInfoProvider = (*GalGames)(nil)
