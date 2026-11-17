package galgames

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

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
)

// GalGames lists the public file library of gal.games. Listing uses
// GET /files?path=…&page=…&pageSize=…; downloads use GET /files/download?path=…,
// which answers 302 with a presigned (7-day) object-storage URL.
type GalGames struct {
	model.Storage
	Addition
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
	return nil
}

func (d *GalGames) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	p := apiPath(dir.GetPath())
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
			return objs, nil
		}
	}
	return nil, fmt.Errorf("gal.games listing of %q exceeded %d pages", p, maxListPages)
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
