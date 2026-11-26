package galgames

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

var downloadHits atomic.Int64

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	downloadHits.Store(0)
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/files", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		q := r.URL.Query()
		page, _ := strconv.Atoi(q.Get("page"))
		if page == 0 {
			page = 1
		}
		switch q.Get("path") {
		case "":
			fmt.Fprint(w, `{"data":[{"type":"files","id":"66","attributes":{"id":66,"name":",【ADV】","path":",【ADV】","kind":"dir","childCount":3,"totalBytes":300,"modifiedAt":"2026-11-16T13:14:56Z"}},{"type":"files","id":"64","attributes":{"id":64,"name":",————","path":",————","kind":"dir","childCount":0,"totalBytes":0}}],"meta":{"path":"","total":2,"page":1,"pageSize":200,"hasNext":false}}`)
		case ",【ADV】":
			if q.Get("pageSize") != "2" {
				t.Errorf("pageSize = %q, want 2", q.Get("pageSize"))
			}
			if page == 1 {
				fmt.Fprint(w, `{"data":[{"type":"files","id":"1","attributes":{"id":1,"name":"A+B [x]","path":",【ADV】/A+B [x]","kind":"dir","childCount":1,"totalBytes":100}},{"type":"files","id":"2","attributes":{"id":2,"name":"b.zip","path":",【ADV】/b.zip","kind":"file","size":42,"modifiedAt":"2026-03-20T22:38:22.056Z"}}],"meta":{"page":1,"pageSize":2,"total":3,"hasNext":true}}`)
				return
			}
			fmt.Fprint(w, `{"data":[{"type":"files","id":"3","attributes":{"id":3,"name":"c.7z","path":",【ADV】/c.7z","kind":"file","size":7}}],"meta":{"page":2,"pageSize":2,"total":3,"hasNext":false}}`)
		default:
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"type":"urn:galgame:problem:not_found","code":"not_found","title":"资源不存在","status":404,"detail":"目录不存在"}`)
		}
	})
	mux.HandleFunc("/v1/files/download", func(w http.ResponseWriter, r *http.Request) {
		downloadHits.Add(1)
		if r.URL.Query().Get("path") != ",【ADV】/b.zip" {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"code":"not_found","title":"资源不存在","status":404,"detail":"文件不存在"}`)
			return
		}
		http.Redirect(w, r, "https://dl.example.test/b.zip?X-Amz-Signature=abc", http.StatusFound)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func newTestDriver(srv *httptest.Server, root string, pageSize int) *GalGames {
	return &GalGames{Addition: Addition{
		RootPath: driver.RootPath{RootFolderPath: root},
		APIURL:   srv.URL + "/v1",
		PageSize: pageSize,
	}}
}

func TestInitProbesRoot(t *testing.T) {
	srv := newTestServer(t)
	if err := newTestDriver(srv, "/", 200).Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	err := newTestDriver(srv, "/missing", 200).Init(context.Background())
	if !errs.IsObjectNotFound(err) {
		t.Fatalf("Init with bad root: got %v, want object not found", err)
	}
}

func TestListRootAndPagination(t *testing.T) {
	srv := newTestServer(t)
	d := newTestDriver(srv, "/", 2)
	ctx := context.Background()

	root, err := d.List(ctx, &model.Object{Path: "/", IsFolder: true}, model.ListArgs{})
	if err != nil {
		t.Fatalf("List root: %v", err)
	}
	if len(root) != 2 || root[0].GetName() != ",【ADV】" || !root[0].IsDir() || root[0].GetSize() != 300 {
		t.Fatalf("unexpected root listing: %+v", root)
	}
	if root[1].ModTime().IsZero() == false {
		t.Errorf("entry without modifiedAt should have zero time")
	}

	objs, err := d.List(ctx, root[0], model.ListArgs{})
	if err != nil {
		t.Fatalf("List ADV: %v", err)
	}
	if len(objs) != 3 {
		t.Fatalf("got %d objects, want 3 across 2 pages", len(objs))
	}
	if got := objs[0].GetPath(); got != "/,【ADV】/A+B [x]" {
		t.Errorf("dir path = %q", got)
	}
	if objs[1].IsDir() || objs[1].GetSize() != 42 || objs[1].ModTime().Year() != 2026 {
		t.Errorf("unexpected file object: %+v", objs[1])
	}
	if _, err := d.List(ctx, &model.Object{Path: "/nope", IsFolder: true}, model.ListArgs{}); !errs.IsObjectNotFound(err) {
		t.Errorf("List missing dir: got %v, want object not found", err)
	}
}

func TestLinkFollowsRedirectOnce(t *testing.T) {
	srv := newTestServer(t)
	d := newTestDriver(srv, "/", 200)
	ctx := context.Background()

	link, err := d.Link(ctx, &model.Object{Path: "/,【ADV】/b.zip", Name: "b.zip"}, model.LinkArgs{})
	if err != nil {
		t.Fatalf("Link: %v", err)
	}
	if link.URL != "https://dl.example.test/b.zip?X-Amz-Signature=abc" {
		t.Errorf("link URL = %q", link.URL)
	}
	if hits := downloadHits.Load(); hits != 1 {
		t.Errorf("download endpoint called %d times, want 1", hits)
	}
	if link.Expiration == nil || *link.Expiration != linkCacheExpiry {
		t.Errorf("link expiration = %v", link.Expiration)
	}

	_, err = d.Link(ctx, &model.Object{Path: "/,【ADV】/gone.zip", Name: "gone.zip"}, model.LinkArgs{})
	if !errs.IsObjectNotFound(err) {
		t.Errorf("Link missing file: got %v, want object not found", err)
	}
	if _, err := d.Link(ctx, &model.Object{Path: "/,【ADV】", IsFolder: true}, model.LinkArgs{}); err == nil {
		t.Errorf("Link on a directory should fail")
	}
}

func TestAPIPath(t *testing.T) {
	cases := map[string]string{"/": "", "": "", "/a/b/": "a/b", "/,【ADV】/x": ",【ADV】/x"}
	for in, want := range cases {
		if got := apiPath(in); got != want {
			t.Errorf("apiPath(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestDirInfoShallowCacheAndReadmeExtraction(t *testing.T) {
	var listHits, dlHits, readmeHits atomic.Int64
	var srv *httptest.Server
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/files", func(w http.ResponseWriter, r *http.Request) {
		listHits.Add(1)
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Query().Get("path") {
		case "work":
			fmt.Fprint(w, `{"data":[{"type":"files","id":"10","attributes":{"id":10,"name":"README.md","path":"work/README.md","kind":"file","size":120}},{"type":"files","id":"11","attributes":{"id":11,"name":"cover.webp","path":"work/cover.webp","kind":"file","size":4096}},{"type":"files","id":"12","attributes":{"id":12,"name":"game.7z","path":"work/game.7z","kind":"file","size":99999}}],"meta":{"page":1,"pageSize":200,"total":3,"hasNext":false}}`)
		default:
			fmt.Fprint(w, `{"data":[],"meta":{"page":1,"pageSize":200,"total":0,"hasNext":false}}`)
		}
	})
	mux.HandleFunc("/v1/files/download", func(w http.ResponseWriter, r *http.Request) {
		dlHits.Add(1)
		if r.URL.Query().Get("path") == "work/README.md" {
			http.Redirect(w, r, srv.URL+"/raw/readme.md", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("/raw/readme.md", func(w http.ResponseWriter, r *http.Request) {
		readmeHits.Add(1)
		fmt.Fprint(w, "# 夏空カナタ\n\n解压密码：gal.example\n游戏介绍正文")
	})
	srv = httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	d := newTestDriver(srv, "/", 200)
	ctx := context.Background()

	objs, err := d.List(ctx, &model.Object{Path: "/work", IsFolder: true}, model.ListArgs{})
	if err != nil || len(objs) != 3 {
		t.Fatalf("List(/work): objs=%d err=%v", len(objs), err)
	}
	if dlHits.Load() != 0 {
		t.Fatalf("List should not hit download endpoint, got %d", dlHits.Load())
	}

	info, err := d.DirInfo(ctx, "/work")
	if err != nil || info == nil {
		t.Fatalf("DirInfo(/work): info=%+v err=%v", info, err)
	}
	if listHits.Load() != 1 {
		t.Errorf("expected 1 list hit, got %d", listHits.Load())
	}
	if info.Cover != "cover.webp" || info.SourceNote == "" {
		t.Errorf("unexpected DirInfo cover/source: %+v", info)
	}
	if len(info.ArchivePasswords) != 1 || info.ArchivePasswords[0] != "gal.example" {
		t.Errorf("unexpected ArchivePasswords: %+v", info.ArchivePasswords)
	}

	_, err = d.DirInfo(ctx, "/work")
	if err != nil || dlHits.Load() != 1 || readmeHits.Load() != 1 {
		t.Errorf("expected cached DirInfo without extra hits: dl=%d readme=%d err=%v", dlHits.Load(), readmeHits.Load(), err)
	}
}
