package handles

import (
	"path"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func fakeResolveMeta(metas map[string]*model.Meta) func(string) (*model.Meta, error) {
	return func(p string) (*model.Meta, error) {
		for {
			if meta, ok := metas[p]; ok {
				return meta, nil
			}
			if p == "/" {
				return nil, errs.MetaNotFound
			}
			p = path.Dir(p)
		}
	}
}

func TestIsSearchNodeAccessible(t *testing.T) {
	tests := []struct {
		name         string
		metas        map[string]*model.Meta
		node         model.SearchNode
		want         bool
		wantMetaPath string
		basePath     string
	}{
		{
			name:         "restricted directory",
			metas:        map[string]*model.Meta{"/private": {Path: "/private", ReadUsers: []uint{1}}},
			node:         model.SearchNode{Parent: "/", Name: "private", IsDir: true},
			want:         false,
			wantMetaPath: "/private",
		},
		{
			name:         "restricted sub directory",
			metas:        map[string]*model.Meta{"/private": {Path: "/private", ReadUsers: []uint{1}, ReadUsersSub: true}},
			node:         model.SearchNode{Parent: "/private", Name: "sub", IsDir: true},
			want:         false,
			wantMetaPath: "/private/sub",
		},
		{
			name:         "file keeps parent scope",
			metas:        map[string]*model.Meta{"/private": {Path: "/private", ReadUsers: []uint{1}}},
			node:         model.SearchNode{Parent: "/private", Name: "a.txt", IsDir: false},
			want:         true,
			wantMetaPath: "/private",
		},
		{
			name:         "restricted alias directory",
			metas:        map[string]*model.Meta{"/alias/private": {Path: "/alias/private", ReadUsers: []uint{1}}},
			node:         model.SearchNode{Parent: "/canonical", Name: "work", IsDir: true, AccessPath: "/alias/private"},
			want:         false,
			wantMetaPath: "/alias/private",
		},
		{
			name:     "alias outside base path",
			basePath: "/team",
			node:     model.SearchNode{Parent: "/team", Name: "work", IsDir: true, AccessPath: "/other/work"},
			want:     false,
		},
		{
			name:         "restricted canonical directory through alias",
			metas:        map[string]*model.Meta{"/canonical/work": {Path: "/canonical/work", ReadUsers: []uint{1}}},
			node:         model.SearchNode{Parent: "/canonical", Name: "work", IsDir: true, AccessPath: "/alias/work"},
			want:         false,
			wantMetaPath: "/canonical/work",
		},
		{
			name:         "outside base path",
			basePath:     "/team",
			node:         model.SearchNode{Parent: "/other", Name: "private", IsDir: true},
			want:         false,
			wantMetaPath: "",
		},
		{
			name:         "access paths allows when second alias is visible",
			metas:        map[string]*model.Meta{"/标签/Hidden": {Path: "/标签/Hidden", Hide: "JM42", HSub: true}},
			node:         model.SearchNode{Parent: "/所有漫画/2026/01/01", Name: "JM42", IsDir: true, AccessPath: "/标签/Hidden/JM42", AccessPaths: []string{"/标签/Hidden/JM42", "/标签/Visible/JM42"}},
			want:         true,
			wantMetaPath: "/所有漫画/2026/01/01/JM42",
		},
		{
			name:         "access paths denies when all aliases are hidden or outside base",
			basePath:     "/public",
			metas:        map[string]*model.Meta{"/public/标签/Hidden": {Path: "/public/标签/Hidden", ReadUsers: []uint{1}, ReadUsersSub: true}},
			node:         model.SearchNode{Parent: "/public/所有漫画/2026/01/01", Name: "JM42", IsDir: true, AccessPaths: []string{"/public/标签/Hidden/JM42", "/other/标签/Visible/JM42"}},
			want:         false,
			wantMetaPath: "/public/标签/Hidden/JM42",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			basePath := tt.basePath
			if basePath == "" {
				basePath = "/"
			}
			user := &model.User{ID: 2, BasePath: basePath}
			resolve := fakeResolveMeta(tt.metas)
			var gotMetaPath string
			spy := func(p string) (*model.Meta, error) {
				gotMetaPath = p
				return resolve(p)
			}
			if got := isSearchNodeAccessible(user, tt.node, "", spy); got != tt.want {
				t.Fatalf("isSearchNodeAccessible() = %v, want %v", got, tt.want)
			}
			if tt.wantMetaPath != "" && gotMetaPath != tt.wantMetaPath {
				t.Fatalf("meta resolved at %q, want %q", gotMetaPath, tt.wantMetaPath)
			}
		})
	}
}
