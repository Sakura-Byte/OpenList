package common

import (
	"path"
	"slices"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/dlclark/regexp2"
)

func IsStorageSignEnabled(rawPath string) bool {
	storage := op.GetBalancedStorage(rawPath)
	return storage != nil && storage.GetStorage().EnableSign
}

func CanRead(user *model.User, meta *model.Meta, path string) bool {
	// nil user is treated as internal/system context and bypasses per-user read restrictions
	if user == nil {
		return true
	}
	if meta != nil && len(meta.ReadUsers) > 0 && !slices.Contains(meta.ReadUsers, user.ID) && MetaCoversPath(meta.Path, path, meta.ReadUsersSub) {
		return false
	}
	return true
}

func CanWrite(user *model.User, meta *model.Meta, path string) bool {
	// nil user is treated as internal/system context and bypasses per-user write restrictions
	if user == nil {
		return true
	}
	if meta != nil && len(meta.WriteUsers) > 0 && !slices.Contains(meta.WriteUsers, user.ID) && MetaCoversPath(meta.Path, path, meta.WriteUsersSub) {
		return false
	}
	return true
}

func CanWriteContentBypassUserPerms(meta *model.Meta, path string) bool {
	if meta == nil || !meta.Write {
		return false
	}
	if utils.PathEqual(meta.Path, path) {
		return true
	}
	return utils.IsSubPath(meta.Path, path) && meta.WSub
}

// IsHidden reports whether the supplied metadata hides the path from the user.
func IsHidden(user *model.User, meta *model.Meta, reqPath string) bool {
	if meta == nil || user.CanSeeHides() {
		return false
	}
	cleanReq := utils.FixAndCleanPath(reqPath)
	parentDir := path.Dir(cleanReq)
	baseName := path.Base(cleanReq)
	if len(meta.HideRules) > 0 {
		for _, rule := range meta.HideRules {
			if rule.Hide == "" || !MetaCoversPath(rule.Path, parentDir, rule.HSub) {
				continue
			}
			if matchHidePatterns(rule.Hide, baseName) {
				return true
			}
		}
		return false
	}
	if meta.Hide != "" && MetaCoversPath(meta.Path, parentDir, meta.HSub) {
		return matchHidePatterns(meta.Hide, baseName)
	}
	return false
}

func matchHidePatterns(hide, name string) bool {
	for pattern := range strings.SplitSeq(hide, "\n") {
		if pattern == "" {
			continue
		}
		re := regexp2.MustCompile(pattern, regexp2.None)
		if isMatch, _ := re.MatchString(name); isMatch {
			return true
		}
	}
	return false
}

func CanAccess(user *model.User, meta *model.Meta, reqPath string, password string) bool {
	if IsHidden(user, meta, reqPath) {
		return false
	}
	if !CanRead(user, meta, reqPath) {
		return false
	}
	// if is not guest and can access without password
	if user.CanAccessWithoutPassword() {
		return true
	}
	// if meta is nil or password is empty, can access
	if meta == nil || meta.Password == "" {
		return true
	}
	// if meta doesn't apply to sub_folder, can access
	if !MetaCoversPath(meta.Path, reqPath, meta.PSub) {
		return true
	}
	// validate password
	return meta.Password == password
}

func MetaCoversPath(metaPath, reqPath string, applyToSubFolder bool) bool {
	metaPath = utils.FixAndCleanPath(metaPath)
	reqPath = utils.FixAndCleanPath(reqPath)
	if strings.EqualFold(metaPath, reqPath) {
		return true
	}
	if !applyToSubFolder {
		return false
	}
	for reqPath != "/" {
		reqPath = path.Dir(reqPath)
		if strings.EqualFold(metaPath, reqPath) {
			return true
		}
	}
	return false
}

// ShouldProxy TODO need optimize
// when should be proxy?
// 1. config.MustProxy()
// 2. storage.WebProxy
// 3. proxy_types
func ShouldProxy(storage driver.Driver, filename string) bool {
	if storage.Config().MustProxy() || storage.GetStorage().WebProxy {
		return true
	}
	if utils.SliceContains(conf.SlicesMap[conf.ProxyTypes], utils.Ext(filename)) {
		return true
	}
	return false
}
