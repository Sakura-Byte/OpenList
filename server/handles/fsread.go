package handles

import (
	"fmt"
	stdpath "path"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/gdlimit"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/search"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/OpenList/v4/internal/sign"
	"github.com/OpenListTeam/OpenList/v4/internal/updatesite"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
	"github.com/pkg/errors"
)

type ListReq struct {
	model.PageReq
	Path     string `json:"path" form:"path"`
	Password string `json:"password" form:"password"`
	Refresh  bool   `json:"refresh"`
}

type DirReq struct {
	Path      string `json:"path" form:"path"`
	Password  string `json:"password" form:"password"`
	ForceRoot bool   `json:"force_root" form:"force_root"`
}

func canBrowse(c *gin.Context, user *model.User, meta *model.Meta, reqPath, password string) bool {
	if common.CanAccess(user, meta, reqPath, password) {
		return true
	}
	if common.IsHidden(user, meta, reqPath) {
		common.ErrorResp(c, errs.ObjectNotFound, 404)
	} else {
		common.ErrorStrResp(c, "password is incorrect or you have no permission", 403)
	}
	return false
}

func browseError(c *gin.Context, err error) {
	if errs.IsNotFoundError(err) {
		common.ErrorResp(c, errs.ObjectNotFound, 404)
		return
	}
	common.ErrorResp(c, err, 500)
}

type ObjResp struct {
	Name         string                     `json:"name"`
	Size         int64                      `json:"size"`
	IsDir        bool                       `json:"is_dir"`
	Modified     time.Time                  `json:"modified"`
	Created      time.Time                  `json:"created"`
	Sign         string                     `json:"sign"`
	Thumb        string                     `json:"thumb"`
	Type         int                        `json:"type"`
	HashInfoStr  string                     `json:"hashinfo"`
	HashInfo     map[*utils.HashType]string `json:"hash_info"`
	MountDetails *model.StorageDetails      `json:"mount_details,omitempty"`
	Reader       *model.ReaderInfo          `json:"reader,omitempty"`
	Tag          *model.TagInfo             `json:"tag,omitempty"`
}

type FsListResp struct {
	SearchAvailable    bool              `json:"search_available"`
	Content            []ObjResp         `json:"content"`
	Total              int64             `json:"total"`
	Readme             string            `json:"readme"`
	Header             string            `json:"header"`
	SourceNote         string            `json:"source_note,omitempty"`
	ArchivePasswords   []string          `json:"archive_passwords,omitempty"`
	DirInfo            *driver.DirInfo   `json:"dir_info,omitempty"`
	Write              bool              `json:"write"`
	WriteContentBypass bool              `json:"write_content_bypass"`
	Provider           string            `json:"provider"`
	DirectUploadTools  []string          `json:"direct_upload_tools,omitempty"`
	Reader             *model.ReaderInfo `json:"reader,omitempty"`
}

func FsListSplit(c *gin.Context) {
	var req ListReq
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	req.Validate()
	if strings.HasPrefix(req.Path, "/@s") {
		req.Path = strings.TrimPrefix(req.Path, "/@s")
		SharingList(c, &req)
		return
	}
	user := c.Request.Context().Value(conf.UserKey).(*model.User)
	if user.IsGuest() && user.Disabled {
		common.ErrorStrResp(c, "Guest user is disabled, login please", 401)
		return
	}
	FsList(c, &req, user)
}

func FsList(c *gin.Context, req *ListReq, user *model.User) {
	reqPath, err := user.JoinPath(req.Path)
	if err != nil {
		common.ErrorResp(c, err, 403)
		return
	}
	meta, err := op.GetNearestMeta(reqPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		common.ErrorResp(c, err, 500, true)
		return
	}
	common.GinAppendValues(c, conf.MetaKey, meta)
	if !canBrowse(c, user, meta, reqPath, req.Password) {
		return
	}
	canWriteContentAtPath := common.CanWrite(user, meta, reqPath) && (user.CanWriteContent() || common.CanWriteContentBypassUserPerms(meta, reqPath))
	if req.Refresh && !canWriteContentAtPath {
		common.ErrorStrResp(c, "Refresh without permission", 403)
		return
	}
	objs, err := fs.List(c.Request.Context(), reqPath, &fs.ListArgs{
		Refresh:            req.Refresh,
		WithStorageDetails: !user.IsGuest() && !setting.GetBool(conf.HideStorageDetails),
	})
	if err != nil {
		browseError(c, err)
		return
	}
	var reader *model.ReaderInfo
	var dirInfo *driver.DirInfo
	if sd, actualPath, e := op.GetStorageAndActualPath(reqPath); e == nil {
		if rd, ok := sd.(driver.ReaderDirectory); ok {
			reader, e = rd.DirectoryReader(c.Request.Context(), actualPath)
			if e != nil {
				browseError(c, e)
				return
			}
		}
		if dip, ok := sd.(driver.DirInfoProvider); ok {
			if di, diErr := dip.DirInfo(c.Request.Context(), actualPath); diErr == nil && !di.IsEmpty() {
				dirInfo = di
			}
		}
	}
	total, objs := pagination(objs, &req.PageReq)
	provider := "unknown"
	var directUploadTools []string
	if storage, err := fs.GetStorage(reqPath, &fs.GetStoragesArgs{}); err == nil {
		provider = storage.Config().Name
		if pr, ok := storage.(driver.ProviderResolver); ok {
			if _, actualPath, e := op.GetStorageAndActualPath(reqPath); e == nil {
				if resolved := pr.ResolveProvider(c.Request.Context(), actualPath); resolved != "" {
					provider = resolved
				}
			}
		}
		if canWriteContentAtPath {
			directUploadTools = op.GetDirectUploadTools(storage)
		}
	}
	readme := getReadme(meta, reqPath)
	if readme == "" && (meta == nil || !meta.StopReadme) && dirInfo != nil && dirInfo.Readme != "" {
		readme = dirInfo.Readme
	}
	sourceNote := getSourceNote(meta, reqPath)
	if sourceNote == "" && dirInfo != nil && dirInfo.SourceNote != "" {
		sourceNote = dirInfo.SourceNote
	}
	archivePasswords := getArchivePasswords(meta, reqPath)
	if len(archivePasswords) == 0 && dirInfo != nil && len(dirInfo.ArchivePasswords) > 0 {
		archivePasswords = dirInfo.ArchivePasswords
	}
	ip, _ := c.Request.Context().Value(conf.ClientIPKey).(string)
	common.SuccessResp(c, FsListResp{
		SearchAvailable:    search.Available(reqPath),
		Content:            toObjsResp(objs, reqPath, isEncrypt(meta, reqPath), user, ip),
		Total:              int64(total),
		Readme:             readme,
		Header:             getHeader(meta, reqPath),
		SourceNote:         sourceNote,
		ArchivePasswords:   archivePasswords,
		DirInfo:            dirInfo,
		Write:              common.CanWrite(user, meta, reqPath),
		WriteContentBypass: common.CanWriteContentBypassUserPerms(meta, reqPath),
		Provider:           provider,
		DirectUploadTools:  directUploadTools,
		Reader:             reader,
	})
	if req.Refresh {
		updatesite.NotifyCatalogChanged(reqPath, updatesite.SourceRefresh, updatesite.ReasonRefresh, false, c.GetString("X-Request-Id"))
	}
}

func FsDirs(c *gin.Context) {
	var req DirReq
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	user := c.Request.Context().Value(conf.UserKey).(*model.User)
	reqPath := req.Path
	if req.ForceRoot {
		if !user.IsAdmin() {
			common.ErrorStrResp(c, "Permission denied", 403)
			return
		}
	} else {
		tmp, err := user.JoinPath(req.Path)
		if err != nil {
			common.ErrorResp(c, err, 403)
			return
		}
		reqPath = tmp
	}
	meta, err := op.GetNearestMeta(reqPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		common.ErrorResp(c, err, 500, true)
		return
	}
	common.GinAppendValues(c, conf.MetaKey, meta)
	if !canBrowse(c, user, meta, reqPath, req.Password) {
		return
	}
	objs, err := fs.List(c.Request.Context(), reqPath, &fs.ListArgs{})
	if err != nil {
		browseError(c, err)
		return
	}
	dirs := filterDirs(objs)
	common.SuccessResp(c, dirs)
}

type DirResp struct {
	Name     string    `json:"name"`
	Modified time.Time `json:"modified"`
}

func filterDirs(objs []model.Obj) []DirResp {
	var dirs []DirResp
	for _, obj := range objs {
		if obj.IsDir() {
			dirs = append(dirs, DirResp{
				Name:     obj.GetName(),
				Modified: obj.ModTime(),
			})
		}
	}
	return dirs
}

func getReadme(meta *model.Meta, path string) string {
	if meta != nil && common.MetaCoversPath(meta.Path, path, meta.RSub) {
		return meta.Readme
	}
	return ""
}

func getHeader(meta *model.Meta, path string) string {
	if meta != nil && common.MetaCoversPath(meta.Path, path, meta.HeaderSub) {
		return meta.Header
	}
	return ""
}

func getSourceNote(meta *model.Meta, path string) string {
	if meta != nil && common.MetaCoversPath(meta.Path, path, meta.SourceSub) {
		return meta.SourceNote
	}
	return ""
}

func getArchivePasswords(meta *model.Meta, path string) []string {
	if meta != nil && len(meta.ArchivePasswords) > 0 && common.MetaCoversPath(meta.Path, path, meta.ArchivePasswordsSub) {
		return meta.ArchivePasswords
	}
	return nil
}

func isEncrypt(meta *model.Meta, path string) bool {
	if common.IsStorageSignEnabled(path) {
		return true
	}
	if meta == nil || meta.Password == "" {
		return false
	}
	if !common.MetaCoversPath(meta.Path, path, meta.PSub) {
		return false
	}
	return true
}

func pagination(objs []model.Obj, req *model.PageReq) (int, []model.Obj) {
	pageIndex, pageSize := req.Page, req.PerPage
	total := len(objs)
	start := (pageIndex - 1) * pageSize
	if start > total {
		return total, []model.Obj{}
	}
	end := start + pageSize
	if end > total {
		end = total
	}
	return total, objs[start:end]
}

func toObjsResp(objs []model.Obj, parent string, encrypt bool, user *model.User, ip string) []ObjResp {
	var resp []ObjResp
	for _, obj := range objs {
		thumb, _ := model.GetThumb(obj)
		mountDetails, _ := model.GetStorageDetails(obj)
		resp = append(resp, ObjResp{
			Name:         obj.GetName(),
			Size:         obj.GetSize(),
			IsDir:        obj.IsDir(),
			Modified:     obj.ModTime(),
			Created:      obj.CreateTime(),
			HashInfoStr:  obj.GetHash().String(),
			HashInfo:     obj.GetHash().Export(),
			Sign:         common.SignDownload(obj, parent, encrypt, user, ip),
			Thumb:        thumb,
			Type:         utils.GetObjType(obj.GetName(), obj.IsDir()),
			MountDetails: mountDetails,
			Reader:       model.GetReaderInfo(obj),
			Tag:          model.GetTagInfo(obj),
		})
	}
	return resp
}

type FsGetReq struct {
	Path     string `json:"path" form:"path"`
	Password string `json:"password" form:"password"`
}

type FsGetResp struct {
	SearchAvailable bool `json:"search_available"`
	ObjResp
	RawURL   string    `json:"raw_url"`
	Readme   string    `json:"readme"`
	Header   string    `json:"header"`
	Provider string    `json:"provider"`
	Related  []ObjResp `json:"related"`
	// DownloadQuota is set only for files stored on Google Drive
	DownloadQuota *gdlimit.Quota `json:"download_quota,omitempty"`
}

func FsGetSplit(c *gin.Context) {
	var req FsGetReq
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	if strings.HasPrefix(req.Path, "/@s") {
		req.Path = strings.TrimPrefix(req.Path, "/@s")
		SharingGet(c, &req)
		return
	}
	user := c.Request.Context().Value(conf.UserKey).(*model.User)
	if user.IsGuest() && user.Disabled {
		common.ErrorStrResp(c, "Guest user is disabled, login please", 401)
		return
	}
	FsGet(c, &req, user)
}

func FsGet(c *gin.Context, req *FsGetReq, user *model.User) {
	reqPath, err := user.JoinPath(req.Path)
	if err != nil {
		common.ErrorResp(c, err, 403)
		return
	}
	ip, _ := c.Request.Context().Value(conf.ClientIPKey).(string)
	meta, err := op.GetNearestMeta(reqPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		common.ErrorResp(c, err, 500, true)
		return
	}
	common.GinAppendValues(c, conf.MetaKey, meta)
	if !canBrowse(c, user, meta, reqPath, req.Password) {
		return
	}
	obj, err := fs.Get(c.Request.Context(), reqPath, &fs.GetArgs{
		WithStorageDetails: !user.IsGuest() && !setting.GetBool(conf.HideStorageDetails),
	})
	if err != nil {
		browseError(c, err)
		return
	}
	var rawURL string

	storage, err := fs.GetStorage(reqPath, &fs.GetStoragesArgs{})
	provider, ok := model.GetProvider(obj)
	if !ok && err == nil {
		provider = storage.Config().Name
		if pr, ok := storage.(driver.ProviderResolver); ok {
			if _, actualPath, e := op.GetStorageAndActualPath(reqPath); e == nil {
				if resolved := pr.ResolveProvider(c.Request.Context(), actualPath); resolved != "" {
					provider = resolved
				}
			}
		}
	}
	if !obj.IsDir() {
		if err != nil {
			common.ErrorResp(c, err, 500)
			return
		}
		if storage.Config().MustProxy() || storage.GetStorage().WebProxy {
			rawURL = common.GenerateDownProxyURL(storage.GetStorage(), reqPath, user, ip)
			if rawURL == "" {
				query := ""
				if isEncrypt(meta, reqPath) || setting.GetBool(conf.SignAll) {
					query = "?sign=" + sign.SignDownload(user, reqPath, ip)
				}
				rawURL = fmt.Sprintf("%s/p%s%s",
					common.GetApiUrl(c),
					utils.EncodePath(reqPath, true),
					query)
			}
		} else {
			// file have raw url
			if url, ok := model.GetUrl(obj); ok {
				rawURL = url
			} else {
				// if storage is not proxy, use raw url by fs.Link
				link, _, err := fs.Link(c.Request.Context(), reqPath, model.LinkArgs{
					IP:       ip,
					Header:   c.Request.Header,
					Redirect: true,
				})
				if err != nil {
					common.ErrorResp(c, err, 500)
					return
				}
				defer link.Close()
				rawURL = link.URL
				if rawURL == "" && link.RangeReader != nil {
					query := ""
					if isEncrypt(meta, reqPath) || setting.GetBool(conf.SignAll) {
						query = "?sign=" + sign.SignDownload(user, reqPath, ip)
					}
					rawURL = fmt.Sprintf("%s/d%s%s", common.GetApiUrl(c), utils.EncodePath(reqPath, true), query)
				}
			}
		}
	}
	parentPath := stdpath.Dir(reqPath)
	var related []model.Obj
	if !obj.IsDir() && utils.GetFileType(obj.GetName()) == conf.VIDEO {
		sameLevelFiles, err := fs.List(c.Request.Context(), parentPath, &fs.ListArgs{})
		if err == nil {
			related = filterRelated(sameLevelFiles, obj)
		}
	}
	parentMeta, _ := op.GetNearestMeta(parentPath)
	thumb, _ := model.GetThumb(obj)
	mountDetails, _ := model.GetStorageDetails(obj)
	var downloadQuota *gdlimit.Quota
	var readme, header string
	if !obj.IsDir() {
		downloadQuota = gdlimit.CurrentQuota(c.Request.Context(), ip, reqPath)
		readme = getReadme(meta, reqPath)
		header = getHeader(meta, reqPath)
	}
	common.SuccessResp(c, FsGetResp{
		SearchAvailable: search.Available(reqPath),
		ObjResp: ObjResp{
			Name:         obj.GetName(),
			Size:         obj.GetSize(),
			IsDir:        obj.IsDir(),
			Modified:     obj.ModTime(),
			Created:      obj.CreateTime(),
			HashInfoStr:  obj.GetHash().String(),
			HashInfo:     obj.GetHash().Export(),
			Sign:         common.SignDownload(obj, parentPath, isEncrypt(meta, reqPath), user, ip),
			Type:         utils.GetObjType(obj.GetName(), obj.IsDir()),
			Thumb:        thumb,
			MountDetails: mountDetails,
			Reader:       model.GetReaderInfo(obj),
		},
		RawURL:        rawURL,
		Readme:        readme,
		Header:        header,
		Provider:      provider,
		Related:       toObjsResp(related, parentPath, isEncrypt(parentMeta, parentPath), user, ip),
		DownloadQuota: downloadQuota,
	})
	if !obj.IsDir() {
		updatesite.NotifyContentAccess(reqPath, obj, updatesite.AccessKindDetail, updatesite.ActorKey(user.Username, ip), c.GetString("X-Request-Id"))
	}
}

func filterRelated(objs []model.Obj, obj model.Obj) []model.Obj {
	var related []model.Obj
	nameWithoutExt := strings.TrimSuffix(obj.GetName(), stdpath.Ext(obj.GetName()))
	for _, o := range objs {
		if o.GetName() == obj.GetName() {
			continue
		}
		if strings.HasPrefix(o.GetName(), nameWithoutExt) {
			related = append(related, o)
		}
	}
	return related
}

type FsOtherReq struct {
	model.FsOtherArgs
	Password string `json:"password" form:"password"`
}

func FsOther(c *gin.Context) {
	var req FsOtherReq
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	user := c.Request.Context().Value(conf.UserKey).(*model.User)
	var err error
	req.Path, err = user.JoinPath(req.Path)
	if err != nil {
		common.ErrorResp(c, err, 403)
		return
	}
	meta, err := op.GetNearestMeta(req.Path)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		common.ErrorResp(c, err, 500)
		return
	}
	common.GinAppendValues(c, conf.MetaKey, meta)
	if !common.CanAccess(user, meta, req.Path, req.Password) {
		common.ErrorStrResp(c, "password is incorrect or you have no permission", 403)
		return
	}
	res, err := fs.Other(c.Request.Context(), req.FsOtherArgs)
	if err != nil {
		common.ErrorResp(c, err, 500)
		return
	}
	if manifest, ok := res.(*driver.JMReaderManifest); ok {
		if err := prepareJMReader(c, user, req.Path, req.Password, manifest); err != nil {
			common.ErrorResp(c, err, 403)
			return
		}
	}
	common.SuccessResp(c, res)
}
