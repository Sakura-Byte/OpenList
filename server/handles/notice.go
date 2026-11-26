package handles

import (
	"strconv"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/OpenListTeam/OpenList/v4/server/static"
	"github.com/gin-gonic/gin"
)

func PublicNotices(c *gin.Context) {
	resp, err := op.GetPublicNotices(time.Now())
	if err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	common.SuccessResp(c, resp)
}

func ListNotices(c *gin.Context) {
	var req model.PageReq
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	req.Validate()
	notices, total, err := op.GetNotices(req.Page, req.PerPage)
	if err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	if notices == nil {
		notices = []model.Notice{}
	}
	common.SuccessResp(c, common.PageResp{
		Content: notices,
		Total:   total,
	})
}

func GetNotice(c *gin.Context) {
	idStr := c.Query("id")
	id, err := strconv.Atoi(idStr)
	if err != nil || id <= 0 {
		common.ErrorStrResp(c, "invalid notice id", 400)
		return
	}
	notice, err := op.GetNoticeById(uint(id))
	if err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	common.SuccessResp(c, notice)
}

func CreateNotice(c *gin.Context) {
	var req model.Notice
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	if err := op.CreateNotice(&req); err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	static.UpdateIndex()
	common.SuccessResp(c, req)
}

func UpdateNotice(c *gin.Context) {
	var req model.Notice
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	if req.ID == 0 {
		common.ErrorStrResp(c, "notice id is required", 400)
		return
	}
	if err := op.UpdateNotice(&req); err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	static.UpdateIndex()
	common.SuccessResp(c, req)
}

func DeleteNotice(c *gin.Context) {
	idStr := c.Query("id")
	id, err := strconv.Atoi(idStr)
	if err != nil || id <= 0 {
		common.ErrorStrResp(c, "invalid notice id", 400)
		return
	}
	if err := op.DeleteNoticeById(uint(id)); err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	static.UpdateIndex()
	common.SuccessResp(c)
}
