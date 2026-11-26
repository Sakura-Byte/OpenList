package handles

import (
	"strconv"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/OpenListTeam/OpenList/v4/server/static"
	"github.com/gin-gonic/gin"
)

func PublicPromotions(c *gin.Context) {
	promos, err := op.GetPublicPromotions()
	if err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	common.SuccessResp(c, promos)
}

func ListPromotions(c *gin.Context) {
	var req model.PageReq
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	req.Validate()
	promos, total, err := op.GetPromotions(req.Page, req.PerPage)
	if err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	if promos == nil {
		promos = []model.Promotion{}
	}
	common.SuccessResp(c, common.PageResp{
		Content: promos,
		Total:   total,
	})
}

func GetPromotion(c *gin.Context) {
	idStr := c.Query("id")
	id, err := strconv.Atoi(idStr)
	if err != nil || id <= 0 {
		common.ErrorStrResp(c, "invalid promotion id", 400)
		return
	}
	promo, err := op.GetPromotionById(uint(id))
	if err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	common.SuccessResp(c, promo)
}

func CreatePromotion(c *gin.Context) {
	var req model.Promotion
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	if err := op.CreatePromotion(&req); err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	static.UpdateIndex()
	common.SuccessResp(c, req)
}

func UpdatePromotion(c *gin.Context) {
	var req model.Promotion
	if err := c.ShouldBind(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	if req.ID == 0 {
		common.ErrorStrResp(c, "promotion id is required", 400)
		return
	}
	if err := op.UpdatePromotion(&req); err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	static.UpdateIndex()
	common.SuccessResp(c, req)
}

func DeletePromotion(c *gin.Context) {
	idStr := c.Query("id")
	id, err := strconv.Atoi(idStr)
	if err != nil || id <= 0 {
		common.ErrorStrResp(c, "invalid promotion id", 400)
		return
	}
	if err := op.DeletePromotionById(uint(id)); err != nil {
		common.ErrorResp(c, err, 500, true)
		return
	}
	static.UpdateIndex()
	common.SuccessResp(c)
}
