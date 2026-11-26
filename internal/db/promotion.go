package db

import (
	"fmt"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/pkg/errors"
)

func GetAllPromotions() ([]model.Promotion, error) {
	var promotions []model.Promotion
	if err := db.Find(&promotions).Error; err != nil {
		return nil, errors.Wrapf(err, "failed get all promotions")
	}
	return promotions, nil
}

func GetPromotionById(id uint) (*model.Promotion, error) {
	var p model.Promotion
	if err := db.First(&p, id).Error; err != nil {
		return nil, errors.Wrapf(err, "failed get promotion")
	}
	return &p, nil
}

func CreatePromotion(p *model.Promotion) error {
	return errors.WithStack(db.Create(p).Error)
}

func UpdatePromotion(p *model.Promotion) error {
	return errors.WithStack(db.Save(p).Error)
}

func GetPromotions(pageIndex, pageSize int) (promotions []model.Promotion, count int64, err error) {
	promoDB := db.Model(&model.Promotion{})
	if err = promoDB.Count(&count).Error; err != nil {
		return nil, 0, errors.Wrapf(err, "failed get promotions count")
	}
	orderClause := fmt.Sprintf("%s DESC, %s ASC", columnName("priority"), columnName("id"))
	if err = promoDB.Order(orderClause).Offset((pageIndex - 1) * pageSize).Limit(pageSize).Find(&promotions).Error; err != nil {
		return nil, 0, errors.Wrapf(err, "failed find promotions")
	}
	return promotions, count, nil
}

func DeletePromotionById(id uint) error {
	return errors.WithStack(db.Delete(&model.Promotion{}, id).Error)
}
