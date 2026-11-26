package db

import (
	"fmt"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/pkg/errors"
)

func GetAllNotices() ([]model.Notice, error) {
	var notices []model.Notice
	if err := db.Find(&notices).Error; err != nil {
		return nil, errors.Wrapf(err, "failed get all notices")
	}
	return notices, nil
}

func GetNoticeById(id uint) (*model.Notice, error) {
	var n model.Notice
	if err := db.First(&n, id).Error; err != nil {
		return nil, errors.Wrapf(err, "failed get notice")
	}
	return &n, nil
}

func CreateNotice(n *model.Notice) error {
	return errors.WithStack(db.Create(n).Error)
}

func UpdateNotice(n *model.Notice) error {
	return errors.WithStack(db.Save(n).Error)
}

func GetNotices(pageIndex, pageSize int) (notices []model.Notice, count int64, err error) {
	noticeDB := db.Model(&model.Notice{})
	if err = noticeDB.Count(&count).Error; err != nil {
		return nil, 0, errors.Wrapf(err, "failed get notices count")
	}
	orderClause := fmt.Sprintf("%s DESC, %s DESC", columnName("sort"), columnName("id"))
	if err = noticeDB.Order(orderClause).Offset((pageIndex - 1) * pageSize).Limit(pageSize).Find(&notices).Error; err != nil {
		return nil, 0, errors.Wrapf(err, "failed find notices")
	}
	return notices, count, nil
}

func DeleteNoticeById(id uint) error {
	return errors.WithStack(db.Delete(&model.Notice{}, id).Error)
}
