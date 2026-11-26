package middlewares

import (
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
)

// Search availability depends on the requested path and local driver support,
// not only on the configured index engine. The handler checks after binding.
func SearchIndex(c *gin.Context) { c.Next() }

// SearchIndexEnabled aborts admin index endpoints when search indexing is disabled.
func SearchIndexEnabled(c *gin.Context) {
	if setting.GetStr(conf.SearchIndex) == "none" {
		common.ErrorResp(c, errs.SearchNotAvailable, 404)
		c.Abort()
		return
	}
	c.Next()
}

// CrawlerTraversal marks the request context when the caller is a known crawler
// so drivers stay strictly on local caches without triggering upstream I/O.
func CrawlerTraversal(c *gin.Context) {
	if driver.IsCrawlerUserAgent(c.GetHeader("User-Agent")) {
		c.Request = c.Request.WithContext(driver.WithCrawlerTraversal(c.Request.Context()))
	}
	c.Next()
}
