package api

import (
	_ "embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed web/index.html
var webConsoleHTML []byte

// RegisterWebUIRoutes 注册内置 Web 管理控制台路由。
func RegisterWebUIRoutes(router *gin.Engine) {
	serveConsole := func(c *gin.Context) {
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, "text/html; charset=utf-8", webConsoleHTML)
	}
	router.GET("/", serveConsole)
	router.GET("/ui", serveConsole)
}
