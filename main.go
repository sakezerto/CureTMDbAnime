package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"curetmdbanime/internal/api"
	"curetmdbanime/internal/bypass"
	"curetmdbanime/internal/cli"
	"curetmdbanime/internal/config"
	"curetmdbanime/internal/emby"
	"curetmdbanime/internal/logger"
)

func main() {
	cliResult, handled, err := cli.Execute(os.Args[1:], config.Version)
	if err != nil {
		logger.Fatal("CLI 参数解析失败: %v", err)
	}
	if handled {
		return
	}

	if err := config.LoadConfig(cliResult.ConfigFlags); err != nil {
		logger.Fatal("配置加载失败: %v", err)
	}
	logger.SetDebug(config.AppSettings.Debug)
	if err := logger.Initialize(config.AppSettings.DataDir, config.AppSettings.LogMaxSizeMiB, config.AppSettings.LogMaxFiles); err != nil {
		logger.Fatal("持久化日志初始化失败: %v", err)
	}
	defer func() {
		logger.Info("TMDB Cure Proxy 服务停止")
		if err := logger.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "关闭持久化日志失败: %v\n", err)
		}
	}()
	if err := bypass.Initialize(config.AppSettings.DataDir); err != nil {
		logger.Fatal("剧集组跳过记录初始化失败: %v", err)
	}
	defer bypass.Close()
	if count := bypass.Count(); count > 0 {
		logger.Info("已加载剧集组跳过记录: count=%d", count)
	}
	// 监听系统退出信号，收到中断时优雅关闭
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if emby.Configured() {
		logger.Info("已启用 Emby 剧集组自动联动: url=%s, cache=%ds", emby.DisplayURL(), config.AppSettings.EmbyCacheSec)
		if config.AppSettings.EpisodeGroupBypass {
			go func() {
				syncCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				if _, _, _, err := api.SyncEmbyBypasses(syncCtx); err != nil {
					logger.Warn("启动时自动同步 Emby 剧集组失败（稍后可自动恢复或在控制台手动同步）: %v", err)
				}
			}()
		}
	}

	router := api.SetupRouter()
	addr := fmt.Sprintf("%s:%d", config.AppSettings.Host, config.AppSettings.Port)
	server := &http.Server{
		Addr:           addr,
		Handler:        router,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   120 * time.Second,
		MaxHeaderBytes: 1 << 20,
	}

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		// 等待退出信号后优雅关闭
		<-ctx.Done()
		logger.Info("正在优雅关闭服务...")
		logger.StopStreams()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("优雅关闭失败: %v", err)
			_ = server.Close()
		}
	}()

	logger.Info("Server listening on %s", addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Fatal("listen: %v", err)
	}
	// Shutdown 关闭监听器时 ListenAndServe 已返回，但请求可能还在执行。
	<-shutdownDone
}
