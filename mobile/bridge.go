// Package mobile 提供供 gomobile bind 导出的 iOS 本地服务桥接接口。
//
// 所有导出函数仅使用 gomobile 支持的基础类型（string / bool / error），
// 不直接暴露内部结构体或上下文类型。
// 返回错误的函数只返回 error（映射为 ObjC BOOL + NSError**），避免 gomobile 在
// (string, error) 失败时对 NSString* _Nonnull 返回 nil 引发 Swift 桥接崩溃；
// 调用方在 Start/Resume 成功后通过 BaseURL() 读取实际监听地址。
package mobile

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/PoemMisty/CFData-WEB/internal/app"
)

// Version 可由构建阶段通过 -ldflags "-X github.com/PoemMisty/CFData-WEB/mobile.Version=..." 注入。
var Version = "dev"

const stopTimeout = 5 * time.Second

var (
	mu          sync.Mutex
	server      *app.EmbeddedServer
	lastDataDir string
	lastListen  string
)

// Start 启动嵌入式本地 Web/WS 服务；成功后可通过 BaseURL() 获取访问地址。
//
// 参数：
//   - dataDir：iOS 应用沙盒内可写目录（用于保存配置、缓存、日志与导出）；必填。
//   - listenAddr：监听地址，留空时默认使用 127.0.0.1:0（系统分配空闲回环端口）。
//
// 若服务已在运行，直接返回 nil（幂等）。
func Start(dataDir, listenAddr string) error {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return errors.New("dataDir 不能为空")
	}
	addr := strings.TrimSpace(listenAddr)
	if addr == "" {
		addr = "127.0.0.1:0"
	}

	mu.Lock()
	defer mu.Unlock()

	if server != nil {
		return nil
	}

	srv, err := app.StartEmbedded(app.EmbeddedOptions{
		Addr:    addr,
		DataDir: dir,
		Version: Version,
	})
	if err != nil {
		return err
	}
	server = srv
	lastDataDir = dir
	lastListen = addr
	return nil
}

// BaseURL 返回当前运行中服务的 URL（如 http://127.0.0.1:13335）；未启动时返回空字符串。
func BaseURL() string {
	mu.Lock()
	defer mu.Unlock()
	if server == nil {
		return ""
	}
	return formatBaseURL(server.Addr())
}

// IsRunning 报告本地服务当前是否处于运行状态。
func IsRunning() bool {
	mu.Lock()
	defer mu.Unlock()
	return server != nil
}

// HasRunningTask 报告当前是否有扫描/测速等任务在运行。
func HasRunningTask() bool {
	mu.Lock()
	srv := server
	mu.Unlock()
	if srv == nil {
		return false
	}
	return srv.HasRunningTask()
}

// Pause 用于应用切入后台时的收口：停止当前活动任务。
//
// 本地监听服务保持运行（短后台窗口内回切可直接恢复，避免端口变化打断 WebView），
// 若操作系统挂起导致监听失效，由 Resume 配合探测按原参数重启。
// 返回值为本次是否中断了正在执行的任务。
func Pause() bool {
	mu.Lock()
	srv := server
	mu.Unlock()
	if srv == nil {
		return false
	}
	return srv.StopActiveTask(false)
}

// Resume 用于应用回到前台时确保本地服务可用；成功后通过 BaseURL() 获取访问地址。
//
// 若服务仍在运行则直接返回 nil；若服务已被停止且存在历史启动参数，则按原配置重新启动。
func Resume() error {
	mu.Lock()
	defer mu.Unlock()

	if server != nil {
		return nil
	}
	if lastDataDir == "" {
		return errors.New("服务尚未初始化，无法恢复")
	}
	addr := lastListen
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	srv, err := app.StartEmbedded(app.EmbeddedOptions{
		Addr:    addr,
		DataDir: lastDataDir,
		Version: Version,
	})
	if err != nil {
		return err
	}
	server = srv
	return nil
}

// Stop 优雅关闭本地服务并释放监听端口；未启动时直接返回 nil。
func Stop() error {
	mu.Lock()
	srv := server
	server = nil
	mu.Unlock()
	if srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	return srv.Stop(ctx)
}

func formatBaseURL(addr string) string {
	return fmt.Sprintf("http://%s", addr)
}
