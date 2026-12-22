package app

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/PoemMisty/CFData-WEB/internal/config"
	"github.com/PoemMisty/CFData-WEB/internal/runtimepath"
)

// SetVersion 设置当前运行版本号；供 cmd/cfdata 与移动端桥接在启动前注入构建版本。
func SetVersion(v string) {
	if trimmed := strings.TrimSpace(v); trimmed != "" {
		version = trimmed
	}
}

// EmbeddedServer 封装供移动端/嵌入场景使用的本地 HTTP/WS 服务生命周期。
type EmbeddedServer struct {
	mu      sync.Mutex
	addr    string
	deps    *dependencies
	server  *http.Server
	serveCh chan error
	stopped bool
}

// EmbeddedOptions 定义嵌入式本地服务的启动参数。
type EmbeddedOptions struct {
	// Addr 是监听地址；为空时默认使用 127.0.0.1:0（系统分配可用回环端口）。
	Addr string
	// DataDir 是可写运行基准目录（配置、缓存、导出、日志目录）；非空时写入 runtimepath。
	DataDir string
	// ConfigPath 是配置文件路径；为空时使用 runtimepath 下的默认 cfdata-config.json。
	ConfigPath string
	// Version 是可选构建版本号；非空时同步设置 version。
	Version string
}

// StartEmbedded 启动一个非阻塞的本地 Web/WS 服务实例，用于 iOS 等移动端嵌入场景。
//
// 该函数同步完成目录准备、依赖装配与 TCP 端口监听后再返回，调用方可直接通过 Addr()
// 获取实际监听地址（例如 127.0.0.1:54321）。服务运行与关闭均由返回的 EmbeddedServer 管理。
func StartEmbedded(opts EmbeddedOptions) (*EmbeddedServer, error) {
	if opts.Version != "" {
		SetVersion(opts.Version)
	}
	if dataDir := strings.TrimSpace(opts.DataDir); dataDir != "" {
		cleanDir := filepath.Clean(dataDir)
		if err := os.MkdirAll(cleanDir, 0o700); err != nil {
			return nil, fmt.Errorf("准备运行数据目录失败: %w", err)
		}
		runtimepath.SetBaseDir(cleanDir)
		_ = os.Chdir(cleanDir)
	}

	addr := strings.TrimSpace(opts.Addr)
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	configPath := strings.TrimSpace(opts.ConfigPath)
	if configPath == "" {
		configPath = config.DefaultPath()
	}

	deps, err := buildDependencies(cliOptions{
		addr:           addr,
		configPath:     configPath,
		sessionMinutes: defaultSessionMinutes,
	})
	if err != nil {
		return nil, err
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		shutdownWSOnly(deps.ws)
		return nil, fmt.Errorf("监听 %s 失败: %w", addr, err)
	}

	actualAddr := listener.Addr().String()
	httpServer := newHTTPServer(actualAddr, deps)
	serveCh := make(chan error, 1)
	go func() {
		err := httpServer.Serve(listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("嵌入式 HTTP 服务异常退出: %v", err)
		}
		serveCh <- err
	}()

	return &EmbeddedServer{
		addr:    actualAddr,
		deps:    deps,
		server:  httpServer,
		serveCh: serveCh,
	}, nil
}

// Addr 返回实际监听的 host:port 地址。
func (s *EmbeddedServer) Addr() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// HasRunningTask 报告当前是否有扫描/测速等后台任务正在执行。
func (s *EmbeddedServer) HasRunningTask() bool {
	if s == nil || s.deps == nil || s.deps.tasks == nil {
		return false
	}
	return s.deps.tasks.AnyRunning()
}

// StopActiveTask 停止当前正在运行的任务；若当前无任务则返回 false。
func (s *EmbeddedServer) StopActiveTask(silent bool) bool {
	if s == nil || s.deps == nil || s.deps.tasks == nil {
		return false
	}
	return s.deps.tasks.Stop(silent)
}

// Stop 优雅关闭嵌入式 HTTP 与 WebSocket 服务；重复调用幂等。
func (s *EmbeddedServer) Stop(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return nil
	}
	s.stopped = true
	srv := s.server
	deps := s.deps
	serveCh := s.serveCh
	s.mu.Unlock()

	if deps != nil && deps.tasks != nil {
		deps.tasks.Stop(true)
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
	}
	var httpErr, wsErr error
	if srv != nil {
		httpErr = srv.Shutdown(ctx)
	}
	if deps != nil && deps.ws != nil {
		wsErr = deps.ws.Shutdown(ctx)
	}
	if serveCh != nil {
		select {
		case <-serveCh:
		case <-ctx.Done():
		}
	}
	return errors.Join(httpErr, wsErr)
}
