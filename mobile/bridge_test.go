package mobile

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBridgeLifecycle(t *testing.T) {
	t.Cleanup(func() { _ = Stop() })

	if err := Start("", ""); err == nil {
		t.Fatal("空 dataDir 应返回错误")
	}

	dataDir := t.TempDir()
	if err := Start(dataDir, "127.0.0.1:0"); err != nil {
		t.Fatalf("Start 失败: %v", err)
	}
	url1 := BaseURL()
	if !strings.HasPrefix(url1, "http://127.0.0.1:") {
		t.Fatalf("BaseURL 返回异常 URL: %q", url1)
	}
	if !IsRunning() {
		t.Fatal("Start 后 IsRunning 应为 true")
	}

	// 重复 Start 幂等，保持同一地址。
	if err := Start(dataDir, "127.0.0.1:0"); err != nil {
		t.Fatalf("重复 Start 失败: %v", err)
	}
	if url2 := BaseURL(); url2 != url1 {
		t.Fatalf("重复 Start 返回不同 URL: got=%q want=%q", url2, url1)
	}

	// 配置文件应写入 dataDir。
	if _, err := os.Stat(filepath.Join(dataDir, "cfdata-config.json")); err != nil {
		t.Fatalf("期望在 dataDir 生成配置文件: %v", err)
	}

	// 验证 HTTP 服务可达且提供图标资源（豁免认证）。
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(url1 + "/favicon.svg")
	if err != nil {
		t.Fatalf("请求 /favicon.svg 失败: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 500 {
		t.Fatalf("/favicon.svg 状态码异常: %d", resp.StatusCode)
	}

	// 无活动任务时 Pause 返回 false，Resume 保持原地址。
	if Pause() {
		t.Fatal("无运行任务时 Pause 应返回 false")
	}
	if err := Resume(); err != nil {
		t.Fatalf("运行中 Resume 失败: %v", err)
	}
	if resumed := BaseURL(); resumed != url1 {
		t.Fatalf("运行中 Resume URL = %q，期望 %q", resumed, url1)
	}

	// Stop 后应能经 Resume 按原配置重启。
	if err := Stop(); err != nil {
		t.Fatalf("Stop 失败: %v", err)
	}
	if IsRunning() {
		t.Fatal("Stop 后 IsRunning 应为 false")
	}
	if BaseURL() != "" {
		t.Fatalf("Stop 后 BaseURL 应为空，实际 %q", BaseURL())
	}
	if err := Resume(); err != nil {
		t.Fatalf("Stop 后 Resume 失败: %v", err)
	}
	if restarted := BaseURL(); !strings.HasPrefix(restarted, "http://127.0.0.1:") {
		t.Fatalf("Resume 重启 URL 异常: %q", restarted)
	}

	if err := Stop(); err != nil {
		t.Fatalf("二次 Stop 失败: %v", err)
	}
}
