//go:build tools

package mobile

// 显式保持 golang.org/x/mobile/bind 在模块依赖图中，确保 go mod tidy 后仍满足
// gomobile bind 在 Go Modules 模式下对 golang.org/x/mobile/bind 的检查。
import _ "golang.org/x/mobile/bind"
