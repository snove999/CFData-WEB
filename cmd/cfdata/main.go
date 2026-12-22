package main

import "github.com/PoemMisty/CFData-WEB/internal/app"

// version 保持在 main 包以兼容现有 -ldflags "-X main.version=..." 发布脚本。
var version = "dev"

func main() {
	app.SetVersion(version)
	app.Main()
}
