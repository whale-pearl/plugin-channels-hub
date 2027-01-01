# channels-hub

WhalePearl 内置插件 `plugin-channels-hub` 的 Go 版本（`main` 分支）。

- `node` 分支：保留原 Node/TypeScript 版本插件代码与历史；
- `main` 分支：当前 Go 插件代码与 `plugin.yaml`，作为 `whale-pearl-go` 的子模块（`plugins/channels-hub`）。

## 构建

在 `whale-pearl-go` 仓库根目录（已初始化本子模块）执行：

```bash
go build -o wp-plugin ./plugins/channels-hub/cmd/wp-plugin-channels-hub   # 渠道子插件: ./plugins/channels-hub/cmd/wp-plugin-channels-hub-channel
```

插件二进制需要与 `whale-pearl-go` 主模块一起构建（依赖主模块的 `internal/...` 与 `pkg/pluginsdk`）。
