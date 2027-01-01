// wp-plugin-channels-hub-channel 是 channels-hub 的独立渠道子插件二进制：
// 由 plugin.yaml 的 sub/<channel>/ 目录以 channels-hub/<channel> 身份加载，每个子插件进程只运行对应平台连接器。
// 单个子插件进程崩溃/卸载不会影响 channels-hub 父插件和其它渠道子插件。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"whale-pearl-go/internal/channels"
	"whale-pearl-go/internal/config"
	"whale-pearl-go/internal/logx"
	"whale-pearl-go/pkg/pluginsdk"
)

type hubSnapshot struct {
	Connectors config.ConnectorsConfig `json:"connectors"`
	StateDir   string                  `json:"stateDir"`
}

type channelRuntime struct {
	mu       sync.Mutex
	channel  string
	cfg      config.ConnectorsConfig
	stateDir string
	hub      *channels.Hub
}

var (
	pluginCtx *pluginsdk.Context
	rt        *channelRuntime
	logger    *logx.Logger
)

func currentHub() *channels.Hub {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.hub
}

func hostRPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	if pluginCtx == nil {
		return nil, errors.New("插件未初始化")
	}
	return pluginCtx.RawRPCWithTimeout(method, params, timeout, nil)
}

func logRPCError(what string, err error) {
	if err != nil && logger != nil {
		logger.Warn("channel 子插件宿主 RPC 失败", map[string]any{"what": what, "error": err.Error()})
	}
}

func idsOfInstances[T any](list []channelInstance[T]) []string {
	out := make([]string, 0, len(list))
	for _, inst := range list {
		if id := strings.TrimSpace(inst.Account); id != "" {
			out = append(out, id)
		}
	}
	return out
}

func applyChannelConfig(channel string, cfg config.ConnectorsConfig, stateDir string, start bool) {
	rt.mu.Lock()
	if rt.hub != nil {
		rt.hub.Stop()
		rt.hub = nil
	}
	rt.channel = channel
	rt.cfg = cfg
	rt.stateDir = stateDir
	rt.mu.Unlock()

	hub := channels.NewHub(logger)
	hub.SetObserveUnmentioned(true)
	hub.OnMediaDownloaded(func(msg channels.Message) {
		_, err := hostRPC("channelsHub.mediaDownloaded", msg, 60*time.Second)
		logRPCError("mediaDownloaded", err)
	})
	hub.OnDeviceEvent(func(name string, payload any) {
		_, err := hostRPC("channelsHub.deviceEvent", map[string]any{"name": name, "payload": payload}, 60*time.Second)
		logRPCError("deviceEvent", err)
	})
	hub.OnRevoke(func(channel, account, chatID, messageID string) {
		_, err := hostRPC("channelsHub.revoke", map[string]any{"channel": channel, "account": account, "chatId": chatID, "messageId": messageID}, 60*time.Second)
		logRPCError("revoke", err)
	})
	hub.OnCardAction(func(payload map[string]any) {
		_, err := hostRPC("channelsHub.cardAction", payload, 60*time.Second)
		logRPCError("cardAction", err)
	})
	hub.OnAdapterReport(func(channel, account, state, detail, identity string) {
		_, err := hostRPC("channelsHub.adapterReport", map[string]any{
			"channel": channel, "account": account, "state": state, "detail": detail, "identity": identity,
		}, 30*time.Second)
		logRPCError("adapterReport", err)
	})
	hub.OnReplyResult(func(msg channels.Message, err error) {
		errText := ""
		if err != nil {
			errText = err.Error()
		}
		_, rerr := hostRPC("channelsHub.replyResult", map[string]any{"message": msg, "error": errText}, 60*time.Second)
		logRPCError("replyResult", rerr)
	})
	remoteInbound := func(_ context.Context, msg channels.Message) (channels.Reply, error) {
		raw, err := hostRPC("channelsHub.inbound", msg, 10*time.Minute)
		if err != nil {
			return channels.Reply{}, err
		}
		var reply channels.Reply
		if len(raw) > 0 && string(raw) != "null" {
			if jerr := json.Unmarshal(raw, &reply); jerr != nil {
				return channels.Reply{}, jerr
			}
		}
		return reply, nil
	}
	registerSender := func(channel, account string, sender channels.SendFunc) {
		if account != "" {
			hub.SetAccountSender(channel, account, sender)
		} else {
			hub.SetSender(channel, sender)
		}
	}
	registerFetcher := func(channel, account string, fn func(context.Context, channels.Message) []channels.Attachment) {
		hub.SetMediaFetcher(channel, account, fn)
	}
	ensureAccounts := func(channel string, ids []string) {
		if len(ids) == 0 {
			return
		}
		_, err := hostRPC("channelsHub.ensureAccounts", map[string]any{"channel": channel, "ids": ids}, 30*time.Second)
		logRPCError("ensureAccounts/"+channel, err)
	}
	names := []string{}
	switch channel {
	case "telegram":
		list := telegramInstances(cfg.Telegram)
		ensureAccounts("telegram", idsOfInstances(list))
		if len(list) > 0 {
			hub.Register("telegram", remoteInbound)
			for _, inst := range list {
				c := channels.NewTelegram(inst.Cfg, hub, logger, stateDir)
				if inst.Account != "" {
					c.SetAccountID(inst.Account)
					registerSender("telegram", inst.Account, c.Send)
					registerFetcher("telegram", inst.Account, c.FetchAttachments)
					names = append(names, "telegram/"+inst.Account)
				} else {
					registerSender("telegram", "", c.Send)
					registerFetcher("telegram", "", c.FetchAttachments)
					names = append(names, "telegram")
				}
				hub.AddConnector(c)
			}
		}
	case "qq":
		list := qqInstances(cfg.QQ)
		ensureAccounts("qq", idsOfInstances(list))
		if len(list) > 0 {
			hub.Register("qq", remoteInbound)
			for _, inst := range list {
				c := channels.NewQQ(inst.Cfg, hub, logger, stateDir)
				if inst.Account != "" {
					c.SetAccountID(inst.Account)
					registerSender("qq", inst.Account, c.Send)
					registerFetcher("qq", inst.Account, c.FetchAttachments)
					names = append(names, "qq/"+inst.Account)
				} else {
					registerSender("qq", "", c.Send)
					registerFetcher("qq", "", c.FetchAttachments)
					names = append(names, "qq")
				}
				hub.AddConnector(c)
			}
		}
	case "discord":
		list := discordInstances(cfg.Discord)
		ensureAccounts("discord", idsOfInstances(list))
		if len(list) > 0 {
			hub.Register("discord", remoteInbound)
			for _, inst := range list {
				c := channels.NewDiscord(inst.Cfg, hub, logger, stateDir)
				if inst.Account != "" {
					c.SetAccountID(inst.Account)
					registerSender("discord", inst.Account, c.Send)
					registerFetcher("discord", inst.Account, c.FetchAttachments)
					names = append(names, "discord/"+inst.Account)
				} else {
					registerSender("discord", "", c.Send)
					registerFetcher("discord", "", c.FetchAttachments)
					names = append(names, "discord")
				}
				hub.AddConnector(c)
			}
		}
	case "kook":
		list := kookInstances(cfg.KOOK)
		ensureAccounts("kook", idsOfInstances(list))
		if len(list) > 0 {
			hub.Register("kook", remoteInbound)
			for _, inst := range list {
				c := channels.NewKOOK(inst.Cfg, hub, logger, stateDir)
				if inst.Account != "" {
					c.SetAccountID(inst.Account)
					registerSender("kook", inst.Account, c.Send)
					registerFetcher("kook", inst.Account, c.FetchAttachments)
					names = append(names, "kook/"+inst.Account)
				} else {
					registerSender("kook", "", c.Send)
					registerFetcher("kook", "", c.FetchAttachments)
					names = append(names, "kook")
				}
				hub.AddConnector(c)
			}
		}
	case "qqofficial":
		list := qqOfficialInstances(cfg.QQOfficial)
		ensureAccounts("qqofficial", idsOfInstances(list))
		if len(list) > 0 {
			hub.Register("qqofficial", remoteInbound)
			for _, inst := range list {
				c := channels.NewQQOfficial(inst.Cfg, hub, logger, stateDir)
				if inst.Account != "" {
					c.SetAccountID(inst.Account)
					registerSender("qqofficial", inst.Account, c.Send)
					registerFetcher("qqofficial", inst.Account, c.FetchAttachments)
					names = append(names, "qqofficial/"+inst.Account)
				} else {
					registerSender("qqofficial", "", c.Send)
					registerFetcher("qqofficial", "", c.FetchAttachments)
					names = append(names, "qqofficial")
				}
				hub.AddConnector(c)
			}
		}
	case "feishu":
		list := feishuInstances(cfg.Feishu)
		ensureAccounts("feishu", idsOfInstances(list))
		if len(list) > 0 {
			hub.Register("feishu", remoteInbound)
			for _, inst := range list {
				c := channels.NewFeishu(inst.Cfg, hub, logger, stateDir)
				if inst.Account != "" {
					c.SetAccountID(inst.Account)
					registerSender("feishu", inst.Account, c.Send)
					registerFetcher("feishu", inst.Account, c.FetchAttachments)
					names = append(names, "feishu/"+inst.Account)
				} else {
					registerSender("feishu", "", c.Send)
					registerFetcher("feishu", "", c.FetchAttachments)
					names = append(names, "feishu")
				}
				hub.AddConnector(c)
			}
		}
	}
	rt.mu.Lock()
	rt.hub = hub
	rt.mu.Unlock()
	if start && len(names) > 0 {
		hub.Start(context.Background())
	}
	if logger != nil {
		logger.Info("channels-hub 子插件连接器已启动", map[string]any{"plugin": pluginCtx.ID, "channels": names})
	}
}

func decodeArgs(args []any, idx int, out any) error {
	if len(args) <= idx || args[idx] == nil {
		return errors.New("缺少参数")
	}
	raw, err := json.Marshal(args[idx])
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func main() {
	logger = logx.New(os.Stderr, logx.LevelInfo)
	rt = &channelRuntime{}
	plugin := &pluginsdk.Plugin{
		OnStart: func(ctx *pluginsdk.Context) error {
			pluginCtx = ctx
			channel := strings.TrimPrefix(ctx.ID, "channels-hub/")
			if channel == ctx.ID || strings.Contains(channel, "/") {
				return fmt.Errorf("无效的 channels-hub 子插件 ID：%s", ctx.ID)
			}
			raw, err := hostRPC("channelsHub.config", map[string]any{}, 30*time.Second)
			if err != nil {
				return fmt.Errorf("读取渠道配置失败：%w", err)
			}
			var snap hubSnapshot
			if err := json.Unmarshal(raw, &snap); err != nil {
				return fmt.Errorf("解析渠道配置失败：%w", err)
			}
			applyChannelConfig(channel, snap.Connectors, snap.StateDir, true)
			ctx.Provide("channelsConnector", map[string]func(args []any) (any, error){
				"send": func(args []any) (any, error) {
					var out channels.Outgoing
					if err := decodeArgs(args, 0, &out); err != nil {
						return nil, err
					}
					hub := currentHub()
					if hub == nil {
						return nil, errors.New("频道连接器未启动")
					}
					cctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
					defer cancel()
					if err := hub.Send(cctx, out); err != nil {
						return nil, err
					}
					return map[string]any{"ok": true}, nil
				},
				"fetchMedia": func(args []any) (any, error) {
					var msg channels.Message
					if err := decodeArgs(args, 0, &msg); err != nil {
						return nil, err
					}
					hub := currentHub()
					if hub == nil {
						return msg, nil
					}
					cctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
					defer cancel()
					return hub.FetchMedia(cctx, msg), nil
				},
				"reload": func(args []any) (any, error) {
					var snap hubSnapshot
					if err := decodeArgs(args, 0, &snap); err != nil {
						return nil, err
					}
					applyChannelConfig(channel, snap.Connectors, snap.StateDir, true)
					return map[string]any{"ok": true}, nil
				},
				"pid": func(args []any) (any, error) { return map[string]any{"pid": os.Getpid(), "channel": channel}, nil },
			})
			ctx.Logf("info", "channels-hub 子插件启动（%s）", channel)
			return nil
		},
		OnStop: func(ctx *pluginsdk.Context) {
			rt.mu.Lock()
			if rt.hub != nil {
				rt.hub.Stop()
				rt.hub = nil
			}
			rt.mu.Unlock()
		},
	}
	if err := pluginsdk.Serve(plugin); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
