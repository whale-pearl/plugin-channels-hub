// wp-plugin-channels-hub 是 channels-hub 外挂 Go 二进制插件：
// 独立进程运行六个平台连接器（Telegram / QQ / Discord / KOOK / QQ 官方 / 飞书）与 Hub；
// 入站消息经 channelsHub.inbound RPC 交给内核完整路由/策略/Agent 链路并返回 Reply，
// 连接器随即经自身 Send 回复，并通过 channelsHub.replyResult 等 RPC 回写内核回执与事件。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

type hubRuntime struct {
	mu       sync.Mutex
	cfg      config.ConnectorsConfig
	stateDir string
	hub      *channels.Hub
}

var (
	pluginCtx *pluginsdk.Context
	rt        *hubRuntime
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
		logger.Warn("channels-hub 宿主 RPC 失败", map[string]any{"what": what, "error": err.Error()})
	}
}

func childManagedChannels(dir string) map[string]bool {
	out := map[string]bool{}
	for _, ch := range []string{"telegram", "qq", "discord", "kook", "qqofficial", "feishu"} {
		if _, err := os.Stat(filepath.Join(dir, "sub", ch, "plugin.yaml")); err == nil {
			out[ch] = true
		}
	}
	return out
}

func applyConfig(cfg config.ConnectorsConfig, stateDir string, start bool) {
	rt.mu.Lock()
	if rt.hub != nil {
		rt.hub.Stop()
		rt.hub = nil
	}
	rt.cfg = cfg
	rt.stateDir = stateDir
	rt.mu.Unlock()

	hub := channels.NewHub(logger)
	hub.SetObserveUnmentioned(true)
	// Hub 生命周期回调：经 RPC 回写内核事件/回执/连接状态/撤回等。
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
	// 入站处理器：转发给内核完整消息路由/策略/Agent 链路。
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

	// 父插件仅运行没有独立子插件目录的渠道（兼容旧部署）；存在 sub/<channel>/plugin.yaml 时由子插件进程负责。
	managed := map[string]bool{}
	if pluginCtx != nil {
		managed = childManagedChannels(pluginCtx.Dir)
	}
	var tgList []channelInstance[config.TelegramConfig]
	var qqList []channelInstance[config.QQConfig]
	var dcList []channelInstance[config.DiscordConfig]
	var kookList []channelInstance[config.KOOKConfig]
	var qoList []channelInstance[config.QQOfficialConfig]
	var fsList []channelInstance[config.FeishuConfig]
	if !managed["telegram"] {
		tgList = telegramInstances(cfg.Telegram)
	}
	if !managed["qq"] {
		qqList = qqInstances(cfg.QQ)
	}
	if !managed["discord"] {
		dcList = discordInstances(cfg.Discord)
	}
	if !managed["kook"] {
		kookList = kookInstances(cfg.KOOK)
	}
	if !managed["qqofficial"] {
		qoList = qqOfficialInstances(cfg.QQOfficial)
	}
	if !managed["feishu"] {
		fsList = feishuInstances(cfg.Feishu)
	}

	ensureAccounts := func(channel string, ids []string) {
		if len(ids) == 0 {
			return
		}
		_, err := hostRPC("channelsHub.ensureAccounts", map[string]any{"channel": channel, "ids": ids}, 30*time.Second)
		logRPCError("ensureAccounts/"+channel, err)
	}
	collect := func(list []channelInstance[string]) []string { return nil }
	_ = collect
	idsOf := func(n int, get func(i int) string) []string {
		out := make([]string, 0, n)
		for i := 0; i < n; i++ {
			if id := get(i); id != "" {
				out = append(out, id)
			}
		}
		return out
	}
	tgIDs := idsOf(len(tgList), func(i int) string { return tgList[i].Account })
	qqIDs := idsOf(len(qqList), func(i int) string { return qqList[i].Account })
	dcIDs := idsOf(len(dcList), func(i int) string { return dcList[i].Account })
	kookIDs := idsOf(len(kookList), func(i int) string { return kookList[i].Account })
	qoIDs := idsOf(len(qoList), func(i int) string { return qoList[i].Account })
	fsIDs := idsOf(len(fsList), func(i int) string { return fsList[i].Account })
	ensureAccounts("telegram", tgIDs)
	ensureAccounts("qq", qqIDs)
	ensureAccounts("discord", dcIDs)
	ensureAccounts("kook", kookIDs)
	ensureAccounts("qqofficial", qoIDs)
	ensureAccounts("feishu", fsIDs)

	names := []string{}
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
	if len(tgList) > 0 {
		hub.Register("telegram", remoteInbound)
		for _, inst := range tgList {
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
	if len(qqList) > 0 {
		hub.Register("qq", remoteInbound)
		for _, inst := range qqList {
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
	if len(dcList) > 0 {
		hub.Register("discord", remoteInbound)
		for _, inst := range dcList {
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
	if len(kookList) > 0 {
		hub.Register("kook", remoteInbound)
		for _, inst := range kookList {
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
	if len(qoList) > 0 {
		hub.Register("qqofficial", remoteInbound)
		for _, inst := range qoList {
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
	if len(fsList) > 0 {
		hub.Register("feishu", remoteInbound)
		for _, inst := range fsList {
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
	rt.mu.Lock()
	rt.hub = hub
	rt.mu.Unlock()
	if start && len(names) > 0 {
		hub.Start(context.Background())
	}
	if logger != nil {
		logger.Info("channels-hub 外挂插件连接器已启动", map[string]any{"channels": names})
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
	rt = &hubRuntime{}
	plugin := &pluginsdk.Plugin{
		OnStart: func(ctx *pluginsdk.Context) error {
			pluginCtx = ctx
			raw, err := hostRPC("channelsHub.config", map[string]any{}, 30*time.Second)
			if err != nil {
				return fmt.Errorf("读取渠道配置失败：%w", err)
			}
			var snap hubSnapshot
			if err := json.Unmarshal(raw, &snap); err != nil {
				return fmt.Errorf("解析渠道配置失败：%w", err)
			}
			applyConfig(snap.Connectors, snap.StateDir, true)
			ctx.Provide("channelsHub", map[string]func(args []any) (any, error){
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
					applyConfig(snap.Connectors, snap.StateDir, true)
					return map[string]any{"ok": true}, nil
				},
				"pid": func(args []any) (any, error) { return map[string]any{"pid": os.Getpid()}, nil },
			})
			ctx.Logf("info", "channels-hub 外挂插件启动")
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
		Routes: []pluginsdk.Route{
			{Method: "GET", Path: "/plugins/channels-hub/", Title: "消息渠道中心", Settings: true, Navigation: true, Handler: func(_ *pluginsdk.Request, res *pluginsdk.ResponseWriter) {
				res.SetHeader("Content-Type", "text/html; charset=utf-8")
				res.WriteHeader(200)
				_, _ = res.Write([]byte("<!doctype html><meta charset=utf-8><title>消息渠道中心</title><p>页面由宿主内核提供；连接器运行于 channels-hub 外挂插件进程。</p>"))
			}},
			{Method: "GET", Path: "/plugins/channels-hub/qq/", Title: "QQ", Settings: true, Handler: dummyPage},
			{Method: "GET", Path: "/plugins/channels-hub/qqofficial/", Title: "QQ 官方机器人", Settings: true, Handler: dummyPage},
			{Method: "GET", Path: "/plugins/channels-hub/kook/", Title: "KOOK", Settings: true, Handler: dummyPage},
			{Method: "GET", Path: "/plugins/channels-hub/feishu/", Title: "飞书", Settings: true, Handler: dummyPage},
			{Method: "GET", Path: "/plugins/channels-hub/telegram/", Title: "Telegram", Settings: true, Handler: dummyPage},
			{Method: "GET", Path: "/plugins/channels-hub/discord/", Title: "Discord", Settings: true, Handler: dummyPage},
		},
	}
	if err := pluginsdk.Serve(plugin); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func dummyPage(_ *pluginsdk.Request, res *pluginsdk.ResponseWriter) {
	res.SetHeader("Content-Type", "text/html; charset=utf-8")
	res.WriteHeader(200)
	_, _ = res.Write([]byte("<!doctype html><meta charset=utf-8><title>子渠道</title>"))
}
