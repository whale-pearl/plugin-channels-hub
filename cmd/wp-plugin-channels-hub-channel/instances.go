package main

import (
	"regexp"
	"strings"

	"whale-pearl-go/internal/config"
)

var accountIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func validAccountID(id string) bool { return accountIDPattern.MatchString(id) }

type channelInstance[T any] struct {
	Account string
	Cfg     T
}

func mergeAutoReply(base, override *bool) *bool {
	if override != nil {
		return override
	}
	return base
}

func telegramInstances(c config.TelegramConfig) []channelInstance[config.TelegramConfig] {
	if len(c.Accounts) == 0 {
		if c.Enabled && strings.TrimSpace(c.Token) != "" {
			return []channelInstance[config.TelegramConfig]{{Cfg: c}}
		}
		return nil
	}
	var out []channelInstance[config.TelegramConfig]
	seen := map[string]bool{}
	for _, acc := range c.Accounts {
		id := strings.TrimSpace(acc.ID)
		if !validAccountID(id) || seen[id] {
			continue
		}
		seen[id] = true
		if len(out) >= 20 {
			break
		}
		if !c.Enabled || (acc.Enabled != nil && !*acc.Enabled) {
			continue
		}
		ic := c
		ic.Accounts = nil
		ic.Token = firstNonEmpty(acc.Token, acc.BotToken, ic.Token)
		if acc.APIBase != "" {
			ic.APIBase = acc.APIBase
		}
		ic.AutoReply = mergeAutoReply(ic.AutoReply, acc.AutoReply)
		if acc.TimeoutSeconds > 0 {
			ic.TimeoutSeconds = acc.TimeoutSeconds
		}
		if acc.MaxMediaBytes > 0 {
			ic.MaxMediaBytes = acc.MaxMediaBytes
		}
		if acc.DownloadMedia != nil {
			ic.DownloadMedia = acc.DownloadMedia
		}
		if strings.TrimSpace(ic.Token) != "" {
			out = append(out, channelInstance[config.TelegramConfig]{Account: id, Cfg: ic})
		}
	}
	return out
}

func qqInstances(c config.QQConfig) []channelInstance[config.QQConfig] {
	if len(c.Accounts) == 0 {
		if c.Enabled && strings.TrimSpace(c.WSURL) != "" {
			return []channelInstance[config.QQConfig]{{Cfg: c}}
		}
		return nil
	}
	var out []channelInstance[config.QQConfig]
	seen := map[string]bool{}
	for _, acc := range c.Accounts {
		id := strings.TrimSpace(acc.ID)
		if !validAccountID(id) || seen[id] {
			continue
		}
		seen[id] = true
		if len(out) >= 20 {
			break
		}
		if !c.Enabled || (acc.Enabled != nil && !*acc.Enabled) {
			continue
		}
		ic := c
		ic.Accounts = nil
		if acc.WSURL != "" {
			ic.WSURL = acc.WSURL
		}
		if acc.AccessToken != "" {
			ic.AccessToken = acc.AccessToken
		}
		if acc.SelfID != "" {
			ic.SelfID = acc.SelfID
		}
		ic.AutoReply = mergeAutoReply(ic.AutoReply, acc.AutoReply)
		if acc.RequestTimeoutSecond > 0 {
			ic.RequestTimeoutSecond = acc.RequestTimeoutSecond
		}
		if acc.HeartbeatSecond > 0 {
			ic.HeartbeatSecond = acc.HeartbeatSecond
		}
		if acc.ReconnectMaxSecond > 0 {
			ic.ReconnectMaxSecond = acc.ReconnectMaxSecond
		}
		if acc.MaxMediaBytes > 0 {
			ic.MaxMediaBytes = acc.MaxMediaBytes
		}
		if acc.DownloadMedia != nil {
			ic.DownloadMedia = acc.DownloadMedia
		}
		if strings.TrimSpace(ic.WSURL) != "" {
			out = append(out, channelInstance[config.QQConfig]{Account: id, Cfg: ic})
		}
	}
	return out
}

func discordInstances(c config.DiscordConfig) []channelInstance[config.DiscordConfig] {
	if len(c.Accounts) == 0 {
		if c.Enabled && strings.TrimSpace(c.BotToken) != "" {
			return []channelInstance[config.DiscordConfig]{{Cfg: c}}
		}
		return nil
	}
	var out []channelInstance[config.DiscordConfig]
	seen := map[string]bool{}
	for _, acc := range c.Accounts {
		id := strings.TrimSpace(acc.ID)
		if !validAccountID(id) || seen[id] {
			continue
		}
		seen[id] = true
		if len(out) >= 20 {
			break
		}
		if !c.Enabled || (acc.Enabled != nil && !*acc.Enabled) {
			continue
		}
		ic := c
		ic.Accounts = nil
		ic.BotToken = firstNonEmpty(acc.BotToken, acc.Token, ic.BotToken)
		if acc.APIBase != "" {
			ic.APIBase = acc.APIBase
		}
		ic.AutoReply = mergeAutoReply(ic.AutoReply, acc.AutoReply)
		if acc.Intents != nil {
			ic.Intents = *acc.Intents
		}
		if acc.RequestTimeoutSecond > 0 {
			ic.RequestTimeoutSecond = acc.RequestTimeoutSecond
		}
		if acc.ReconnectMaxSecond > 0 {
			ic.ReconnectMaxSecond = acc.ReconnectMaxSecond
		}
		if acc.MaxMediaBytes > 0 {
			ic.MaxMediaBytes = acc.MaxMediaBytes
		}
		if acc.DownloadMedia != nil {
			ic.DownloadMedia = acc.DownloadMedia
		}
		if strings.TrimSpace(ic.BotToken) != "" {
			out = append(out, channelInstance[config.DiscordConfig]{Account: id, Cfg: ic})
		}
	}
	return out
}

func kookInstances(c config.KOOKConfig) []channelInstance[config.KOOKConfig] {
	if len(c.Accounts) == 0 {
		if c.Enabled && strings.TrimSpace(c.Token) != "" {
			return []channelInstance[config.KOOKConfig]{{Cfg: c}}
		}
		return nil
	}
	var out []channelInstance[config.KOOKConfig]
	seen := map[string]bool{}
	for _, acc := range c.Accounts {
		id := strings.TrimSpace(acc.ID)
		if !validAccountID(id) || seen[id] {
			continue
		}
		seen[id] = true
		if len(out) >= 20 {
			break
		}
		if !c.Enabled || (acc.Enabled != nil && !*acc.Enabled) {
			continue
		}
		ic := c
		ic.Accounts = nil
		ic.Token = firstNonEmpty(acc.Token, acc.BotToken, ic.Token)
		if acc.APIBase != "" {
			ic.APIBase = acc.APIBase
		}
		ic.AutoReply = mergeAutoReply(ic.AutoReply, acc.AutoReply)
		if acc.RequestTimeoutSecond > 0 {
			ic.RequestTimeoutSecond = acc.RequestTimeoutSecond
		}
		if acc.HeartbeatIntervalSec > 0 {
			ic.HeartbeatIntervalSecond = acc.HeartbeatIntervalSec
		} else if acc.HeartbeatSecond > 0 {
			ic.HeartbeatIntervalSecond = acc.HeartbeatSecond
		}
		if acc.ReconnectMaxSecond > 0 {
			ic.ReconnectMaxSecond = acc.ReconnectMaxSecond
		}
		if acc.MaxMediaBytes > 0 {
			ic.MaxMediaBytes = acc.MaxMediaBytes
		}
		if acc.DownloadMedia != nil {
			ic.DownloadMedia = acc.DownloadMedia
		}
		if strings.TrimSpace(ic.Token) != "" {
			out = append(out, channelInstance[config.KOOKConfig]{Account: id, Cfg: ic})
		}
	}
	return out
}

func qqOfficialInstances(c config.QQOfficialConfig) []channelInstance[config.QQOfficialConfig] {
	if len(c.Accounts) == 0 {
		if c.Enabled && strings.TrimSpace(c.AppID) != "" && strings.TrimSpace(c.AppSecret) != "" {
			return []channelInstance[config.QQOfficialConfig]{{Cfg: c}}
		}
		return nil
	}
	var out []channelInstance[config.QQOfficialConfig]
	seen := map[string]bool{}
	for _, acc := range c.Accounts {
		id := strings.TrimSpace(acc.ID)
		if !validAccountID(id) || seen[id] {
			continue
		}
		seen[id] = true
		if len(out) >= 20 {
			break
		}
		if !c.Enabled || (acc.Enabled != nil && !*acc.Enabled) {
			continue
		}
		ic := c
		ic.Accounts = nil
		if acc.AppID != "" {
			ic.AppID = acc.AppID
		}
		if acc.AppSecret != "" {
			ic.AppSecret = acc.AppSecret
		}
		if acc.APIBase != "" {
			ic.APIBase = acc.APIBase
		}
		if acc.TokenURL != "" {
			ic.TokenURL = acc.TokenURL
		}
		if acc.Sandbox != nil {
			ic.Sandbox = *acc.Sandbox
		}
		if acc.GroupC2C != nil {
			ic.GroupC2C = acc.GroupC2C
		}
		if acc.GuildDirect != nil {
			ic.GuildDirect = acc.GuildDirect
		}
		ic.AutoReply = mergeAutoReply(ic.AutoReply, acc.AutoReply)
		if acc.RequestTimeoutSecond > 0 {
			ic.RequestTimeoutSecond = acc.RequestTimeoutSecond
		}
		if acc.ReconnectMaxSecond > 0 {
			ic.ReconnectMaxSecond = acc.ReconnectMaxSecond
		}
		if acc.MaxMediaBytes > 0 {
			ic.MaxMediaBytes = acc.MaxMediaBytes
		}
		if acc.DownloadMedia != nil {
			ic.DownloadMedia = acc.DownloadMedia
		}
		if strings.TrimSpace(ic.AppID) != "" && strings.TrimSpace(ic.AppSecret) != "" {
			out = append(out, channelInstance[config.QQOfficialConfig]{Account: id, Cfg: ic})
		}
	}
	return out
}

func feishuInstances(c config.FeishuConfig) []channelInstance[config.FeishuConfig] {
	if len(c.Accounts) == 0 {
		if c.Enabled && strings.TrimSpace(c.AppID) != "" && strings.TrimSpace(c.AppSecret) != "" {
			return []channelInstance[config.FeishuConfig]{{Cfg: c}}
		}
		return nil
	}
	var out []channelInstance[config.FeishuConfig]
	seen := map[string]bool{}
	for _, acc := range c.Accounts {
		id := strings.TrimSpace(acc.ID)
		if !validAccountID(id) || seen[id] {
			continue
		}
		seen[id] = true
		if len(out) >= 20 {
			break
		}
		if !c.Enabled || (acc.Enabled != nil && !*acc.Enabled) {
			continue
		}
		ic := c
		ic.Accounts = nil
		if acc.AppID != "" {
			ic.AppID = acc.AppID
		}
		if acc.AppSecret != "" {
			ic.AppSecret = acc.AppSecret
		}
		if acc.APIBase != "" {
			ic.APIBase = acc.APIBase
		}
		ic.AutoReply = mergeAutoReply(ic.AutoReply, acc.AutoReply)
		if acc.RequestTimeoutSecond > 0 {
			ic.RequestTimeoutSecond = acc.RequestTimeoutSecond
		}
		if acc.ReconnectMaxSecond > 0 {
			ic.ReconnectMaxSecond = acc.ReconnectMaxSecond
		}
		if acc.MaxMediaBytes > 0 {
			ic.MaxMediaBytes = acc.MaxMediaBytes
		}
		if acc.DownloadMedia != nil {
			ic.DownloadMedia = acc.DownloadMedia
		}
		if strings.TrimSpace(ic.AppID) != "" && strings.TrimSpace(ic.AppSecret) != "" {
			out = append(out, channelInstance[config.FeishuConfig]{Account: id, Cfg: ic})
		}
	}
	return out
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
