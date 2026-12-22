/*! Copyright (c) 2026 iinukami and contributors.
 * SPDX-License-Identifier: AGPL-3.0-only
 * Additional terms under AGPLv3 Section 7: see LICENSE-ADDITIONAL.
 */
import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Hub } from "../src/hub.ts";
import { DEFAULT_POLICY, sanitizeSettings, type HubSettings } from "../src/config.ts";
import type { ChannelPolicy } from "../shared/contract.ts";
import type { HubImageSafetyDecision } from "../src/hub.ts";
import { registerTools } from "../src/tools.ts";
import { PNG_1X1, fakeContext } from "./helpers.ts";

const NOW = 1_700_000_000_000;

function settingsWith(overrides: Partial<ChannelPolicy> = {}): HubSettings {
  const settings = sanitizeSettings({ defaults: DEFAULT_POLICY });
  settings.channels.qq = { ...settings.channels.qq, ...overrides };
  return settings;
}

test("channels-hub 出站图片闸门：公共渠道按内核决策拦截/放行，私聊允许，排队图片出站前二次检查", async () => {
  const dir = await mkdtemp(join(tmpdir(), "hub-image-safety-"));
  try {
    const absFile = join(dir, "pic.png");
    await writeFile(absFile, PNG_1X1);
    const calls: any[] = [];
    let allow = false;
    const imageSafety = {
      async checkOutbound(input: any): Promise<HubImageSafetyDecision> {
        calls.push(input);
        if (input.peer?.startsWith("direct:")) return { allowed: true, target: "private" };
        return allow
          ? { allowed: true, target: "public" }
          : { allowed: false, target: "public", reason: "图片未通过安全校验，禁止发送到公共渠道" };
      },
    };
    const hub = new Hub({ settings: settingsWith({ ttsMode: "off" }), now: () => NOW, imageSafety });
    const env = fakeContext();
    registerTools(env.ctx, hub, { workspaceRoot: async () => dir });
    const tool = env.tools.find((item) => item.name === "channels_hub_send_image")!;

    // 私聊直接允许
    const privateResult = await tool.run({ path: absFile }, { id: "s-private", channel: "hub-qq", account: "acc", peer: "direct:100" });
    assert.equal(privateResult.ok, true);
    assert.equal(calls.at(-1).peer, "direct:100");
    assert.equal(calls.at(-1).targetPolicy.nsfwPolicy, "deny");
    assert.equal(calls.at(-1).path, absFile);

    // 公共渠道（默认 nsfwPolicy=deny）被内核拒绝：工具返回 ok:false，不入队
    const blocked = await tool.run({ path: "pic.png" }, { id: "s-group", channel: "hub-qq", account: "acc", peer: "group:g1:u1" });
    assert.equal(blocked.ok, false);
    assert.match(blocked.error, /禁止发送到公共渠道/);
    assert.equal(calls.at(-1).peer, "group:g1:u1");
    assert.equal(calls.at(-1).targetPolicy.nsfwPolicy, "deny");

    // 平台允许 NSFW（如 X 类平台）：策略传入 allow，内核放行后正常入队
    allow = true;
    const allowHub = new Hub({ settings: settingsWith({ ttsMode: "off", nsfwPolicy: "allow" }), now: () => NOW, imageSafety });
    const env2 = fakeContext();
    registerTools(env2.ctx, allowHub, { workspaceRoot: async () => dir });
    const tool2 = env2.tools.find((item) => item.name === "channels_hub_send_image")!;
    const allowed = await tool2.run({ path: absFile }, { id: "s-x", channel: "hub-qq", account: "acc", peer: "group:g1:u1" });
    assert.equal(allowed.ok, true);
    assert.equal(calls.at(-1).targetPolicy.nsfwPolicy, "allow");

    // 即便绕过工具直接入队，prepareOutbound 出站前也会二次检查：拒绝后不发送图片并带 imageError
    allow = false;
    const hub3 = new Hub({ settings: settingsWith({ ttsMode: "off" }), now: () => NOW, imageSafety });
    hub3.queueOutboundImage({
      image: { mime: "image/png", base64: Buffer.from(PNG_1X1).toString("base64"), filename: "pic.png" },
      bytes: PNG_1X1.length, sessionId: "s-direct-queue", channel: "qq", account: "acc", peer: "group:g1",
    });
    const plan = await hub3.prepareOutbound({ channel: "qq", account: "acc", peer: "group:g1", sessionId: "s-direct-queue", text: "配文" });
    assert.equal(plan.images, undefined);
    assert.match(plan.imageError ?? "", /禁止发送到公共渠道/);
    assert.equal(plan.text, "配文");

    // 长回复转图片是代码渲染的纯文本 PNG，不做 NSFW 判断，即便图片闸门拒绝普通图片也直接发送。
    const callsBefore = calls.length;
    const longHub = new Hub({
      settings: settingsWith({ ttsMode: "off", longReplyToImage: true, longReplyToImageThreshold: 10, longReplyToImageKeepText: false }),
      now: () => NOW,
      imageSafety,
      renderImage: () => [Buffer.from(PNG_1X1)],
    });
    const longPlan = await longHub.prepareOutbound({ channel: "qq", account: "acc", peer: "group:g1:u1", text: "这是一段超过五十个字的模型回复正文".repeat(4) });
    assert.equal(longPlan.imageApplied, true);
    assert.equal(longPlan.images?.length, 1);
    assert.equal(longPlan.imageError, undefined);
    assert.equal(calls.length, callsBefore, "长回复转图片不应调用内核图片安全闸门");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
