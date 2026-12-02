import { Api } from "teleproto";
import { Plugin, PluginRuntimeContext } from "@utils/pluginBase";
import { getPrefixes } from "@utils/pluginManager";
import { getGlobalClient } from "@utils/runtimeManager";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { randomUUID } from "node:crypto";

/**
 * hb — TeleBox Classic 0.2.9 定向抢红包插件。
 *
 * 使用：在任意聊天执行 `.hb @bot`，绑定后直接开启。
 * 按真实 Bot ID 全局匹配，不受管理命令发送位置影响；数据在 assets/hb/state.json。
 *
 * 安全边界：只提交明确选定的 callback，不打开链接、WebApp、支付或授权页面。
 * Bot 身份、红包关键词及按钮文字只是触发条件，不能证明 Bot 的业务行为安全。
 * 不承诺抢到，也不将 RPC 返回当成领取成功；结果不确定时宁可漏领，不重复提交。
 * 运行前应遵守所在群及 Bot 的使用规则。仅支持单进程运行，不支持共享状态多实例。
 */
type Rule = { bot: string; label: string; buttons: string[]; enabled: boolean; since: number; owner: string };
type State = { version: 1 | 2; rules: Record<string, Rule>; seen: Record<string, number>; pausedUntil: number };
type Button = { text: string; kind: string; data?: Buffer };
const root = path.resolve("assets/hb");
const esc = (v: string) => v.replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]!));
const packet = (s: string) => /红包|紅包/.test(s);
// 红包初始正文可为空，按钮为可变祝福语；不能据此推断稳定的 callback 协议。
// 空正文的图片仅在可信 Bot 刚发送准备提示之后，且只有一个普通回调时作为候选。
const ended = (s: string) => /已.{0,8}(抢光|搶光|领完|領完|领取完|領取完|过期|過期)|红包.{0,8}(结束|結束|失效)/.test(s);
const claimLabel = (s: string) => /领取|領取|抢红包|搶紅包|拆红包|拆紅包|打开红包|打開紅包|开红包|開紅包|^\s*[🧧🎁\s]*(抢|搶|拆|开|開)[🧧🎁\s]*$/.test(s);
/**
 * 统一新旧 TL 按钮结构：layer 229 将类型与 data 放在 button.type，旧层直接放在按钮上。
 * 必须先核对类型白名单，再读取原始字节；有 data 字段不代表它就是回调按钮。
 * 需要密码的回调也拒绝，避免自动进入授权流程。返回值只在内存使用，不打印 data。
 */
export function buttonsOf(msg: Api.Message): Button[] {
  const rows = (msg.replyMarkup as any)?.rows;
  if (!Array.isArray(rows)) return [];
  const result: Button[] = [];
  for (const row of rows) for (const b of row.buttons || []) {
    const t = b.type || b;
    const kind = t.className || t.constructor?.name || "unknown";
    const callback = kind === "InlineButtonTypeCallback" || kind === "KeyboardButtonCallback";
    result.push({ text: String(b.text || ""), kind, data: callback && (Buffer.isBuffer(t.data) || t.data instanceof Uint8Array) && !t.requiresPassword ? Buffer.from(t.data) : undefined });
  }
  return result;
}
const help = () => {
  const c = esc(`${getPrefixes()[0] || "."}hb`);
  return `<b>🧧 抢红包助手</b>\n\n<b>🤖 机器人绑定:</b>\n• <code>${c} &lt;@机器人用户名&gt;</code> - 添加并立即开启\n\n<b>🛠 绑定管理:</b>\n• <code>${c} list</code> - 查看绑定状态与管理指令\n\n<b>📋 回调查看:</b>\n• <code>${c} status</code> - 查看最近回调、耗时与限流等待`;
};

export class HbPlugin extends Plugin {
  name = "hb";
  description = help;
  listenMessageHandlerIgnoreEdited = false;
  private state: State = { version: 2, rules: {}, seen: {}, pausedUntil: 0 };
  private tail: Promise<unknown> = Promise.resolve();
  private managementTail: Promise<unknown> = Promise.resolve();
  private signal?: AbortSignal;
  private active = false;
  private queued = 0;
  // 不设人为延迟；Telegram 返回限流后才按服务端要求暂停。
  private recent = "尚未提交回调";
  private owner = "";
  private epoch = 0;
  private preparations = new Map<string, { bot: string; at: number; id: number }>();
  private contextualClaim(msg: Api.Message, readButtons: () => Button[] = () => buttonsOf(msg)) {
    const p = this.preparations.get(msg.chatId?.toString() || "");
    if (!p || p.bot !== msg.senderId?.toString() || Date.now() - p.at > 15000 || msg.id <= p.id || msg.message || !msg.photo) return false;
    const bs = readButtons();
    return bs.length === 1 && !!bs[0].data?.length;
  }
  private floodUntil = 0;
  private isPaused() { return Date.now() < Math.max(this.floodUntil, this.state.pausedUntil); }
  private arrivals = new WeakMap<Api.Message, number>();
  /** 只用已收到的 Bot 准备消息辅助识别，不请求群历史。 */
  private rememberPreparation(msg: Api.Message) {
    if (!this.live() || !msg.isGroup || !msg.chatId || !msg.senderId || msg.out || msg.fwdFrom || msg.viaBotId || this.isPaused()) return;
    if (!(msg.fromId instanceof Api.PeerUser) || !/正在准备红包|正在準備紅包/.test(msg.message || "")) return;
    const age = Date.now() / 1000 - Number(msg.date);
    if (!Number.isFinite(age) || age < -10 || age > 15) return;
    const bot = msg.senderId.toString();
    const rule = this.state.rules[bot];
    if (!rule?.enabled || rule.bot !== bot || rule.owner !== this.owner || Number(msg.date) < rule.since) return;
    const key = msg.chatId.toString();
    if (this.preparations.size >= 100) for (const [k, v] of this.preparations) if (Date.now() - v.at > 15000) this.preparations.delete(k);
    if (this.preparations.size < 100 || this.preparations.has(key)) this.preparations.set(key, { bot, at: Date.now(), id: msg.id });
  }
  private live() { return this.active && !this.signal?.aborted; }
  /** 状态变更与去重占位串行执行，网络回调在队列外等待。 */
  private serial<T>(fn: () => Promise<T>): Promise<T> {
    const result = this.tail.then(fn); this.tail = result.catch(() => undefined); return result;
  }
  /** 热重载时恢复配置；文件损坏必须报错停用，不能悄悄清空去重记录。 */
  async setup(ctx: PluginRuntimeContext) {
    this.signal = ctx.signal;
    const client = await getGlobalClient();
    if (!client) throw Error("hb 无法获取当前账号");
    this.owner = (await client.getMe()).id.toString();
    await fs.mkdir(root, { recursive: true, mode: 0o700 });
    try {
      const s: State = JSON.parse(await fs.readFile(path.join(root, "state.json"), "utf8"));
      if (![1, 2].includes(s.version) || !s.rules || Array.isArray(s.rules) || !s.seen || Array.isArray(s.seen) || !Number.isFinite(s.pausedUntil)) throw Error("invalid state");
      for (const [id, r] of Object.entries(s.rules)) if (!/^-?\d+$/.test(id) || !r || !/^\d+$/.test(r.bot) || typeof r.label !== "string" || typeof r.enabled !== "boolean" || !Number.isFinite(r.since) || !/^\d+$/.test(r.owner) || !Array.isArray(r.buttons) || r.buttons.some(x => typeof x !== "string" || !x || x.length > 256)) throw Error("invalid rule");
      for (const [k, v] of Object.entries(s.seen)) if (!/^-?\d+:\d+$/.test(k) || !Number.isFinite(v)) throw Error("invalid dedup record");
      // 旧规则仅授权单个会话，不得升级后自动扩展到所有会话；清除绑定但保留去重与限流。
      if (s.version === 1) { s.version = 2; s.rules = {}; await this.save(s); }
      else this.state = s;
    } catch (e) { if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw Error("hb 状态文件无效，拒绝覆盖"); }
    this.active = true;
  }
  async cleanup() { this.active = false; await this.tail; }
  /** 同目录临时文件 + rename 原子替换；写入失败时绝不继续提交领取回调。 */
  private async save(next: State) {
    const tmp = path.join(root, `.${randomUUID()}.tmp`);
    try { await fs.writeFile(tmp, JSON.stringify(next), { mode: 0o600, flag: "wx" }); await fs.rename(tmp, path.join(root, "state.json")); this.state = next; }
    catch (error) { await fs.unlink(tmp).catch(() => undefined); throw error; }
  }
  private copy(): State { return JSON.parse(JSON.stringify(this.state)); }
  /**
   * 共同入口条件：当前账号、绑定的真实 Bot 发送者、启用时间、消息年龄及正文。
   * viaBotId 是 inline 内容提供者，不是真实发送者，不能用它替代 senderId 校验。
   * 转发及 inline 代发一律跳过；年龄按原始发送时间计算，不因编辑而重新变年轻。
   */
  private matches(msg: Api.Message, readButtons?: () => Button[]): Rule | undefined {
    if (!this.live() || msg.out || msg.fwdFrom || msg.viaBotId || !msg.chatId || !msg.senderId || !(msg.fromId instanceof Api.PeerUser)) return;
    const r = this.state.rules[msg.senderId.toString()];
    const age = Date.now() / 1000 - Number(msg.date);
    if (!r?.enabled || !this.owner || r.owner !== this.owner || Number(msg.date) < r.since || r.bot !== msg.senderId.toString() || !Number.isFinite(age) || age < -10 || age > 120 || (!packet(msg.message || "") && !this.contextualClaim(msg, readButtons)) || ended(msg.message || "")) return;
    return r;
  }
  /** 新建与编辑走相同流水线；队列最多保留 20 个任务，积压时丢弃而非突发补抢。 */
  listenMessageHandler = async (msg: Api.Message) => {
    if (!this.arrivals.has(msg)) this.arrivals.set(msg, Date.now());
    this.rememberPreparation(msg);
    if (this.queued >= 20 || this.isPaused() || !msg.client || !msg.chatId) return;
    const key = `${msg.chatId}:${msg.id}`;
    if (this.state.seen[key] || !msg.replyMarkup || !this.matches(msg)) return;
    this.queued++;
    try { await this.receive(msg, key, msg.client); }
    catch { this.recent = "本地存储或处理异常，未自动重试"; console.error("[hb] processing-failed"); }
    finally { this.queued--; }
  };
  private async receive(msg: Api.Message, key: string, client: NonNullable<Api.Message["client"]>) {
    const epoch = this.epoch;
    const queuedAt = Date.now();
    let queueMs = 0;
    let saveMs = 0;
    const data = await this.serial(async () => {
      queueMs = Date.now() - queuedAt;
      if (epoch !== this.epoch || this.state.seen[key] || this.isPaused()) return;
      // 同步识别阶段只解析一次键盘；写盘后仍重新检查消息与绑定。
      let buttons: Button[] | undefined;
      const readButtons = () => buttons ??= buttonsOf(msg);
      const rule = this.matches(msg, readButtons);
      if (!rule) return;
      let contextual: boolean | undefined;
      const choices = readButtons().filter(b => b.data?.length && (rule.buttons.length ? rule.buttons.includes(b.text) : claimLabel(b.text) || (contextual ??= this.contextualClaim(msg, readButtons))));
      if (choices.length !== 1) return;
      const now = Date.now();
      // 一次遍历保留未过期记录，避免为每条记录分配临时键值对。
      const seen: State["seen"] = {};
      let count = 0;
      for (const id of Object.keys(this.state.seen)) {
        const ts = this.state.seen[id];
        if (now - ts >= 7 * 86400000) continue;
        seen[id] = ts;
        if (++count >= 10000) { this.recent = "去重记录已达上限，暂停提交"; return; }
      }
      // 同一消息先持久化占位，重启时也不会重放结果未知的回调。
      seen[key] = now;
      const saveStarted = Date.now();
      await this.save({ ...this.state, seen });
      saveMs = Date.now() - saveStarted;
      return choices[0].data;
    });
    if (!data || !this.matches(msg) || epoch !== this.epoch || this.isPaused()) return;
    const submittedAt = Date.now();
    const localMs = submittedAt - (this.arrivals.get(msg) || submittedAt);
    try {
      await client.invoke(new Api.messages.GetBotCallbackAnswer({ peer: msg.peerId, msgId: msg.id, data }));
      this.recent = `回调已返回，本地提交 ${localMs}ms（排队 ${queueMs}ms，写盘 ${saveMs}ms），RPC ${Date.now() - submittedAt}ms`;
    } catch (e) {
      const err = e as { seconds?: number; errorMessage?: string; message?: string };
      const label = String(err.errorMessage || err.message || "");
      const wait = Number(err.seconds) || Number(label.match(/(?:FLOOD|SLOWMODE)_WAIT[_ ](\d+)/)?.[1]);
      if (wait > 0 && Number.isFinite(wait)) {
        this.floodUntil = Math.max(this.floodUntil, Date.now() + (wait + 1) * 1000);
        await this.persistFlood();
        this.recent = "Telegram 限流，已暂停；该红包不重试";
      } else this.recent = "回调失败或结果未知，已去重，不自动重试";
    }
  }
  private async persistFlood() {
    await this.serial(async () => {
      const next = this.copy();
      next.pausedUntil = Math.max(next.pausedUntil, this.floodUntil);
      await this.save(next);
    }).catch(() => console.error("[hb] flood-state-save-failed"));
  }
  /** 管理命令在群聊、私聊、收藏夹均可执行；只有账号本人有权修改全局绑定。 */
  cmdHandlers = { hb: async (msg: Api.Message) => {
    const me = await msg.client?.getMe();
    if (!me || !msg.out || msg.senderId?.toString() !== me.id.toString() || !this.live()) return;
    const args = (msg.message || "").trim().split(/\s+/).slice(1);
    const c = esc(`${getPrefixes()[0] || "."}hb`);
    const prompt = `💡 请输入机器人用户名：<code>${c} &lt;@机器人用户名&gt;</code>`;
    const first = args.shift();
    if (!first) {
      await msg.edit({ text: prompt, parseMode: "html" });
      return;
    }
    const aliases = new Map([["pause", "off"], ["resume", "on"], ["del", "unbind"]]);
    const sub = aliases.get(first) ?? first;
    const command = ["bind", "off", "on", "unbind", "list", "status", "inspect"].includes(sub) ? sub : "bind";
    // 普通参数直接视作 Bot 用户名；保留旧 bind 写法兼容已有用法。
    const username = command === "bind" ? (first === "bind" ? args.shift() : first) : undefined;
    if (command === "bind" && (!username || !/^@?[a-zA-Z][a-zA-Z0-9_]{3,31}$/.test(username))) {
      await msg.edit({ text: prompt, parseMode: "html" });
      return;
    }
    // 管理命令保持原顺序，但网络查询不能占用领取所需的写盘队列。
    const task = this.managementTail.then(async () => {
      if (!this.live()) return;
      if (command === "inspect") {
        const target = await msg.getReplyMessage();
        if (!(target instanceof Api.Message)) { return "inspect 需要回复一条消息；绑定不需要回复。"; }
        return buttonsOf(target).slice(0, 20).map(b => `${esc(b.text.slice(0, 100))} — ${esc(b.kind)}（${b.data ? "回调" : "不执行"}）`).join("\n") || "没有 inline 按钮；未执行任何点击。";
      }
      let bot: Api.User | undefined;
      if (command === "bind" && username) {
        let entity;
        try { entity = await msg.client!.getEntity(username.startsWith("@") ? username : `@${username}`); }
        catch { return "无法解析这个用户名，原绑定未改变。请确认 Bot 用户名有效。"; }
        if (!(entity instanceof Api.User) || !entity.bot) return "目标不是 Bot，原绑定未改变。";
        bot = entity;
      }
      if (!this.live()) return;
      if (["bind", "off", "unbind"].includes(command)) { this.epoch++; this.preparations.clear(); }
      return this.serial(async () => {
        if (!this.live()) return;
        if (bot) {
          const next = this.copy();
          // 添加/重绑立即开启，只更新这个 Bot，不覆盖其它绑定，也不清除防重复记录。
          next.rules[bot.id.toString()] = { bot: bot.id.toString(), label: bot.username ? `@${bot.username}` : (bot.firstName || "Bot"), buttons: args.length ? [args.join(" ")] : [], enabled: true, since: Math.floor(Date.now() / 1000), owner: me.id.toString() };
          await this.save(next);
          return `✅ 已绑定并开启 <b>${esc(next.rules[bot.id.toString()].label)}</b>\n发送 <code>${esc(getPrefixes()[0] || ".")}hb list</code> 查看和管理。`;
        }
        if (command === "status") {
          const wait = Math.max(0, Math.ceil((Math.max(this.state.pausedUntil, this.floodUntil) - Date.now()) / 1000));
          return `📋 <b>回调查看</b>\n最近回调：${esc(this.recent)}\n限流等待：${wait} 秒`;
        }
        const entries = Object.entries(this.state.rules).filter(([, r]) => r.owner === me.id.toString()).sort(([a], [b]) => a.localeCompare(b));
        if (command === "list") {
          const rows = entries.map(([, r], i) => `${i + 1}. ${esc(r.label)} · ${r.enabled ? "🟢 开启" : "⏸ 已暂停"}`).join("\n");
          return `🧧 <b>红包管理</b>\n${rows || "暂无绑定"}\n\n<code>${c} on [编号]</code> - 开启绑定\n<code>${c} off [编号]</code> - 暂停绑定\n<code>${c} del [编号]</code> - 删除绑定\n编号以最新 list 为准；不带编号则操作全部。`;
        }
        if (!["on", "off", "unbind"].includes(command)) { return help(); }
        if (!entries.length) { return `尚未绑定 Bot。${prompt}`; }
        const selector = args.shift();
        let selected = entries;
        if (selector) {
          const index = /^\d+$/.test(selector) ? Number(selector) - 1 : -1;
          if (!Number.isSafeInteger(index) || index < 0 || index >= entries.length || args.length) { return `编号无效，请先发送 <code>${c} list</code> 查看。`; }
          selected = [entries[index]];
        }
        const next = this.copy();
        for (const [id] of selected) {
          if (command === "unbind") delete next.rules[id];
          else { next.rules[id].enabled = command === "on"; if (command === "on") next.rules[id].since = Math.floor(Date.now() / 1000) + 1; }
        }
        await this.save(next);
        return `${command === "unbind" ? "🗑 已删除" : command === "on" ? "🟢 已开启" : "⏸ 已暂停"}：${selected.map(([, r]) => esc(r.label)).join("、")}\n<code>${c} list</code> 查看最新列表。`;
      });
    });
    this.managementTail = task.catch(() => undefined);
    const reply = await task;
    if (reply !== undefined && this.live()) await msg.edit({ text: reply, parseMode: "html" });
  } };
}
export default new HbPlugin();
