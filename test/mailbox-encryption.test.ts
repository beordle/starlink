/**
 * 规范 §6.5 信箱正文静态加密测试（C.8）：
 * 1. 落盘密文不透明性：SQLite `mailbox_commands.command_json` 中绝不出现明文提示词，且路由列保持明文（T144）。
 * 2. 端到端闭环：离线提交 -> 密文入库 -> 宿主机上线领单解密执行 -> 终态清除 `command_json = NULL`。
 * 3. KEK 多版本零停机轮换（`k1` -> `k2`）：旧密文可读、新指令使用新密钥加密。
 * 4. 篡改与 AAD 调包防御：修改密文任意字节、在数据库里把两条指令密文互换或跨 Agent 调包均抛出 `MAILBOX_DECRYPT_FAILED`。
 */
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import {
  AesGcmKekProvider,
  EnvelopeMailboxCipher,
  loadMailboxCipherFromFile,
} from "@starlink/agent-gateway/mailboxCipher";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import {
  createTestIdentityProvider,
  registerTestAgent,
  startEnrolledHost,
  waitForCondition,
} from "@starlink/gateway-testkit";

const makeKey = () => randomBytes(32);

test("§6.5 静态信封加密：SQLite 不含明文正文、支持 KEK 轮换、篡改与 AAD 调包必拒", () => {
  const k1 = makeKey();
  const k2 = makeKey();
  const db = new DatabaseSync(":memory:");
  try {
    const cipherV1 = new EnvelopeMailboxCipher(
      new AesGcmKekProvider({ activeKeyId: "k1", keys: { k1 } }),
    );
    const gw1 = new StatelessAgentGateway(db, { now: () => 10_000, mailboxCipher: cipherV1 });
    registerTestAgent(gw1, { agentId: "ag-1", accountId: "acc-1" });
    registerTestAgent(gw1, { agentId: "ag-2", accountId: "acc-1" });

    const secretPrompt = "TOP_SECRET_PROMPT_DO_NOT_LEAK_42";
    gw1.enqueueMailboxCommand({
      accountId: "acc-1",
      agentId: "ag-1",
      clientCommandId: "cmd-1",
      submittedEventLogId: null,
      command: {
        kind: "turn.submit",
        conversationId: "cv-1",
        runId: "r-1",
        userItemId: "u-1",
        assistantItemId: "a-1",
        promptText: secretPrompt,
        nowMs: 10_000,
      },
    });

    // 1. 原始 SQLite 行绝不包含明文正文，但路由列保持明文
    const rawRow = db
      .prepare("SELECT command_json, command_kind, conversation_id, target_run_id FROM mailbox_commands WHERE client_command_id = 'cmd-1'")
      .get() as { command_json: string; command_kind: string; conversation_id: string; target_run_id: string };
    assert.equal(rawRow.command_kind, "turn.submit");
    assert.equal(rawRow.conversation_id, "cv-1");
    assert.equal(rawRow.target_run_id, "r-1");
    assert.equal(rawRow.command_json.includes(secretPrompt), false, "数据库落盘不得含明文正文");
    const env = JSON.parse(rawRow.command_json) as { v: number; alg: string; keyId: string; wrappedDek: string };
    assert.equal(env.v, 1);
    assert.equal(env.alg, "AES-256-GCM");
    assert.equal(env.keyId, "k1");
    assert.ok(env.wrappedDek.length > 20);

    // 2. KEK 轮换至 k2（保留 k1）：可解密 k1 旧行，同时新写入使用 k2
    const cipherV2 = new EnvelopeMailboxCipher(
      new AesGcmKekProvider({ activeKeyId: "k2", keys: { k1, k2 } }),
    );
    const gw2 = new StatelessAgentGateway(db, { now: () => 11_000, mailboxCipher: cipherV2 });
    const listedBefore = gw2.listMailboxEntries("acc-1", "ag-1");
    assert.equal(listedBefore.length, 1);
    assert.equal(listedBefore[0]!.command.kind, "turn.submit");
    assert.equal((listedBefore[0]!.command as { promptText: string }).promptText, secretPrompt);

    gw2.enqueueMailboxCommand({
      accountId: "acc-1",
      agentId: "ag-2",
      clientCommandId: "cmd-2",
      submittedEventLogId: null,
      command: {
        kind: "turn.submit",
        conversationId: "cv-2",
        runId: "r-2",
        userItemId: "u-2",
        assistantItemId: "a-2",
        promptText: "SECOND_KEY_SECRET",
        nowMs: 11_000,
      },
    });
    const rawRow2 = db
      .prepare("SELECT command_json FROM mailbox_commands WHERE client_command_id = 'cmd-2'")
      .get() as { command_json: string };
    assert.equal((JSON.parse(rawRow2.command_json) as { keyId: string }).keyId, "k2");

    // 3. AAD 调包攻击：把 ag-2/cmd-2 的合法密文替换到 ag-1/cmd-1 行上，解密必拒
    db.prepare("UPDATE mailbox_commands SET command_json = ? WHERE client_command_id = 'cmd-1'").run(
      rawRow2.command_json,
    );
    assert.throws(
      () => gw2.listMailboxEntries("acc-1", "ag-1"),
      { code: "MAILBOX_DECRYPT_FAILED" },
      "跨 Agent / 跨指令密文调包必须因 AAD 校验失败被拒",
    );

    // 4. 密文篡改攻击：篡改 ciphertext 字符，认证标签必拒
    const tamperedEnv = JSON.parse(rawRow2.command_json) as Record<string, unknown>;
    const ctBuf = Buffer.from(String(tamperedEnv["ciphertext"]), "base64");
    ctBuf[0] = (ctBuf[0]! ^ 0xff) & 0xff;
    tamperedEnv["ciphertext"] = ctBuf.toString("base64");
    db.prepare("UPDATE mailbox_commands SET command_json = ? WHERE client_command_id = 'cmd-2'").run(
      JSON.stringify(tamperedEnv),
    );
    assert.throws(
      () => gw2.listMailboxEntries("acc-1", "ag-2"),
      { code: "MAILBOX_DECRYPT_FAILED" },
      "密文单字节篡改必须触发 AES-256-GCM 鉴权失败",
    );
  } finally {
    db.close();
  }
});

test("§6.5 端到端闭环：实时网关启用信箱加密，离线提交落盘密文、上线领单执行后物理清除 command_json", async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-enc-e2e-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));

  const keyFile = path.join(dir, "mailbox-keys.json");
  fs.writeFileSync(
    keyFile,
    JSON.stringify({
      activeKeyId: "prod-k1",
      keys: { "prod-k1": makeKey().toString("base64") },
    }),
    { mode: 0o600 },
  );
  const cipher = loadMailboxCipherFromFile(keyFile);

  const idp = await createTestIdentityProvider();
  const gwDbPath = path.join(dir, "gateway.sqlite");
  const gw = await startLiveGatewayServer({
    dbPath: gwDbPath,
    clientAuthenticator: makeJwtClientAuthenticator(idp),
    mailboxCipher: cipher,
  });
  t.after(async () => gw.close());

  const accountId = "acc-enc";
  const agentId = "ag-enc";
  registerTestAgent(gw.kernel, { agentId, accountId });

  const clientDir = path.join(dir, "client");
  fs.mkdirSync(clientDir, { recursive: true });
  const sdk = createAmgMobileWebSdk({
    gatewayHttpBaseUrl: gw.httpBaseUrl,
    gatewayWsBaseUrl: gw.wsBaseUrl,
    accessToken: () => idp.issue(accountId),
    accountId,
    deviceId: "dev-enc",
    dbDir: clientDir,
  });
  t.after(async () => sdk.close());
  await sdk.connect();

  // 宿主机离线时提交两条指令
  const secretText = "SENSITIVE_OFFLINE_COMMAND_999";
  await sdk.submitMailboxCommand({
    agentId,
    clientCommandId: "c-create",
    command: { kind: "conversation.create", conversationId: "cv-enc", title: "secret", nowMs: Date.now() },
  });
  await sdk.submitMailboxCommand({
    agentId,
    clientCommandId: "c-turn",
    command: {
      kind: "turn.submit",
      conversationId: "cv-enc",
      runId: "r-enc",
      userItemId: "u-enc",
      assistantItemId: "a-enc",
      promptText: secretText,
      nowMs: Date.now(),
    },
  });

  // 校验磁盘数据库内容不含明文
  const rawDb = gw.kernel.controlDb;
  const beforeRow = rawDb
    .prepare("SELECT command_json FROM mailbox_commands WHERE client_command_id = 'c-turn'")
    .get() as { command_json: string };
  assert.equal(beforeRow.command_json.includes(secretText), false);

  // 宿主机上线：网关解密派发，宿主机执行并回报终态，随后网关清空 command_json
  let seenPrompt = "";
  const host = await startEnrolledHost(gw, {
    agentId,
    accountId,
    dbPath: path.join(dir, "host.sqlite"),
    workspaceDir: path.join(dir, "ws"),
    customProvider: {
      startTurn: ({ prompt, runId, runAttemptId }) => {
        seenPrompt = prompt;
        host.kernel.reportFromProviderIfRunCurrent({
          reportId: "rep-1",
          conversationId: "cv-enc",
          runId,
          runAttemptId,
          mutation: { kind: "turn_finished", outcome: "completed", textPreview: "ok" },
          nowMs: Date.now(),
        });
      },
      interruptTurn: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      applyDecision: () => {},
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });
  t.after(async () => host.close());

  await waitForCondition("host decrypted and started turn", () => seenPrompt === secretText, Boolean);
  await waitForCondition(
    "command_json scrubbed after commit",
    () =>
      (
        rawDb
          .prepare("SELECT command_json, status FROM mailbox_commands WHERE client_command_id = 'c-turn'")
          .get() as { command_json: string | null; status: string }
      ),
    (r) => r.status === "committed" && r.command_json === null,
  );
});
