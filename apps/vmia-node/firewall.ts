/**
 * 大脑能访问的网络（规范 §6.7 第 6 点，T192）：只有公网，以及明确允许的内部地址。
 *
 * 规则按系统用户匹配，所以对大脑的全部流量有效，包括 vmia 自己读写对象存储的连接。
 */
import { execFile } from "node:child_process";
import { isIP } from "node:net";
import { promisify } from "node:util";

const TABLE = "starlink_brains";

/** 本机、内网、链路本地（含云厂商元数据服务）、组播，以及能绕到 IPv4 的 IPv6 前缀。 */
const INTERNAL_V4 = [
  "0.0.0.0/8",
  "10.0.0.0/8",
  "100.64.0.0/10",
  "127.0.0.0/8",
  "169.254.0.0/16",
  "172.16.0.0/12",
  "192.0.0.0/24",
  "192.168.0.0/16",
  "198.18.0.0/15",
  "224.0.0.0/3",
];
const INTERNAL_V6 = [
  "::/128",
  "::/96",
  "::ffff:0:0/96",
  "::ffff:0:0:0/96",
  "64:ff9b::/96",
  "64:ff9b:1::/48",
  "100::/64",
  "2001:db8::/32",
  "2002::/16",
  "fc00::/7",
  "fe80::/10",
  "ff00::/8",
];

const MAX_LINUX_UID = 2_147_483_647;

export interface BrainFirewallOptions {
  readonly uidBase: number;
  readonly uidCount: number;
  /** 例外，形如 `10.0.0.5:443`、`[fd00::5]:443`：内网里的域名服务器、元数据服务、对象存储或网关。 */
  readonly allow: readonly string[];
}

export function brainFirewallRules({ uidBase, uidCount, allow }: BrainFirewallOptions): string {
  if (
    !Number.isSafeInteger(uidBase) ||
    uidBase < 1 ||
    !Number.isSafeInteger(uidCount) ||
    uidCount < 1 ||
    uidBase + uidCount - 1 > MAX_LINUX_UID
  ) {
    throw new Error(`Invalid uid range: uidBase=${String(uidBase)} uidCount=${String(uidCount)}`);
  }
  const exceptions = allow.map((endpoint) => {
    const at = /^(?:\[([^\]]+)\]|([^:]+)):(\d{1,5})$/.exec(endpoint);
    const address = at?.[1] ?? at?.[2] ?? "";
    const port = Number(at?.[3]);
    const family = isIP(address);
    if (
      !family ||
      (family === 6) !== (at?.[1] !== undefined) ||
      !Number.isInteger(port) ||
      port < 1 ||
      port > 65_535
    ) {
      throw new Error(`Expected ADDRESS:PORT (port 1-65535), got "${endpoint}"`);
    }
    const match = `${family === 4 ? "ip" : "ip6"} daddr ${address}`;
    return `    ${match} meta l4proto { tcp, udp } th dport ${port} accept`;
  });
  // 先声明再删除，表不存在时也成立；整段是一个事务，更新时没有空档。
  return [
    `table inet ${TABLE} {}`,
    `delete table inet ${TABLE}`,
    `table inet ${TABLE} {`,
    "  chain output {",
    "    type filter hook output priority filter; policy accept;",
    // 内核自己发的包（例如拒绝连接的 RST）没有用户号，所以只能挑出大脑的，不能写成放行其他用户的。
    `    meta skuid ${uidBase}-${uidBase + uidCount - 1} jump brains`,
    "  }",
    "  chain brains {",
    ...exceptions,
    // 本机的公网地址也经由 lo。
    '    oifname "lo" reject',
    `    ip daddr { ${INTERNAL_V4.join(", ")} } reject`,
    `    ip6 daddr { ${INTERNAL_V6.join(", ")} } reject`,
    "  }",
    "}",
    "",
  ].join("\n");
}

export async function applyBrainFirewall(opts: BrainFirewallOptions): Promise<void> {
  // 不经标准输入：Node.js 给子进程的是 socket，nft 只读普通文件和管道。
  await promisify(execFile)("nft", [brainFirewallRules(opts)]);
}
