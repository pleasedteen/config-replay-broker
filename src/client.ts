/**
 * 命令行客户端（管理进程 / 订阅者都用它）。
 * 用法：
 *   client publish  <key> <file>        发布/覆盖规则，正文取自文件
 *   client delete   <key>               删除规则
 *   client open     <roundId> [pageSize]
 *   client status   <roundId>
 *   client close    <roundId>
 *   client pull-baseline <roundId>      打印该页（正文 base64）
 *   client ack-baseline  <roundId> <page>
 *   client pull-delta    <roundId>      打印下一条变更（正文 base64）
 *   client ack-delta     <roundId> <seq>
 *   client maintain [retention]
 *   client health
 * 环境变量 BASE_URL 默认 http://127.0.0.1:8080
 */
import { readFile } from 'node:fs/promises';

const BASE = process.env.BASE_URL ?? 'http://127.0.0.1:8080';

async function call(
  method: string,
  path: string,
  body?: Buffer | string,
  contentType = 'application/octet-stream',
): Promise<any> {
  const res = await fetch(`${BASE}${path}`, {
    method,
    headers: body !== undefined ? { 'content-type': contentType } : undefined,
    body: body as any,
  });
  const text = await res.text();
  let json: any;
  try {
    json = text ? JSON.parse(text) : {};
  } catch {
    json = { raw: text };
  }
  if (!res.ok) {
    const err = new Error(
      `HTTP ${res.status} ${json.error ?? ''}: ${json.message ?? text}`,
    ) as Error & { status?: number; code?: string };
    err.status = res.status;
    err.code = json.error;
    throw err;
  }
  return json;
}

async function main(): Promise<void> {
  const [cmd, ...args] = process.argv.slice(2);
  switch (cmd) {
    case 'publish': {
      const [key, file] = args;
      const body = await readFile(file);
      console.log(JSON.stringify(await call('POST', `/rules?key=${encodeURIComponent(key)}`, body)));
      return;
    }
    case 'delete':
      console.log(JSON.stringify(await call('DELETE', `/rules?key=${encodeURIComponent(args[0])}`)));
      return;
    case 'open': {
      const qs = args[1] ? `?pageSize=${encodeURIComponent(args[1])}` : '';
      console.log(
        JSON.stringify(await call('POST', `/rounds/${encodeURIComponent(args[0])}/open${qs}`)),
      );
      return;
    }
    case 'status':
      console.log(JSON.stringify(await call('GET', `/rounds/${encodeURIComponent(args[0])}`)));
      return;
    case 'close':
      console.log(JSON.stringify(await call('DELETE', `/rounds/${encodeURIComponent(args[0])}`)));
      return;
    case 'pull-baseline':
      console.log(JSON.stringify(await call('POST', `/rounds/${encodeURIComponent(args[0])}/baseline/pull`)));
      return;
    case 'ack-baseline':
      console.log(
        JSON.stringify(
          await call(
            'POST',
            `/rounds/${encodeURIComponent(args[0])}/baseline/ack`,
            JSON.stringify({ page: Number(args[1]) }),
            'application/json',
          ),
        ),
      );
      return;
    case 'pull-delta':
      console.log(JSON.stringify(await call('POST', `/rounds/${encodeURIComponent(args[0])}/delta/pull`)));
      return;
    case 'ack-delta':
      console.log(
        JSON.stringify(
          await call(
            'POST',
            `/rounds/${encodeURIComponent(args[0])}/delta/ack`,
            JSON.stringify({ seq: Number(args[1]) }),
            'application/json',
          ),
        ),
      );
      return;
    case 'maintain': {
      const payload = args[0] ? JSON.stringify({ retention: Number(args[0]) }) : '';
      console.log(
        JSON.stringify(
          await call('POST', '/maintain', payload || undefined, 'application/json'),
        ),
      );
      return;
    }
    case 'health':
      console.log(JSON.stringify(await call('GET', '/health')));
      return;
    default:
      console.error('未知命令或缺少参数，见文件头注释。');
      process.exit(2);
  }
}

main().catch((err) => {
  console.error(err.message);
  process.exit(1);
});
