/**
 * 服务启动入口。
 * 环境变量：
 *   HOST=127.0.0.1  PORT=8080
 *   DATA_DIR=./data              （SQLite 文件目录，文件名 rules.db）
 *   RETENTION=8                  维护时保留的最近增量条数
 *   BASELINE_PAGE_SIZE=10        基线默认每页条数（open 时可按轮次覆盖）
 */
import { startServer } from './server';

const opts = {
  host: process.env.HOST ?? '127.0.0.1',
  port: Number(process.env.PORT ?? 8080),
  dbPath: `${process.env.DATA_DIR ?? './data'}/rules.db`,
  retention: Number(process.env.RETENTION ?? 8),
  baselinePageSize: Number(process.env.BASELINE_PAGE_SIZE ?? 10),
};

if (!Number.isInteger(opts.port) || opts.port < 0 || opts.port > 65535) {
  console.error(`非法端口: ${process.env.PORT}`);
  process.exit(2);
}
if (!Number.isInteger(opts.retention) || opts.retention < 1) {
  console.error(`非法留存条数: ${process.env.RETENTION}`);
  process.exit(2);
}
if (!Number.isInteger(opts.baselinePageSize) || opts.baselinePageSize < 1) {
  console.error(`非法每页条数: ${process.env.BASELINE_PAGE_SIZE}`);
  process.exit(2);
}

const server = startServer(opts);
setTimeout(() => {
  const addr = server.address();
  console.log(
    `规则同步服务已启动: http://${addr.address}:${addr.port}  数据文件: ${opts.dbPath}  留存: ${opts.retention}  默认每页: ${opts.baselinePageSize}`,
  );
}, 0);
