const { execFileSync, spawn } = require('child_process');
const fs = require('fs');
const path = require('path');
const http = require('http');
const https = require('https');
const crypto = require('crypto');

const BASE_DIR = process.cwd();
const DEFAULT_RESIN_URL = 'https://img.1024.loc.cc/resin';
const RESIN_FILE = path.join(BASE_DIR, 'resin');
const DATA_DIRS = ['data/state', 'data/cache', 'data/log'];

const PORT = String(process.env.PORT || process.env.SERVER_PORT || '2260');
const INSTANCE_ID = (process.env.INSTANCE_NAME || 'default').replace(/[^a-zA-Z0-9_-]/g, '_');

const RESIN_ADMIN_TOKEN = process.env.RESIN_ADMIN_TOKEN;
const RESIN_PROXY_TOKEN = process.env.RESIN_PROXY_TOKEN;

if (!RESIN_ADMIN_TOKEN || !RESIN_PROXY_TOKEN) {
    console.error('>>> [启动中止] 请在环境变量中配置 RESIN_ADMIN_TOKEN 和 RESIN_PROXY_TOKEN');
    process.exit(1);
}

const rawBackupInterval = Number(process.env.BACKUP_INTERVAL_HOURS);
const R2_CONFIG = {
    enabled:
        process.env.R2_ENABLED !== 'false' &&
        Boolean(
            process.env.R2_ACCOUNT_ID &&
            process.env.R2_ACCESS_KEY_ID &&
            process.env.R2_SECRET_ACCESS_KEY
        ),
    accountId: process.env.R2_ACCOUNT_ID || '',
    accessKeyId: process.env.R2_ACCESS_KEY_ID || '',
    secretAccessKey: process.env.R2_SECRET_ACCESS_KEY || '',
    bucketName: process.env.R2_BUCKET_NAME || 'resin',
    backupIntervalHours: rawBackupInterval > 0 ? rawBackupInterval : 24,
    keepHistory: process.env.R2_KEEP_HISTORY === 'true',
    backupTarget: (process.env.BACKUP_TARGET || 'data').trim().replace(/^\/+|\/+$/g, '') || 'data'
};

const LATEST_KEY = `backups/${INSTANCE_ID}/resin-data-latest.tar.gz`;
const EMPTY_PAYLOAD_HASH = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';

DATA_DIRS.forEach(d => fs.mkdirSync(path.join(BASE_DIR, d), { recursive: true }));

let child = null;
let backupInitTimer = null;
let backupTimer = null;
let backupAllowed = false;
let isBackingUp = false;
let currentBackupPromise = null;
let isShuttingDown = false;

function safeUnlink(filePath) {
    try {
        if (fs.existsSync(filePath)) fs.unlinkSync(filePath);
    } catch {}
}

function hasAnyFile(dirPath) {
    if (!fs.existsSync(dirPath)) return false;
    const entries = fs.readdirSync(dirPath, { withFileTypes: true });
    for (const entry of entries) {
        const fullPath = path.join(dirPath, entry.name);
        if (entry.isFile()) return true;
        if (entry.isDirectory() && hasAnyFile(fullPath)) return true;
    }
    return false;
}

function hmac(key, string) {
    return crypto.createHmac('sha256', key).update(string, 'utf8').digest();
}

function sha256(data) {
    return crypto.createHash('sha256').update(data).digest('hex');
}

function signR2Request(method, objectKey, payloadHash) {
    const host = `${R2_CONFIG.accountId}.r2.cloudflarestorage.com`;
    const region = 'auto';
    const service = 's3';
    const now = new Date();
    const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
    const dateStamp = amzDate.slice(0, 8);

    const canonicalUri = `/${R2_CONFIG.bucketName}/${objectKey}`;
    const canonicalHeaders =
        `host:${host}\n` +
        `x-amz-content-sha256:${payloadHash}\n` +
        `x-amz-date:${amzDate}\n`;
    const signedHeaders = 'host;x-amz-content-sha256;x-amz-date';

    const canonicalRequest = [
        method,
        canonicalUri,
        '',
        canonicalHeaders,
        signedHeaders,
        payloadHash
    ].join('\n');

    const algorithm = 'AWS4-HMAC-SHA256';
    const credentialScope = `${dateStamp}/${region}/${service}/aws4_request`;
    const stringToSign = [
        algorithm,
        amzDate,
        credentialScope,
        sha256(canonicalRequest)
    ].join('\n');

    const kDate = hmac('AWS4' + R2_CONFIG.secretAccessKey, dateStamp);
    const kRegion = hmac(kDate, region);
    const kService = hmac(kRegion, service);
    const kSigning = hmac(kService, 'aws4_request');
    const signature = crypto.createHmac('sha256', kSigning).update(stringToSign, 'utf8').digest('hex');

    const authorization = `${algorithm} Credential=${R2_CONFIG.accessKeyId}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;

    return {
        host,
        canonicalUri,
        headers: {
            Host: host,
            'x-amz-content-sha256': payloadHash,
            'x-amz-date': amzDate,
            Authorization: authorization
        }
    };
}

function uploadFileStreamToR2(filePath, objectKey) {
    return new Promise((resolve, reject) => {
        let fileSize = 0;
        try {
            fileSize = fs.statSync(filePath).size;
        } catch (e) {
            return reject(e);
        }

        const { host, canonicalUri, headers } = signR2Request('PUT', objectKey, 'UNSIGNED-PAYLOAD');
        const req = https.request({
            hostname: host,
            port: 443,
            path: canonicalUri,
            method: 'PUT',
            headers: {
                ...headers,
                'Content-Length': fileSize,
                'Content-Type': 'application/gzip'
            }
        }, (res) => {
            let body = '';
            res.on('data', chunk => (body += chunk));
            res.on('end', () => {
                if (res.statusCode >= 200 && res.statusCode < 300) resolve();
                else reject(new Error(`HTTP ${res.statusCode}: ${body}`));
            });
        });

        req.setTimeout(120000, () => req.destroy(new Error('R2 上传超时')));
        req.on('error', reject);

        const fileStream = fs.createReadStream(filePath);
        fileStream.on('error', (err) => {
            req.destroy(err);
            reject(err);
        });
        fileStream.pipe(req);
    });
}

function downloadFromR2(objectKey, destPath) {
    return new Promise((resolve, reject) => {
        const { host, canonicalUri, headers } = signR2Request('GET', objectKey, EMPTY_PAYLOAD_HASH);
        const req = https.request({
            hostname: host,
            port: 443,
            path: canonicalUri,
            method: 'GET',
            headers
        }, (res) => {
            if (res.statusCode === 404) {
                res.resume();
                return resolve('not_found');
            }
            if (res.statusCode < 200 || res.statusCode >= 300) {
                let body = '';
                res.on('data', chunk => (body += chunk));
                res.on('end', () => reject(new Error(`HTTP ${res.statusCode}: ${body}`)));
                return;
            }
            const file = fs.createWriteStream(destPath);
            file.on('error', (err) => {
                res.destroy();
                safeUnlink(destPath);
                reject(err);
            });
            file.on('finish', () => file.close(() => resolve('downloaded')));
            res.on('error', (err) => {
                file.destroy();
                safeUnlink(destPath);
                reject(err);
            });
            res.pipe(file);
        });

        req.setTimeout(60000, () => req.destroy(new Error('R2 下载超时')));
        req.on('error', reject);
        req.end();
    });
}

async function restoreFromR2IfNeeded() {
    if (!R2_CONFIG.enabled) {
        console.log('>>> [R2] 未启用或缺少 R2 环境变量，跳过恢复与备份');
        return;
    }

    const targetDir = path.join(BASE_DIR, R2_CONFIG.backupTarget);
    const forceRestore = process.env.FORCE_R2_RESTORE === 'true';

    if (!forceRestore && hasAnyFile(targetDir)) {
        console.log(`>>> [R2] 本地 ${R2_CONFIG.backupTarget} 已有数据，跳过自动恢复`);
        backupAllowed = true;
        return;
    }

    const tempTar = path.join(BASE_DIR, `.restore-temp-${INSTANCE_ID}.tar.gz`);
    console.log(`>>> [R2恢复] 正在检查云端备份: ${LATEST_KEY}`);
    try {
        const status = await downloadFromR2(LATEST_KEY, tempTar);
        if (status === 'not_found') {
            console.log('>>> [R2恢复] 云端暂无历史备份（首次运行），允许后续备份');
            backupAllowed = true;
            return;
        }
        console.log('>>> [R2恢复] 下载完成，正在解压...');
        execFileSync('tar', ['-xzf', tempTar, '-C', BASE_DIR], { stdio: 'inherit' });
        DATA_DIRS.forEach(d => fs.mkdirSync(path.join(BASE_DIR, d), { recursive: true }));
        backupAllowed = true;
        console.log('>>> [R2恢复] 恢复成功！');
    } catch (err) {
        console.error('>>> [R2恢复失败] 已禁用本次运行的自动备份以防覆盖云端:', err.message);
        backupAllowed = false;
    } finally {
        safeUnlink(tempTar);
    }
}

async function runBackup(reason = '定时') {
    if (!R2_CONFIG.enabled || !backupAllowed) return;
    if (isBackingUp) {
        console.log(`>>> [R2备份] 已有任务进行中，等待完成 (${reason})`);
        return currentBackupPromise;
    }

    const targetDir = path.join(BASE_DIR, R2_CONFIG.backupTarget);
    if (!hasAnyFile(targetDir)) {
        console.log(`>>> [R2备份] ${R2_CONFIG.backupTarget} 为空，跳过上传以免覆盖云端`);
        return;
    }

    isBackingUp = true;
    const timestamp = new Date().toISOString().slice(0, 16).replace(/[:T]/g, '-');
    const localTarPath = path.join(BASE_DIR, `.backup-temp-${INSTANCE_ID}.tar.gz`);

    currentBackupPromise = (async () => {
        try {
            console.log(`\n>>> [R2备份 | ${reason} | 实例: ${INSTANCE_ID}] 正在打包 ${R2_CONFIG.backupTarget}...`);
            try {
                execFileSync('tar', ['-czf', localTarPath, R2_CONFIG.backupTarget], { cwd: BASE_DIR });
            } catch (e) {
                if (e.status !== 1 || !fs.existsSync(localTarPath) || fs.statSync(localTarPath).size === 0) {
                    throw e;
                }
            }

            const sizeMB = (fs.statSync(localTarPath).size / 1024 / 1024).toFixed(2);
            console.log(`>>> [R2备份] 打包完成 (${sizeMB} MB)，正在上传 latest...`);
            await uploadFileStreamToR2(localTarPath, LATEST_KEY);
            console.log(`>>> [R2备份] latest 已更新: ${LATEST_KEY}`);

            if (R2_CONFIG.keepHistory) {
                const historyKey = `backups/${INSTANCE_ID}/resin-data-${timestamp}.tar.gz`;
                await uploadFileStreamToR2(localTarPath, historyKey);
                console.log(`>>> [R2备份] 历史归档已保存: ${historyKey}`);
            }
        } catch (err) {
            console.error('>>> [R2备份失败]:', err.message);
        } finally {
            safeUnlink(localTarPath);
            isBackingUp = false;
            currentBackupPromise = null;
        }
    })();

    return currentBackupPromise;
}

function startBackupScheduler() {
    if (!R2_CONFIG.enabled) return;
    const intervalMs = R2_CONFIG.backupIntervalHours * 60 * 60 * 1000;
    console.log(`>>> [R2备份] 路径: R2://${R2_CONFIG.bucketName}/${LATEST_KEY}`);
    console.log(`>>> [R2备份] 每 ${R2_CONFIG.backupIntervalHours} 小时备份一次，且退出前自动保存`);

    backupInitTimer = setTimeout(() => {
        runBackup('启动后首次');
        backupTimer = setInterval(() => runBackup('定时'), intervalMs);
    }, 60 * 1000);
}

function inspectDownloadedFile(filePath) {
    const fd = fs.openSync(filePath, 'r');
    const buf = Buffer.alloc(120);
    let bytesRead = 0;
    try {
        bytesRead = fs.readSync(fd, buf, 0, buf.length, 0);
    } finally {
        fs.closeSync(fd);
    }
    const slice = buf.subarray(0, bytesRead);
    const isElf = slice.length >= 4 &&
        slice[0] === 0x7f && slice[1] === 0x45 && slice[2] === 0x4c && slice[3] === 0x46;
    const isGzip = slice.length >= 2 && slice[0] === 0x1f && slice[1] === 0x8b;
    return {
        isElf,
        isGzip,
        preview: slice.toString('utf8').replace(/\s+/g, ' ').trim()
    };
}

function downloadFile(targetUrl, dest, redirectCount = 0) {
    return new Promise((resolve, reject) => {
        if (redirectCount > 5) return reject(new Error('重定向次数过多'));
        let parsed;
        try {
            parsed = new URL(targetUrl);
        } catch (err) {
            return reject(new Error(`无效的下载地址: ${targetUrl}`));
        }
        const client = parsed.protocol === 'http:' ? http : https;
        let settled = false;
        const done = (err) => {
            if (settled) return;
            settled = true;
            if (err) {
                safeUnlink(dest);
                reject(err);
            } else {
                resolve();
            }
        };

        const req = client.get(parsed, { headers: { 'User-Agent': 'Mozilla/5.0' } }, (res) => {
            if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
                res.resume();
                const nextUrl = new URL(res.headers.location, parsed).toString();
                settled = true;
                return resolve(downloadFile(nextUrl, dest, redirectCount + 1));
            }
            if (res.statusCode !== 200) {
                res.resume();
                return done(new Error(`下载失败，HTTP ${res.statusCode}`));
            }
            const file = fs.createWriteStream(dest);
            res.on('error', (err) => {
                file.destroy();
                done(err);
            });
            file.on('error', (err) => {
                res.destroy();
                done(err);
            });
            file.on('finish', () => file.close(() => done(null)));
            res.pipe(file);
        });

        req.setTimeout(120000, () => req.destroy(new Error('下载超时')));
        req.on('error', done);
    });
}

async function ensureResinBinary() {
    if (fs.existsSync(RESIN_FILE) && process.env.FORCE_RESIN_DOWNLOAD !== 'true') {
        const info = inspectDownloadedFile(RESIN_FILE);
        if (!info.isElf) {
            throw new Error(`本地 resin 不是有效的 Linux ELF 文件。开头内容: ${info.preview}`);
        }
        fs.chmodSync(RESIN_FILE, 0o755);
        return;
    }

    const customUrl = process.env.RESIN_DOWNLOAD_URL || DEFAULT_RESIN_URL;
    const tempFile = path.join(BASE_DIR, '.resin-download.tmp');
    console.log(`>>> 正在下载自定义 resin: ${customUrl}`);
    try {
        await downloadFile(customUrl, tempFile);
        const info = inspectDownloadedFile(tempFile);
        if (info.isGzip) {
            throw new Error('下载到的是 gzip 压缩包而非可执行文件，需要先解压');
        }
        if (!info.isElf) {
            throw new Error(`下载到的不是 Linux ELF 文件（可能是拦截页或错误页）。开头内容: ${info.preview}`);
        }
        fs.renameSync(tempFile, RESIN_FILE);
        fs.chmodSync(RESIN_FILE, 0o755);
        console.log('>>> 自定义 resin 下载并校验完成！');
    } catch (err) {
        safeUnlink(tempFile);
        throw err;
    }
}

async function gracefulShutdown(signal) {
    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log(`\n>>> 收到 ${signal}，正在安全关闭...`);

    if (backupInitTimer) clearTimeout(backupInitTimer);
    if (backupTimer) clearInterval(backupTimer);

    if (child && child.exitCode === null && child.signalCode === null) {
        await new Promise((resolve) => {
            const forceTimer = setTimeout(() => {
                try { child.kill('SIGKILL'); } catch {}
                resolve();
            }, 5000);
            child.once('exit', () => {
                clearTimeout(forceTimer);
                resolve();
            });
            try { child.kill('SIGTERM'); } catch { resolve(); }
        });
    }

    if (currentBackupPromise) await currentBackupPromise;
    else await runBackup('退出前保存');

    process.exit(0);
}

process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));

async function main() {
    await ensureResinBinary();
    await restoreFromR2IfNeeded();

    console.log('\n======================================');
    console.log('>>> 正在启动 Resin...');
    console.log(`>>> 监听地址: 0.0.0.0:${PORT}`);
    console.log(`>>> 实例标识: ${INSTANCE_ID}`);
    console.log(`>>> R2 自动备份: ${R2_CONFIG.enabled ? '开启' : '关闭'}`);
    console.log('======================================\n');

    child = spawn(RESIN_FILE, [], {
        cwd: BASE_DIR,
        stdio: 'inherit',
        env: {
            ...process.env,
            RESIN_ADMIN_TOKEN,
            RESIN_PROXY_TOKEN,
            RESIN_LISTEN_ADDRESS: '0.0.0.0',
            RESIN_PORT: PORT,
            RESIN_STATE_DIR: './data/state',
            RESIN_CACHE_DIR: './data/cache',
            RESIN_LOG_DIR: './data/log'
        }
    });

    startBackupScheduler();

    child.on('exit', (code, signal) => {
        if (isShuttingDown) return;
        console.log(`\n>>> Resin 已退出，退出码: ${code}，信号: ${signal}`);
        process.exit(code ?? 1);
    });
}

main().catch((err) => {
    console.error('>>> 启动失败:', err);
    process.exit(1);
});
