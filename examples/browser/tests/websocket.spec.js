import { test, expect } from '@playwright/test';
import { spawn } from 'node:child_process';
import { readFileSync, existsSync } from 'node:fs';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, '..', '..', '..');
const stompUmdPath = path.resolve(__dirname, '../node_modules/@stomp/stompjs/bundles/stomp.umd.js');
const stompUmd = readFileSync(stompUmdPath, 'utf8');
const indexHtml = readFileSync(path.resolve(__dirname, '../index.html'), 'utf8');

function kyuBinary() {
  for (const profile of ['release', 'debug']) {
    const p = path.join(repoRoot, 'target', profile, 'kyu-server');
    if (existsSync(p)) return p;
  }
  throw new Error('kyu-server binary not found; run `cargo build --bin kyu-server` first');
}

async function startKyu(env = {}) {
  const proc = spawn(kyuBinary(), ['127.0.0.1:0'], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const addr = await new Promise((resolve, reject) => {
    let buf = '';
    const timer = setTimeout(() => reject(new Error(`kyu-server startup timeout: ${buf}`)), 5000);
    proc.stderr.on('data', (chunk) => {
      buf += chunk.toString();
      const m = buf.match(/kyu listening on (\S+)/);
      if (m) {
        clearTimeout(timer);
        resolve(m[1]);
      }
    });
    proc.once('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`kyu-server exited (${code}): ${buf}`));
    });
  });
  return {
    addr,
    wsUrl: `ws://${addr}/stomp`,
    async stop() {
      if (proc.exitCode === null) {
        proc.kill('SIGTERM');
        await new Promise((r) => proc.once('exit', r));
      }
    },
  };
}

/** Serves examples/browser/index.html and local @stomp/stompjs offline. */
async function startStaticServer() {
  const server = createServer((req, res) => {
    if (req.url === '/stomp.mjs') {
      res.writeHead(200, { 'content-type': 'application/javascript' });
      res.end(`${stompUmd}\nexport const { Client } = globalThis.StompJs;`);
      return;
    }
    res.writeHead(200, { 'content-type': 'text/html' });
    res.end(indexHtml.replace('https://esm.sh/@stomp/stompjs@7', '/stomp.mjs'));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const { port } = server.address();
  return {
    url: `http://127.0.0.1:${port}/`,
    stop: () => new Promise((r) => server.close(r)),
  };
}

let broker;
let httpServer;

test.beforeAll(async () => {
  broker = await startKyu({ KYU_HEARTBEAT: '50,50' });
  httpServer = await startStaticServer();
});

test.afterAll(async () => {
  await httpServer?.stop();
  await broker?.stop();
});

test('browser example UI connects, publishes, receives, and disconnects', async ({ page }) => {
  await page.goto(httpServer.url);
  await page.fill('#url', broker.wsUrl);
  await page.fill('#dest', '/topic/ui-test');
  await page.click('#connect');

  await expect(page.locator('#log')).toContainText('connected to kyu/');
  await expect(page.locator('#send')).toBeEnabled();

  await page.fill('#body', 'hello from chromium');
  await page.click('#send');

  await expect(page.locator('#log')).toContainText('<- [/topic/ui-test] hello from chromium');

  await page.click('#connect');
  await expect(page.locator('#log')).toContainText('closed');
});

test('two browser pages receive topic broadcast fanout', async ({ context }) => {
  const page1 = await context.newPage();
  const page2 = await context.newPage();

  for (const p of [page1, page2]) {
    await p.goto(httpServer.url);
    await p.fill('#url', broker.wsUrl);
    await p.fill('#dest', '/topic/fanout-browser');
    await p.click('#connect');
    await expect(p.locator('#log')).toContainText('connected to kyu/');
  }

  await page1.fill('#body', 'broadcast-msg');
  await page1.click('#send');

  await expect(page1.locator('#log')).toContainText('<- [/topic/fanout-browser] broadcast-msg');
  await expect(page2.locator('#log')).toContainText('<- [/topic/fanout-browser] broadcast-msg');

  await page1.close();
  await page2.close();
});

test('queue client-individual ack and receipts work in browser', async ({ page }) => {
  await page.goto(httpServer.url);
  const result = await page.evaluate(async (wsUrl) => {
    const { Client } = await import('/stomp.mjs');
    return await new Promise((resolve, reject) => {
      const client = new Client({
        brokerURL: wsUrl,
        connectHeaders: { host: 'localhost' },
        reconnectDelay: 0,
        onStompError: (f) => reject(new Error(f.headers.message)),
        onWebSocketError: () => reject(new Error('ws error')),
        onConnect: () => {
          let receiptConfirmed = false;
          let receivedBody = null;
          const finish = () => {
            if (receiptConfirmed && receivedBody !== null) {
              client.deactivate().finally(() => resolve({ receiptConfirmed, receivedBody }));
            }
          };
          client.subscribe(
            '/queue/browser-ack',
            (msg) => {
              receivedBody = msg.body;
              msg.ack();
              finish();
            },
            { ack: 'client-individual' },
          );
          client.watchForReceipt('r-1', () => {
            receiptConfirmed = true;
            finish();
          });
          client.publish({
            destination: '/queue/browser-ack',
            body: 'ack-me',
            headers: { receipt: 'r-1' },
          });
        },
      });
      client.activate();
    });
  }, broker.wsUrl);

  expect(result).toEqual({ receiptConfirmed: true, receivedBody: 'ack-me' });
});

test('binary payload with nulls and non-UTF-8 bytes round-trips in browser', async ({ page }) => {
  await page.goto(httpServer.url);
  const bytes = await page.evaluate(async (wsUrl) => {
    const { Client } = await import('/stomp.mjs');
    return await new Promise((resolve, reject) => {
      const payload = new Uint8Array([0x00, 0xff, 0xfe, 0x01, 0x00, 0x80, 0x42]);
      const client = new Client({
        brokerURL: wsUrl,
        connectHeaders: { host: 'localhost' },
        reconnectDelay: 0,
        onStompError: (f) => reject(new Error(f.headers.message)),
        onConnect: () => {
          client.subscribe('/queue/browser-bin', (msg) => {
            const got = Array.from(msg.binaryBody);
            client.deactivate().finally(() => resolve(got));
          });
          client.publish({
            destination: '/queue/browser-bin',
            binaryBody: payload,
            headers: { 'content-type': 'application/octet-stream' },
          });
        },
      });
      client.activate();
    });
  }, broker.wsUrl);

  expect(bytes).toEqual([0x00, 0xff, 0xfe, 0x01, 0x00, 0x80, 0x42]);
});

test('heart-beats keep browser WebSocket connection alive', async ({ page }) => {
  await page.goto(httpServer.url);
  const body = await page.evaluate(async (wsUrl) => {
    const { Client } = await import('/stomp.mjs');
    return await new Promise((resolve, reject) => {
      const client = new Client({
        brokerURL: wsUrl,
        connectHeaders: { host: 'localhost' },
        heartbeatIncoming: 50,
        heartbeatOutgoing: 50,
        reconnectDelay: 0,
        onStompError: (f) => reject(new Error(f.headers.message)),
        onConnect: () => {
          client.subscribe('/queue/browser-hb', (msg) => {
            client.deactivate().finally(() => resolve(msg.body));
          });
          // Wait past read deadline (2 * 50ms + 20ms) before publishing.
          setTimeout(() => {
            client.publish({ destination: '/queue/browser-hb', body: 'still-alive' });
          }, 250);
        },
      });
      client.activate();
    });
  }, broker.wsUrl);

  expect(body).toBe('still-alive');
});

test('authentication failure surfaces as STOMP error in browser', async ({ page }) => {
  const authBroker = await startKyu({ KYU_LOGIN: 'alice', KYU_PASSCODE: 'secret' });
  try {
    await page.goto(httpServer.url);
    const errMsg = await page.evaluate(async (wsUrl) => {
      const { Client } = await import('/stomp.mjs');
      return await new Promise((resolve) => {
        const client = new Client({
          brokerURL: wsUrl,
          connectHeaders: { host: 'localhost', login: 'alice', passcode: 'wrong' },
          reconnectDelay: 0,
          onStompError: (frame) => {
            client.deactivate().finally(() => resolve(frame.headers.message));
          },
        });
        client.activate();
      });
    }, authBroker.wsUrl);

    expect(errMsg).toBe('authentication failed');
  } finally {
    await authBroker.stop();
  }
});
