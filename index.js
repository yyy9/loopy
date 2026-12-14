const http = require("http");
const net = require("net");
const { WebSocketServer, createWebSocketStream } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const UUID = (process.env.UUID || "d342d11e-d424-4583-b36e-524ab1f0afa4").toLowerCase();
const UUID_HEX = UUID.replace(/-/g, "");

const US_HOST = (process.env.US_HOST || "loopy-production-fe16bc89.up.railway.app").trim();
const ASIA_HOST = (process.env.ASIA_HOST || "faithful-happiness-production-52a0beca.up.railway.app").trim();
const ASIA_NAME = (process.env.ASIA_NAME || "新加坡机房").trim();

function buildSubBase64() {
  const links = [];
  if (US_HOST) {
    links.push(
      `vless://${UUID}@${US_HOST}:443?encryption=none&security=tls&sni=${US_HOST}&type=ws&host=${US_HOST}&path=%2Fws#${encodeURIComponent("美国加利福尼亚机房")}`
    );
  }
  if (ASIA_HOST) {
    links.push(
      `vless://${UUID}@${ASIA_HOST}:443?encryption=none&security=tls&sni=${ASIA_HOST}&type=ws&host=${ASIA_HOST}&path=%2Fws#${encodeURIComponent(ASIA_NAME)}`
    );
  }
  return Buffer.from(links.join("\n"), "utf8").toString("base64");
}

function buildClashYaml() {
  const nodes = [];
  const names = [];
  if (US_HOST) {
    names.push("美国加利福尼亚机房");
    nodes.push(`  - name: 美国加利福尼亚机房
    type: vless
    server: ${US_HOST}
    port: 443
    uuid: ${UUID}
    tls: true
    servername: ${US_HOST}
    network: ws
    ws-opts:
      path: /ws
      headers:
        Host: ${US_HOST}`);
  }
  if (ASIA_HOST) {
    names.push(ASIA_NAME);
    nodes.push(`  - name: ${ASIA_NAME}
    type: vless
    server: ${ASIA_HOST}
    port: 443
    uuid: ${UUID}
    tls: true
    servername: ${ASIA_HOST}
    network: ws
    ws-opts:
      path: /ws
      headers:
        Host: ${ASIA_HOST}`);
  }
  const groupProxies = names.map((n) => `      - ${n}`).join("\n");
  return `mixed-port: 7890
allow-lan: false
mode: rule
log-level: info
proxies:
${nodes.join("\n")}
proxy-groups:
  - name: 节点选择
    type: select
    proxies:
${groupProxies}
      - DIRECT
rules:
  - MATCH,节点选择
`;
}

const server = http.createServer((req, res) => {
  const reqUrl = new URL(req.url || "/", "http://localhost");
  const urlPath = reqUrl.pathname;

  if (urlPath === "/") {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("ok");
    return;
  }

  if (urlPath === "/sub") {
    const ua = String(req.headers["user-agent"] || "");
    const format = reqUrl.searchParams.get("format") || "";
    const isClash = format === "clash" || /clash|mihomo|flclash|stash|meta/i.test(ua);

    if (isClash) {
      res.writeHead(200, {
        "Content-Type": "text/yaml; charset=utf-8",
        "profile-update-interval": "24",
      });
      res.end(buildClashYaml());
      return;
    }

    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end(buildSubBase64());
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not Found");
});

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const urlPath = (req.url || "").split("?")[0];
  if (urlPath !== "/ws") {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (ws) => {
  ws.once("message", (msg) => {
    try {
      const buf = Buffer.isBuffer(msg) ? msg : Buffer.from(msg);
      if (buf.length < 24) return ws.close();

      const version = buf[0];
      const clientUuid = buf.subarray(1, 17).toString("hex");
      if (clientUuid !== UUID_HEX) return ws.close();

      const optLen = buf[17];
      let i = 18 + optLen;
      const cmd = buf[i++];
      if (cmd !== 1) return ws.close();

      const port = buf.readUInt16BE(i);
      i += 2;
      const atyp = buf[i++];
      let host = "";

      if (atyp === 1) {
        host = Array.from(buf.subarray(i, i + 4)).join(".");
        i += 4;
      } else if (atyp === 2) {
        const len = buf[i++];
        host = buf.subarray(i, i + len).toString("utf8");
        i += len;
      } else if (atyp === 3) {
        const parts = [];
        for (let j = 0; j < 16; j += 2) {
          parts.push(buf.readUInt16BE(i + j).toString(16));
        }
        host = parts.join(":");
        i += 16;
      } else {
        return ws.close();
      }

      const firstPayload = buf.subarray(i);
      const tcpSocket = net.createConnection({ host, port }, () => {
        ws.send(Buffer.from([version, 0]));
        if (firstPayload.length > 0) tcpSocket.write(firstPayload);
        const wsStream = createWebSocketStream(ws);
        wsStream.pipe(tcpSocket);
        tcpSocket.pipe(wsStream);
        wsStream.on("error", () => tcpSocket.destroy());
      });

      tcpSocket.on("error", () => ws.close());
      ws.on("close", () => tcpSocket.destroy());
      ws.on("error", () => tcpSocket.destroy());
    } catch {
      ws.close();
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Server listening on port ${PORT}`);
});
