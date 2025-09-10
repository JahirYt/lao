const express = require('express');
const WebSocket = require("ws");
const fs = require("fs");
const path = require("path");
const http = require("http");

// === Config ===
const SEGMENT_DURATION = 30000; // 30 segundos
const recordingsDir = path.join(__dirname, 'recordings');

// Crear carpeta recordings si no existe
if (!fs.existsSync(recordingsDir)) {
  fs.mkdirSync(recordingsDir, { recursive: true });
}

// === Express ===
const app = express();
const server = http.createServer(app);

// CORS
app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
  res.header("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") return res.sendStatus(200);
  next();
});

// Servir archivos estáticos (frontend)
app.use(express.static(path.join(__dirname, "..")));

// === API ===

// Listar grabaciones
app.get("/api/recordings", (req, res) => {
  try {
    const files = fs.readdirSync(recordingsDir)
      .filter(f => f.endsWith(".webm"))
      .map(f => {
        const stats = fs.statSync(path.join(recordingsDir, f));
        return {
          filename: f,
          size: stats.size,
          created: stats.birthtime,
          modified: stats.mtime,
          url: `/recordings/${f}`
        };
      })
      .sort((a, b) => new Date(b.created) - new Date(a.created));
    res.json(files);
  } catch (e) {
    console.error("Error listing recordings:", e);
    res.status(500).json({ error: "Failed to list recordings" });
  }
});

// Eliminar grabación
app.delete("/api/recordings/:filename", (req, res) => {
  const file = path.join(recordingsDir, req.params.filename);
  if (!fs.existsSync(file)) return res.status(404).json({ error: "Not found" });
  try {
    fs.unlinkSync(file);
    res.json({ success: true });
  } catch (e) {
    console.error("Delete error:", e);
    res.status(500).json({ error: "Failed to delete" });
  }
});

// Servir grabaciones (con soporte para streaming)
app.get("/recordings/:filename", (req, res) => {
  const filePath = path.join(recordingsDir, req.params.filename);
  if (!fs.existsSync(filePath)) return res.status(404).end();

  const stat = fs.statSync(filePath);
  const fileSize = stat.size;
  const range = req.headers.range;
  const mime = "video/webm";

  if (!range) {
    res.writeHead(200, { "Content-Length": fileSize, "Content-Type": mime });
    return fs.createReadStream(filePath).pipe(res);
  }

  const [startStr, endStr] = range.replace(/bytes=/, "").split("-");
  const start = parseInt(startStr, 10);
  const end = endStr ? parseInt(endStr, 10) : fileSize - 1;
  const chunkSize = (end - start) + 1;

  res.writeHead(206, {
    "Content-Range": `bytes ${start}-${end}/${fileSize}`,
    "Accept-Ranges": "bytes",
    "Content-Length": chunkSize,
    "Content-Type": mime
  });

  fs.createReadStream(filePath, { start, end }).pipe(res);
});

// === WebSocket ===
const wss = new WebSocket.Server({ server });
const buffers = new Map();
const timers = new Map();

function generateClientId() {
  return Date.now().toString(36) + Math.random().toString(36).slice(2);
}

function saveVideoSegment(clientId, buffer) {
  const timestamp = new Date().toISOString().replace(/[:.]/g, "-");
  const filename = path.join(recordingsDir, `video_${clientId}_${timestamp}.webm`);
  
  try {
    fs.writeFileSync(filename, Buffer.concat(buffer));
    console.log(`💾 Video guardado: ${filename}`);
  } catch (error) {
    console.error('Error guardando video:', error);
  }
}

function startTimer(clientId) {
  if (timers.has(clientId)) clearTimeout(timers.get(clientId));
  
  const timer = setTimeout(() => {
    const buffer = buffers.get(clientId);
    if (buffer && buffer.length > 0) {
      saveVideoSegment(clientId, buffer);
    }
    
    // Reset buffer y reiniciar timer
    buffers.set(clientId, []);
    startTimer(clientId);
  }, SEGMENT_DURATION);
  
  timers.set(clientId, timer);
}

wss.on("connection", ws => {
  const clientId = generateClientId();
  ws.clientId = clientId;
  buffers.set(clientId, []);
  console.log("🔌 Cliente conectado:", clientId);

  ws.on("message", msg => {
    try {
      // Intentar parsear como JSON (mensajes de control)
      const data = JSON.parse(msg.toString());
      
      if (data.type === "recording_started") {
        console.log("▶️ Grabación iniciada:", clientId);
        startTimer(clientId);
      } else if (data.type === "recording_stopped") {
        console.log("⏹️ Grabación detenida:", clientId);
        if (timers.has(clientId)) {
          clearTimeout(timers.get(clientId));
        }
        
        // Guardar video restante si existe
        const buffer = buffers.get(clientId);
        if (buffer && buffer.length > 0) {
          saveVideoSegment(clientId, buffer);
        }
        buffers.set(clientId, []);
      }
    } catch {
      // Mensaje binario = chunk de video
      const buffer = buffers.get(clientId);
      if (buffer) {
        buffer.push(msg);
      }
    }
  });

  ws.on("close", () => {
    console.log("❌ Cliente desconectado:", clientId);
    
    // Cleanup
    if (timers.has(clientId)) {
      clearTimeout(timers.get(clientId));
      timers.delete(clientId);
    }
    
    // Guardar video restante
    const buffer = buffers.get(clientId);
    if (buffer && buffer.length > 0) {
      saveVideoSegment(clientId, buffer);
    }
    
    buffers.delete(clientId);
  });
});

// === Iniciar servidor ===
server.listen(3000, () => {
  console.log("🚀 Servidor corriendo en http://localhost:3000");
  console.log("📹 API grabaciones: http://localhost:3000/api/recordings");
  console.log("💾 Videos se guardan en: ./recordings/");
});