import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import { createServer } from 'http';
import { Server as SocketIOServer } from 'socket.io';
import { MongoClient } from 'mongodb';

const app = express();
const httpServer = createServer(app);
const io = new SocketIOServer(httpServer, {
  cors: { origin: '*', methods: ['GET', 'POST'] }
});

app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3001;
const MONGODB_URI = process.env.MONGODB_URI;
const DB_NAME = process.env.DB_NAME || 'youtubeAnaliz';
const SETTINGS_DOC_ID = 'global';

if (!MONGODB_URI) {
  console.error('Missing MONGODB_URI in environment.');
  process.exit(1);
}

const client = new MongoClient(MONGODB_URI, { ignoreUndefined: true });
let db;
let settingsCollection;

async function initDb() {
  await client.connect();
  db = client.db(DB_NAME);
  settingsCollection = db.collection('settings');
  // Ensure single doc exists
  await settingsCollection.updateOne(
    { _id: SETTINGS_DOC_ID },
    { $setOnInsert: { apiKeys: [], currentApiIndex: 0, updatedAt: new Date() } },
    { upsert: true }
  );

  // Optional: MongoDB Change Streams to broadcast external changes too
  try {
    const changeStream = settingsCollection.watch([
      { $match: { 'documentKey._id': SETTINGS_DOC_ID } }
    ], { fullDocument: 'updateLookup' });

    changeStream.on('change', (event) => {
      if (event.fullDocument) {
        const payload = sanitizeSettings(event.fullDocument);
        io.emit('settings:update', payload);
      }
    });
  } catch (err) {
    console.warn('Change Stream başlatılamadı (ücretsiz kümede sınır olabilir):', err?.message);
  }
}

function sanitizeSettings(doc) {
  const { _id, ...rest } = doc || {};
  return rest;
}

// Routes
app.get('/health', (req, res) => {
  res.json({ ok: true, time: new Date().toISOString() });
});

app.get('/settings', async (req, res) => {
  try {
    const doc = await settingsCollection.findOne({ _id: SETTINGS_DOC_ID });
    res.json(sanitizeSettings(doc || {}));
  } catch (e) {
    res.status(500).json({ error: 'Settings okunamadı' });
  }
});

app.post('/settings', async (req, res) => {
  try {
    const update = req.body || {};
    update.updatedAt = new Date();
    await settingsCollection.updateOne(
      { _id: SETTINGS_DOC_ID },
      { $set: update },
      { upsert: true }
    );
    const doc = await settingsCollection.findOne({ _id: SETTINGS_DOC_ID });
    const payload = sanitizeSettings(doc || {});
    // Broadcast to all clients
    io.emit('settings:update', payload);
    res.json(payload);
  } catch (e) {
    res.status(500).json({ error: 'Settings güncellenemedi' });
  }
});

// Socket.IO
io.on('connection', (socket) => {
  // İlk bağlanan kullanıcıya mevcut ayarları yolla
  settingsCollection.findOne({ _id: SETTINGS_DOC_ID }).then((doc) => {
    socket.emit('settings:update', sanitizeSettings(doc || {}));
  }).catch(() => {});
});

initDb().then(() => {
  httpServer.listen(PORT, () => {
    console.log(`Server listening on :${PORT}`);
  });
}).catch((err) => {
  console.error('DB init error:', err);
  process.exit(1);
});


