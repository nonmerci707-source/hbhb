const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { WebcastPushConnection } = require('tiktok-live-connector');
const cors = require('cors');

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

app.use(cors());
app.use(express.json());

// Stats globales du live
let liveStats = {
  likes: 0,
  viewers: 0,
  followers: 0,
  donations: 0,
  totalCoins: 0,
  events: [],
  alerts: []
};

let tiktokConnection = null;
let connectedUsername = null;

// ============================================================
// CONNEXION TIKTOK LIVE
// ============================================================
function connectToTikTok(username) {
  if (tiktokConnection) {
    tiktokConnection.disconnect();
  }

  connectedUsername = username;
  tiktokConnection = new WebcastPushConnection(username, {
    processInitialData: true,
    fetchRoomInfoOnConnect: true,
    enableExtendedGiftInfo: true,
    enableWebsocketUpgrade: true,
    requestPollingIntervalMs: 2000,
  });

  // ---- CONNEXION ----
  tiktokConnection.connect().then(state => {
    console.log(`✅ Connecté au live de @${username}`);
    liveStats.viewers = state.roomInfo?.userCount || 0;
    io.emit('connected', { username, roomInfo: state.roomInfo });
    io.emit('stats', liveStats);
  }).catch(err => {
    console.error('❌ Erreur connexion TikTok:', err.message);
    io.emit('connection_error', { message: err.message });
  });

  // ---- LIKES ----
  tiktokConnection.on('like', data => {
    liveStats.likes += data.likeCount;
    const event = {
      type: 'like',
      user: data.uniqueId,
      avatar: data.profilePictureUrl,
      count: data.likeCount,
      total: data.totalLikeCount,
      timestamp: Date.now()
    };
    pushEvent(event);
    io.emit('like', event);
    io.emit('stats', liveStats);

    // Effets visuels selon le nombre de likes
    if (data.likeCount >= 50) {
      io.emit('effect', { type: 'explosion', intensity: 'mega' });
    } else if (data.likeCount >= 20) {
      io.emit('effect', { type: 'explosion', intensity: 'big' });
    } else {
      io.emit('effect', { type: 'hearts', count: Math.min(data.likeCount, 10) });
    }
  });

  // ---- COMMENTAIRES ----
  tiktokConnection.on('chat', data => {
    const event = {
      type: 'chat',
      user: data.uniqueId,
      avatar: data.profilePictureUrl,
      message: data.comment,
      badges: data.userBadges,
      timestamp: Date.now()
    };
    pushEvent(event);
    io.emit('chat', event);
  });

  // ---- CADEAUX / DONS ----
  tiktokConnection.on('gift', data => {
    if (data.giftType === 1 && !data.repeatEnd) return; // Ignore les cadeaux en streaks non-terminés

    const coins = data.diamondCount * data.repeatCount;
    liveStats.donations++;
    liveStats.totalCoins += coins;

    const event = {
      type: 'gift',
      user: data.uniqueId,
      avatar: data.profilePictureUrl,
      giftName: data.giftName,
      giftImage: data.giftPictureUrl,
      coins: coins,
      repeatCount: data.repeatCount,
      timestamp: Date.now()
    };
    pushEvent(event);
    io.emit('gift', event);
    io.emit('stats', liveStats);

    // Effets selon la valeur
    if (coins >= 1000) {
      io.emit('effect', { type: 'fireworks', intensity: 'legendary' });
      io.emit('alert', { type: 'mega_gift', user: data.uniqueId, giftName: data.giftName, coins });
    } else if (coins >= 100) {
      io.emit('effect', { type: 'fireworks', intensity: 'epic' });
    } else {
      io.emit('effect', { type: 'gift_float', giftImage: data.giftPictureUrl });
    }
  });

  // ---- ABONNEMENTS ----
  tiktokConnection.on('subscribe', data => {
    liveStats.followers++;
    const event = {
      type: 'subscribe',
      user: data.uniqueId,
      avatar: data.profilePictureUrl,
      timestamp: Date.now()
    };
    pushEvent(event);
    io.emit('subscribe', event);
    io.emit('stats', liveStats);
    io.emit('effect', { type: 'subscribe_burst' });
    io.emit('alert', { type: 'subscribe', user: data.uniqueId });
  });

  // ---- VIEWERS ----
  tiktokConnection.on('roomUser', data => {
    liveStats.viewers = data.viewerCount;
    io.emit('stats', liveStats);
  });

  // ---- FOLLOW ----
  tiktokConnection.on('follow', data => {
    const event = {
      type: 'follow',
      user: data.uniqueId,
      avatar: data.profilePictureUrl,
      timestamp: Date.now()
    };
    pushEvent(event);
    io.emit('follow', event);
  });

  // ---- SHARE ----
  tiktokConnection.on('share', data => {
    const event = {
      type: 'share',
      user: data.uniqueId,
      avatar: data.profilePictureUrl,
      timestamp: Date.now()
    };
    pushEvent(event);
    io.emit('share', event);
    io.emit('effect', { type: 'share_blast' });
  });

  // ---- DISCONNECT ----
  tiktokConnection.on('disconnected', () => {
    console.log('⚡ TikTok déconnecté');
    io.emit('tiktok_disconnected', {});
  });

  tiktokConnection.on('error', err => {
    console.error('TikTok error:', err);
    io.emit('connection_error', { message: err.message });
  });
}

function pushEvent(event) {
  liveStats.events.unshift(event);
  if (liveStats.events.length > 100) liveStats.events.pop();
}

// ============================================================
// ROUTES API
// ============================================================
app.get('/health', (req, res) => res.json({ status: 'ok', connected: !!tiktokConnection }));

app.post('/connect', (req, res) => {
  const { username } = req.body;
  if (!username) return res.status(400).json({ error: 'Username requis' });
  
  // Reset stats
  liveStats = { likes: 0, viewers: 0, followers: 0, donations: 0, totalCoins: 0, events: [], alerts: [] };
  
  connectToTikTok(username.replace('@', ''));
  res.json({ message: `Connexion en cours pour @${username}` });
});

app.post('/disconnect', (req, res) => {
  if (tiktokConnection) {
    tiktokConnection.disconnect();
    tiktokConnection = null;
  }
  res.json({ message: 'Déconnecté' });
});

app.get('/stats', (req, res) => res.json(liveStats));

// ============================================================
// DEMO MODE (simulation si pas de TikTok connecté)
// ============================================================
app.post('/demo', (req, res) => {
  startDemoMode();
  res.json({ message: 'Mode démo activé' });
});

function startDemoMode() {
  const users = ['@dragon_fr', '@ninja_gamer', '@cosmic_girl', '@speed_runner', '@pro_player'];
  const gifts = ['Rose', 'TikTok', 'Lion', 'Galaxy', 'Drama Queen'];
  const messages = ['GG !', 'trop bien ce live', 'bonjour tout le monde !', 'vous êtes incroyables', 'continue comme ça !', 'je vous regarde depuis la France'];

  let interval = setInterval(() => {
    const rand = Math.random();
    const user = users[Math.floor(Math.random() * users.length)];

    if (rand < 0.4) {
      const count = Math.floor(Math.random() * 20) + 1;
      liveStats.likes += count;
      const event = { type: 'like', user, count, total: liveStats.likes, timestamp: Date.now() };
      pushEvent(event);
      io.emit('like', event);
      io.emit('effect', { type: 'hearts', count: Math.min(count, 8) });
    } else if (rand < 0.65) {
      const event = { type: 'chat', user, message: messages[Math.floor(Math.random() * messages.length)], timestamp: Date.now() };
      pushEvent(event);
      io.emit('chat', event);
    } else if (rand < 0.8) {
      const coins = Math.floor(Math.random() * 500) + 5;
      liveStats.donations++;
      liveStats.totalCoins += coins;
      const giftName = gifts[Math.floor(Math.random() * gifts.length)];
      const event = { type: 'gift', user, giftName, coins, repeatCount: 1, timestamp: Date.now() };
      pushEvent(event);
      io.emit('gift', event);
      if (coins >= 100) {
        io.emit('effect', { type: 'fireworks', intensity: 'epic' });
        io.emit('alert', { type: 'mega_gift', user, giftName, coins });
      } else {
        io.emit('effect', { type: 'gift_float' });
      }
    } else if (rand < 0.9) {
      liveStats.followers++;
      const event = { type: 'subscribe', user, timestamp: Date.now() };
      pushEvent(event);
      io.emit('subscribe', event);
      io.emit('alert', { type: 'subscribe', user });
      io.emit('effect', { type: 'subscribe_burst' });
    } else {
      const event = { type: 'follow', user, timestamp: Date.now() };
      pushEvent(event);
      io.emit('follow', event);
    }

    liveStats.viewers = Math.floor(Math.random() * 500) + 100;
    io.emit('stats', liveStats);
  }, 1500);

  // Stop après 10 min
  setTimeout(() => clearInterval(interval), 600000);
}

// ============================================================
// SOCKET.IO
// ============================================================
io.on('connection', (socket) => {
  console.log('🔌 Client connecté:', socket.id);
  socket.emit('stats', liveStats);
  if (connectedUsername) {
    socket.emit('connected', { username: connectedUsername });
  }

  socket.on('disconnect', () => {
    console.log('🔌 Client déconnecté:', socket.id);
  });
});

const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`🚀 Serveur lancé sur http://localhost:${PORT}`);
});
