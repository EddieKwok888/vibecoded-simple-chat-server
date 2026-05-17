const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const mongoose = require('mongoose');
require('dotenv').config();

const app = express();
app.use(cors());
app.use(express.json());

app.get('/', (req, res) => {
  res.send('Simple Chat Server is running smoothly!');
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

// Resilient Database Connection & Fallback Setup
const MONGODB_URI = process.env.MONGODB_URI;
let useDb = false;

if (MONGODB_URI) {
  mongoose.connect(MONGODB_URI)
    .then(() => {
      console.log('Successfully connected to MongoDB Atlas!');
      useDb = true;
    })
    .catch((err) => {
      console.error('MongoDB connection failed. Falling back to In-Memory mode.', err);
    });
} else {
  console.log('No MONGODB_URI provided in env vars. Running in In-Memory mode (messages will not persist on restart).');
}

// In-Memory Fallback Storages
const inMemoryUsers = new Map();         // nickname -> { nickname, createdAt, lastActiveAt }
const inMemoryConversations = new Map(); // convId -> { _id, participants: [], lastMessageText, updatedAt }
const inMemoryMessages = [];             // array of messages { _id, conversationId, sender, receiver, text, timestamp }

// --- Database Schemas & Models ---
const UserSchema = new mongoose.Schema({
  nickname: { type: String, unique: true, required: true, trim: true },
  createdAt: { type: Date, default: Date.now },
  lastActiveAt: { type: Date, default: Date.now }
});
const User = mongoose.model('User', UserSchema);

const ConversationSchema = new mongoose.Schema({
  participants: [{ type: String, required: true }],
  lastMessageText: { type: String, default: "" },
  updatedAt: { type: Date, default: Date.now }
});
ConversationSchema.index({ participants: 1 });
const Conversation = mongoose.model('Conversation', ConversationSchema);

const MessageSchema = new mongoose.Schema({
  conversationId: { type: mongoose.Schema.Types.ObjectId, ref: 'Conversation', required: true },
  sender: { type: String, required: true },
  receiver: { type: String, required: true },
  text: { type: String, required: true },
  timestamp: { type: Date, default: Date.now }
});
const Message = mongoose.model('Message', MessageSchema);

// --- Active Socket Map (online status) ---
const activeConnections = new Map(); // nickname -> socket.id

// --- Socket.io Handlers ---
io.on('connection', (socket) => {
  console.log(`New socket connection: ${socket.id}`);

  // Flow A: Nickname Registration / Join
  socket.on('register_nickname', async (nickname, callback) => {
    if (!nickname || nickname.trim() === '') {
      return callback({ success: false, error: 'Nickname cannot be empty' });
    }
    
    const formattedNickname = nickname.trim().toLowerCase();

    try {
      let userObj;
      if (useDb) {
        // Register or fetch from MongoDB
        userObj = await User.findOne({ nickname: formattedNickname });
        if (!userObj) {
          userObj = new User({ nickname: formattedNickname });
          await userObj.save();
        } else {
          userObj.lastActiveAt = new Date();
          await userObj.save();
        }
      } else {
        // Register or fetch from In-Memory
        userObj = inMemoryUsers.get(formattedNickname);
        if (!userObj) {
          userObj = {
            nickname: formattedNickname,
            createdAt: new Date(),
            lastActiveAt: new Date()
          };
          inMemoryUsers.set(formattedNickname, userObj);
        } else {
          userObj.lastActiveAt = new Date();
        }
      }

      // Map socket to this nickname
      socket.nickname = formattedNickname;
      activeConnections.set(formattedNickname, socket.id);

      console.log(`User registered: ${formattedNickname} (Socket: ${socket.id})`);

      // Acknowledge registration success
      callback({ success: true, nickname: formattedNickname });

      // Broadcast list of all registered users + online statuses
      await broadcastUsersList();

    } catch (error) {
      console.error('Registration failed:', error);
      callback({ success: false, error: 'Internal server error during registration' });
    }
  });

  // Flow B: Fetch Private Chat History
  socket.on('get_chat_history', async ({ sender, receiver }, callback) => {
    if (!sender || !receiver) {
      return callback({ success: false, error: 'Sender and receiver are required' });
    }

    const s = sender.trim().toLowerCase();
    const r = receiver.trim().toLowerCase();
    const sortedParticipants = [s, r].sort();

    try {
      let conversationId;
      let history = [];

      if (useDb) {
        // Find or create Conversation in MongoDB
        let conversation = await Conversation.findOne({ participants: sortedParticipants });
        if (!conversation) {
          conversation = new Conversation({ participants: sortedParticipants });
          await conversation.save();
        }
        conversationId = conversation._id.toString();

        // Fetch last 100 messages for this conversation
        history = await Message.find({ conversationId: conversation._id })
          .sort({ timestamp: 1 })
          .limit(100);
      } else {
        // In-memory find or create Conversation
        const convKey = sortedParticipants.join('-');
        let conversation = inMemoryConversations.get(convKey);
        if (!conversation) {
          conversation = {
            _id: new mongoose.Types.ObjectId().toString(),
            participants: sortedParticipants,
            lastMessageText: "",
            updatedAt: new Date()
          };
          inMemoryConversations.set(convKey, conversation);
        }
        conversationId = conversation._id;

        // Fetch messages for this conversation
        history = inMemoryMessages.filter(m => m.conversationId === conversationId);
      }

      callback({
        success: true,
        conversationId,
        history: history.map(h => ({
          id: h._id ? h._id.toString() : h.id,
          sender: h.sender,
          receiver: h.receiver,
          text: h.text,
          timestamp: h.timestamp.toISOString ? h.timestamp.toISOString() : new Date(h.timestamp).toISOString()
        }))
      });

    } catch (error) {
      console.error('Error fetching chat history:', error);
      callback({ success: false, error: 'Failed to retrieve chat history' });
    }
  });

  // Flow C: Sending a Direct Message
  socket.on('send_direct_message', async (data) => {
    const { conversationId, sender, receiver, text } = data;
    if (!conversationId || !sender || !receiver || !text || text.trim() === '') {
      return;
    }

    const s = sender.trim().toLowerCase();
    const r = receiver.trim().toLowerCase();

    const timestamp = new Date();
    const messageId = new mongoose.Types.ObjectId();

    const messageData = {
      _id: messageId,
      id: messageId.toString(),
      conversationId,
      sender: s,
      receiver: r,
      text: text,
      timestamp
    };

    try {
      if (useDb) {
        // Save message to MongoDB
        const newMessage = new Message({
          _id: messageId,
          conversationId,
          sender: s,
          receiver: r,
          text: text,
          timestamp
        });
        await newMessage.save();

        // Update Conversation metadata
        await Conversation.findByIdAndUpdate(conversationId, {
          lastMessageText: text,
          updatedAt: timestamp
        });
      } else {
        // Save to In-Memory arrays
        inMemoryMessages.push(messageData);
        
        // Find conversation in memory to update last message
        const sorted = [s, r].sort().join('-');
        const conversation = inMemoryConversations.get(sorted);
        if (conversation) {
          conversation.lastMessageText = text;
          conversation.updatedAt = timestamp;
        }
      }

      // Format payload for clients
      const formattedMessage = {
        id: messageId.toString(),
        conversationId,
        sender: s,
        receiver: r,
        text: text,
        timestamp: timestamp.toISOString()
      };

      // Emit to recipient if online
      const recipientSocketId = activeConnections.get(r);
      if (recipientSocketId) {
        io.to(recipientSocketId).emit('receive_direct_message', formattedMessage);
      }

      // Acknowledge back to the sender socket
      socket.emit('message_sent_acknowledgement', formattedMessage);

      console.log(`Direct Message routed: ${s} -> ${r}: "${text.substring(0, 20)}..."`);

    } catch (error) {
      console.error('Failed to process direct message:', error);
    }
  });

  // Flow D: Handle Disconnect
  socket.on('disconnect', async () => {
    if (socket.nickname) {
      console.log(`User disconnected: ${socket.nickname} (Socket: ${socket.id})`);
      activeConnections.delete(socket.nickname);
      
      // Update online statuses for everyone
      await broadcastUsersList();
    }
  });
});

// Helper: Fetch all registered users and broadcast to everyone online
async function broadcastUsersList() {
  try {
    let allUsers = [];
    if (useDb) {
      allUsers = await User.find({}, 'nickname lastActiveAt').sort({ nickname: 1 });
    } else {
      allUsers = Array.from(inMemoryUsers.values()).sort((a, b) => a.nickname.localeCompare(b.nickname));
    }

    const payload = allUsers.map(user => {
      const nickname = user.nickname;
      const isOnline = activeConnections.has(nickname);
      return {
        nickname,
        isOnline,
        lastActiveAt: user.lastActiveAt.toISOString ? user.lastActiveAt.toISOString() : new Date(user.lastActiveAt).toISOString()
      };
    });

    io.emit('users_list', payload);
  } catch (error) {
    console.error('Error broadcasting user list:', error);
  }
}

// Start Server
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Simple Chat Server listening on port ${PORT}`);
});
