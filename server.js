require('dotenv').config();
const express = require('express');
const cors = require('cors');
const http = require('http');
const { Server } = require('socket.io');
const { createClient } = require('@supabase/supabase-js');

const supabase = createClient(
  process.env.SUPABASE_URL,
  process.env.SUPABASE_SERVICE_KEY
);

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' },
  pingTimeout: 30000,
  pingInterval: 5000,
});

const userSockets = new Map();

io.use(async (socket, next) => {
  const token = socket.handshake.auth.token;
  if (!token) return next(new Error('Auth required'));
  try {
    const { data: { user }, error } = await supabase.auth.getUser(token);
    if (error || !user) return next(new Error('Invalid token'));
    socket.userId = user.id;
    next();
  } catch { next(new Error('Auth error')); }
});

io.on('connection', (socket) => {
  const userId = socket.userId;
  userSockets.set(userId, socket.id);
  console.log(`User ${userId} connected`);

  socket.on('join_room', ({ roomId }) => socket.join(`room:${roomId}`));

  socket.on('send_message', async (data) => {
    const { roomId, content, type, fileUrl } = data;
    const { data: message, error } = await supabase
      .from('messages')
      .insert({ sender_id: userId, chat_room_id: roomId, content, type, file_url: fileUrl })
      .select('*, sender:profiles(id, full_name, profile_pic_url)')
      .single();
    if (!error) {
      io.to(`room:${roomId}`).emit('new_message', message);
      socket.emit('message_sent', { messageId: message.id });
    }
  });

  socket.on('message_delivered', async ({ messageId }) => {
    await supabase.from('messages').update({ delivered: true }).eq('id', messageId);
    const { data: msg } = await supabase.from('messages').select('sender_id').eq('id', messageId).single();
    if (msg) {
      const senderSocket = userSockets.get(msg.sender_id);
      if (senderSocket) io.to(senderSocket).emit('delivery_status', { messageId });
    }
  });

  socket.on('message_read', async ({ messageId }) => {
    await supabase.from('messages').update({ read_at: new Date().toISOString() }).eq('id', messageId);
    const { data: msg } = await supabase.from('messages').select('sender_id').eq('id', messageId).single();
    if (msg) {
      const senderSocket = userSockets.get(msg.sender_id);
      if (senderSocket) io.to(senderSocket).emit('read_receipt', { messageId });
    }
  });

  socket.on('call_user', ({ targetUserId, offer }) => {
    const targetSocket = userSockets.get(targetUserId);
    if (targetSocket) io.to(targetSocket).emit('incoming_call', { from: userId, offer });
  });
  socket.on('answer_call', ({ targetUserId, answer }) => {
    const targetSocket = userSockets.get(targetUserId);
    if (targetSocket) io.to(targetSocket).emit('call_answered', { from: userId, answer });
  });
  socket.on('ice_candidate', ({ targetUserId, candidate }) => {
    const targetSocket = userSockets.get(targetUserId);
    if (targetSocket) io.to(targetSocket).emit('ice_candidate', { from: userId, candidate });
  });
  socket.on('call_ended', ({ targetUserId }) => {
    const targetSocket = userSockets.get(targetUserId);
    if (targetSocket) io.to(targetSocket).emit('call_ended');
  });

  socket.on('disconnect', () => userSockets.delete(userId));
});

const PORT = process.env.PORT || 5000;
server.listen(PORT, () => console.log(`Server on ${PORT}`));