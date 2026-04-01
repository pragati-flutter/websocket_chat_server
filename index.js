require("dotenv").config();

const WebSocket = require("ws");
const crypto = require("crypto");
const { createClient } = require("@supabase/supabase-js");


// Supabase setup
const supabase = createClient(
  process.env.SUPABASE_URL,
  process.env.SUPABASE_KEY
);

const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// Map 1: ws → { userId, username }
const clients = new Map();

// Map 2: userId → ws (reverse lookup)
const userSockets = new Map();


console.log(`✅ WebSocket server running on ws://localhost:${PORT}`);

wss.on("connection", (ws) => {

  const userId = crypto.randomUUID();
  console.log(`🔌 New client connected — ID: ${userId}`);

  ws.send(JSON.stringify({
    type: "connected",
    userId: userId,
    message: "Connected to chat server!",
  }));

  ws.on("message", async (data) => {
    try {
      const parsed = JSON.parse(data);

      // ── JOIN ──
      if (parsed.type === "join") {
        const username = parsed.username || "Unknown";

        clients.set(ws, { userId, username });
        userSockets.set(userId, ws);

        console.log(`👤 ${username} joined — ID: ${userId}`);

        // Save user to Supabase
        const { error } = await supabase
          .from("users")
          .upsert({ id: userId, username: username });

        if (error) console.error("❌ Supabase user save error:", error.message);

        ws.send(JSON.stringify({
          type: "joined",
          userId: userId,
          username: username,
        }));
      }

      // ── PRIVATE MESSAGE ──
      if (parsed.type === "message") {
        const sender = clients.get(ws);

        if (!sender) {
          ws.send(JSON.stringify({
            type: "error",
            message: "Please join first!",
          }));
          return;
        }

        const { toUserId, text } = parsed;

        if (!toUserId || !text) {
          ws.send(JSON.stringify({
            type: "error",
            message: "toUserId and text are required.",
          }));
          return;
        }

        console.log(`💬 ${sender.username} → ${toUserId}: ${text}`);

        // Save message to Supabase
        const { error } = await supabase
          .from("messages")
          .insert({
            from_user_id: sender.userId,
            to_user_id: toUserId,
            text: text,
          });

        if (error) console.error("❌ Supabase message save error:", error.message);

        // Find target socket and send
        const targetWs = userSockets.get(toUserId);

        if (!targetWs || targetWs.readyState !== WebSocket.OPEN) {
          ws.send(JSON.stringify({
            type: "error",
            message: `User ${toUserId} is not online.`,
          }));
          return;
        }

        // Send to receiver
        targetWs.send(JSON.stringify({
          type: "message",
          fromUserId: sender.userId,
          fromUsername: sender.username,
          text: text,
          timestamp: new Date().toISOString(),
        }));

        // Send confirmation to sender
        ws.send(JSON.stringify({
          type: "message_sent",
          toUserId: toUserId,
          text: text,
          timestamp: new Date().toISOString(),
        }));
      }

      // ── GET ONLINE USERS ──
      if (parsed.type === "get_users") {
        const onlineUsers = [];
        clients.forEach((info) => {
          onlineUsers.push({
            userId: info.userId,
            username: info.username,
          });
        });

        ws.send(JSON.stringify({
          type: "online_users",
          users: onlineUsers,
        }));
      }

      // ── GET CHAT HISTORY ──
      // Flutter calls this to load old messages when opening a chat
      if (parsed.type === "get_history") {
        const { withUserId } = parsed;
        const sender = clients.get(ws);

        if (!sender || !withUserId) return;

        // Fetch messages between these two users from Supabase
        const { data, error } = await supabase
          .from("messages")
          .select("*")
          .or(
            `and(from_user_id.eq.${sender.userId},to_user_id.eq.${withUserId}),` +
            `and(from_user_id.eq.${withUserId},to_user_id.eq.${sender.userId})`
          )
          .order("created_at", { ascending: true });

        if (error) {
          console.error("❌ History fetch error:", error.message);
          return;
        }

        ws.send(JSON.stringify({
          type: "chat_history",
          messages: data,
        }));
      }

    } catch (e) {
      console.error("❌ Invalid message:", e.message);
    }
  });

  // ── DISCONNECT ──
  ws.on("close", () => {
    const user = clients.get(ws);
    if (user) {
      console.log(`❌ ${user.username} disconnected`);
      userSockets.delete(user.userId);
      clients.delete(ws);
    }
  });

  ws.on("error", (err) => {
    console.error("⚠️ Error:", err.message);
  });
});