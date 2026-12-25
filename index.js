/**
 * ফাইল   : index.js (onesignal-server)
 * কাজ    : ডাটাবেসে নতুন মেসেজ / নোটিফিকেশন / কল এলে OneSignal দিয়ে ফোনে পুশ পাঠায়
 * ব্যবহার : Render ইত্যাদিতে আলাদা Node সার্ভার হিসেবে চলে (node index.js)
 * নির্ভর : firebase-admin, node-fetch, service-account.json, env: ONESIGNAL_APP_ID /
 *          ONESIGNAL_REST_API_KEY / FIREBASE_DATABASE_URL
 *          আলাদা চ্যাট ডাটাবেস থাকলে: CHAT_DATABASE_URL ও chat-service-account.json
 *
 * ডাটাবেস স্ট্রাকচার:
 *   userProfiles/{uid}
 *   chatMessages/{uid}/{peerUid}/messages/{msgId}   (চ্যাট ডাটাবেস)
 *   groups/{groupId}/members, groupPushQueue/{msgId} (চ্যাট ডাটাবেস)
 *   userNotifications/{uid}, userCallInbox/{uid}, calls/{callId}
 */
const admin = require("firebase-admin");
const fetch = require("node-fetch");
const http = require("http");
const { createOtpHandler } = require("./otp-login");

const ONESIGNAL_APP_ID = process.env.ONESIGNAL_APP_ID;
const ONESIGNAL_REST_API_KEY = process.env.ONESIGNAL_REST_API_KEY;
const FIREBASE_DATABASE_URL = process.env.FIREBASE_DATABASE_URL;
const CHAT_DATABASE_URL = process.env.CHAT_DATABASE_URL;
if (!ONESIGNAL_APP_ID || !ONESIGNAL_REST_API_KEY || !FIREBASE_DATABASE_URL) {
  console.error("Missing env vars: ONESIGNAL_APP_ID, ONESIGNAL_REST_API_KEY, FIREBASE_DATABASE_URL");
  process.exit(1);
}

admin.initializeApp({
  credential: admin.credential.cert(require("./service-account.json")),
  databaseURL: FIREBASE_DATABASE_URL,
});
const db = admin.database();

// অ্যাপে dbRoutes/chats সেট থাকলে আলাদা চ্যাট ডাটাবেস, না থাকলে মূল ডাটাবেস
const chatDb = CHAT_DATABASE_URL
  ? admin.initializeApp({
      credential: admin.credential.cert(require("./chat-service-account.json")),
      databaseURL: CHAT_DATABASE_URL,
    }, "chat").database()
  : db;

const NODE_PROFILES = "userProfiles";
const NODE_CHAT_MESSAGES = "chatMessages";
const NODE_OLD_CHATS = "userChats"; // পুরনো ভার্সনের অ্যাপ এখানে মেসেজ লেখে
const NODE_GROUPS = "groups";
const NODE_GROUP_QUEUE = "groupPushQueue";
const NODE_NOTIFICATIONS = "userNotifications";
const NODE_CALL_INBOX = "userCallInbox";
const NODE_CALLS = "calls";

const TTL_DEFAULT = 3 * 24 * 60 * 60; // ৩ দিন
const TTL_CALL = 45;
const TTL_CALL_ENDED = 120;

// ---- কার্সর (শেষ কোন সময় পর্যন্ত পুশ গেছে) --------------------------------
const cursorRef = db.ref("/_pushServerState/lastProcessedAt");
let lastProcessedAt = 0;
let resumeFrom = 0; // চালুর সময়ের কার্সর; চলার মধ্যে বদলায় না
let saveTimer = null;

async function loadCursor() {
  try {
    const saved = (await cursorRef.get()).val();
    lastProcessedAt = typeof saved === "number" ? saved : Date.now();
  } catch (err) {
    console.error("Failed to load cursor, defaulting to now:", err);
    lastProcessedAt = Date.now();
  }
  resumeFrom = lastProcessedAt;
  console.log(`Resuming from cursor: ${new Date(lastProcessedAt).toISOString()}`);
}

function flushCursor() {
  if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; }
  return cursorRef.set(lastProcessedAt).catch((e) => console.error("Cursor save failed:", e));
}

function advanceCursor(ts) {
  if (!ts || ts <= lastProcessedAt) return;
  lastProcessedAt = ts;
  if (saveTimer) return;
  saveTimer = setTimeout(() => { saveTimer = null; flushCursor(); }, 2000);
}

for (const sig of ["SIGTERM", "SIGINT"]) {
  process.on(sig, async () => {
    await flushCursor();
    process.exit(0);
  });
}

const startedAt = Date.now(); // শুধু কলের জন্য

// ---- ১:১ চ্যাট ----------------------------------------------------------
/** {root}/{uid}/{peerUid}/messages শোনে */
function watchChat(root, userUid) {
  chatDb.ref(`/${root}/${userUid}`).on("child_added", (peerSnap) => {
    const peerUid = peerSnap.key;
    if (peerUid === userUid) return;
    chatDb.ref(`/${root}/${userUid}/${peerUid}/messages`).on("child_added", async (msgSnap) => {
      const message = msgSnap.val();
      // শুধু প্রেরকের কপি পুশ ট্রিগার করে
      if (!message || message.senderUid !== userUid) return;
      if (!(message.timestamp > resumeFrom)) return;

      try {
        const sender = (await db.ref(`/${NODE_PROFILES}/${userUid}`).get()).val() || {};
        const senderName = sender.fullName || sender.name || sender.displayName || "Feelivya user";

        let preview = "New message";
        if (message.type === "text" && message.text) preview = message.text;
        else if (message.type === "voice") preview = "Voice message";
        else if (message.type === "image") preview = "Photo";
        else if (message.type === "video") preview = "Video";
        else if (message.type) preview = "Attachment";

        const ok = await sendOneSignalPush({
          externalId: peerUid,
          headings: senderName,
          contents: preview,
          data: {
            conversationId: [userUid, peerUid].sort().join("_"),
            senderUid: userUid,
            senderName,
            preview,
            messageId: msgSnap.key,
            type: message.type || null,
          },
        });
        if (ok) advanceCursor(message.timestamp);
      } catch (err) {
        console.error("Push send failed", err);
      }
    });
  }, (err) => console.error(`Chat watcher failed (${root})`, err));
}

// ---- গ্রুপ চ্যাট ---------------------------------------------------------
function watchGroupQueue() {
  chatDb.ref(`/${NODE_GROUP_QUEUE}`).on("child_added", async (jobSnap) => {
    const job = jobSnap.val();
    if (!job || !job.groupId || !job.senderUid) return;
    try {
      if (job.timestamp > resumeFrom) {
        const members = (await chatDb.ref(`/${NODE_GROUPS}/${job.groupId}/members`).get()).val() || {};
        const preview = job.preview || "New message";
        await Promise.all(Object.keys(members)
          .filter((uid) => uid !== job.senderUid)
          .map((uid) => sendOneSignalPush({
            externalId: uid,
            headings: job.senderName || "Feelivya",
            contents: preview,
            data: {
              groupId: job.groupId,
              messageId: jobSnap.key,
              senderUid: job.senderUid,
              senderName: job.senderName || "",
              preview,
              timestamp: job.timestamp,
            },
          })));
        advanceCursor(job.timestamp);
      }
      await jobSnap.ref.remove(); // পুরনো জব শুধু মুছে যায়
    } catch (err) {
      console.error("Group push failed", err);
    }
  }, (err) => console.error("Group watcher failed", err));
}

// ---- প্রতিটি ইউজারের জন্য লিসেনার ----------------------------------------
function watchUser(userUid) {
  watchChat(NODE_CHAT_MESSAGES, userUid);
  watchChat(NODE_OLD_CHATS, userUid);

  // নোটিফিকেশন (রিঅ্যাকশন/কমেন্ট/ফ্রেন্ড রিকোয়েস্ট ...)
  db.ref(`/${NODE_NOTIFICATIONS}/${userUid}`).on("child_added", async (notifSnap) => {
    const notif = notifSnap.val();
    if (!notif || !notif.fromUid) return;
    if (notif.timestamp && notif.timestamp <= lastProcessedAt) return;
    try {
      const fromName = notif.fromName || "Someone";
      const { title, body } = describeNotification(notif, fromName);
      const ok = await sendOneSignalPush({
        externalId: userUid,
        headings: title,
        contents: body,
        data: {
          type: notif.type,
          fromUid: notif.fromUid,
          fromName,
          targetPostId: notif.targetPostId || null,
        },
      });
      if (ok && notif.timestamp) advanceCursor(notif.timestamp);
    } catch (err) {
      console.error("Notification push send failed", err);
    }
  });

  // ইনকামিং কল
  db.ref(`/${NODE_CALL_INBOX}/${userUid}`).on("child_added", async (callSnap) => {
    const callId = callSnap.key;
    const inboxTimestamp = callSnap.val();
    if (typeof inboxTimestamp === "number" && inboxTimestamp < startedAt) return;
    try {
      const call = (await db.ref(`/${NODE_CALLS}/${callId}`).get()).val();
      if (!call || call.status !== "ringing") return;
      const callerUid = call.callerId;
      if (!callerUid || callerUid === userUid) return;

      await sendOneSignalPush({
        externalId: userUid,
        headings: call.callerName || "Feelivya",
        contents: call.type === "video" ? "Incoming video call" : "Incoming audio call",
        data: {
          callId,
          callerUid,
          callerName: call.callerName || null,
          callerAvatarUrl: call.callerAvatarUrl || null,
          callType: call.type || "audio",
        },
        priority: 10,
        ttl: TTL_CALL,
      });
    } catch (err) {
      console.error("Call push send failed", err);
    }
  });
}

const notifiedCallIds = new Set();
const TERMINAL = new Set(["rejected", "cancelled", "timeout", "failed", "ended", "busy"]);

/** কল শেষ হলে দুই পক্ষকেই "Call ended" পুশ দেয় */
function watchCalls() {
  db.ref(`/${NODE_CALLS}`).on("child_changed", async (callSnap) => {
    try {
      const callId = callSnap.key;
      const call = callSnap.val();
      if (!call || !TERMINAL.has(call.status)) return;
      if (notifiedCallIds.has(callId)) return;
      notifiedCallIds.add(callId);
      if (notifiedCallIds.size > 5000) notifiedCallIds.clear();

      await Promise.all(
        [call.callerId, call.calleeId].filter(Boolean).map((uid) =>
          sendOneSignalPush({
            externalId: uid,
            headings: "Feelivya",
            contents: "Call ended",
            data: { callEndedId: callId },
            priority: 10,
            ttl: TTL_CALL_ENDED,
          }).catch((e) => console.error(`Call-ended push to ${uid} failed`, e))
        )
      );
    } catch (err) {
      console.error("Call-ended watcher failed", err);
    }
  });
}

function describeNotification(notif, fromName) {
  const title = "Feelivya";
  switch (notif.type) {
    case "like": return { title, body: `${fromName} liked your post` };
    case "comment": return { title, body: `${fromName} commented: ${notif.previewText || ""}`.trim() };
    case "reaction": return { title, body: `${fromName} reacted to your post` };
    case "comment_reaction": return { title, body: `${fromName} reacted to your comment` };
    case "friend_request": return { title, body: `${fromName} sent you a friend request` };
    case "friend_accept": return { title, body: `${fromName} accepted your friend request` };
    case "message_request": return { title, body: `${fromName} sent you a message request` };
    case "reel_reaction": return { title, body: `${fromName} reacted to your reel` };
    case "reel_comment": return { title, body: `${fromName} commented on your reel: ${notif.previewText || ""}`.trim() };
    case "reel_share": return { title, body: `${fromName} shared your reel` };
    default: return { title, body: `${fromName} sent you a notification` };
  }
}

/** OneSignal API তে পুশ পাঠায়; OneSignal গ্রহণ করলেই true ফেরত দেয় */
async function sendOneSignalPush({ externalId, headings, contents, data, priority, ttl }) {
  const res = await fetch("https://onesignal.com/api/v1/notifications", {
    method: "POST",
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      Authorization: `Basic ${ONESIGNAL_REST_API_KEY}`,
    },
    body: JSON.stringify({
      app_id: ONESIGNAL_APP_ID,
      include_aliases: { external_id: [externalId] },
      target_channel: "push",
      headings: { en: headings },
      contents: { en: contents },
      data,
      ttl: ttl || TTL_DEFAULT,
      ...(priority ? { priority } : {}),
    }),
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    console.error("OneSignal API error:", body);
    return false;
  }
  console.log("Push sent:", body.id);
  return true;
}

// ---- হেলথ সার্ভার + ওটিপি লগইন রুট ও সেলফ-পিং ------------------------------
const PORT = process.env.PORT || 3000;
const otpHandler = createOtpHandler({ admin, db, sendOneSignalPush });
http
  .createServer((req, res) => {
    if (otpHandler(req, res)) return;   // /auth/otp/request , /auth/otp/verify
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("Feelivya push server is running.\n");
  })
  .listen(PORT, () => console.log(`Health check server on port ${PORT}`));

const SELF_PING_URL = process.env.SELF_PING_URL;
if (SELF_PING_URL) {
  setInterval(() => {
    fetch(SELF_PING_URL)
      .then(() => console.log(`Self-ping OK (${new Date().toISOString()})`))
      .catch((err) => console.error("Self-ping failed:", err.message));
  }, 2 * 60 * 1000);
} else {
  console.warn("SELF_PING_URL not set — service may spin down after 15 min idle.");
}

// ---- শুরু: আগে কার্সর, তারপর লিসেনার ---------------------------------------
(async () => {
  await loadCursor();
  watchCalls();
  watchGroupQueue();
  db.ref(`/${NODE_PROFILES}`).on("child_added", (userSnap) => watchUser(userSnap.key));
  console.log("Feelivya OneSignal push server running.");
})();
