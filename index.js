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

// ---- বাদ পড়া পুশ: কোনটা পাঠানো হয়েছে তার হিসাব -----------------------------
const stateRef = db.ref("/_pushServerState");
const sentRef = stateRef.child("sent"); // sent/{key} = মেসেজের সময়
const KEEP_MS = 3 * 24 * 60 * 60 * 1000; // ৩ দিনের মধ্যে বাদ পড়াগুলো আবার যাবে
const sent = new Set();
const busy = new Set();
let replayFrom = 0;

async function loadState() {
  const state = (await stateRef.get()).val() || {};
  // প্রথমবার পুরনো কার্সর থেকে শুরু, যাতে সব পুরনো মেসেজ একসাথে না যায়
  const since = state.since || state.lastProcessedAt || Date.now();
  if (!state.since) await stateRef.child("since").set(since);
  const cutoff = Date.now() - KEEP_MS;
  replayFrom = Math.max(since, cutoff);
  for (const [key, ts] of Object.entries(state.sent || {})) {
    if (ts > cutoff) sent.add(key);
    else sentRef.child(key).remove().catch(() => {});
  }
  console.log(`Replaying unsent since: ${new Date(replayFrom).toISOString()}`);
}

/** একবারই পাঠায়; ব্যর্থ হলে ১ মিনিট পর পর আবার চেষ্টা (মোট ৫ বার) */
async function pushOnce(key, ts, send, attempt = 1) {
  if (sent.has(key) || (attempt === 1 && busy.has(key))) return sent.has(key);
  busy.add(key);
  let ok = false;
  try {
    ok = await send();
  } catch (err) {
    console.error("Push send failed", key, err);
  }
  if (ok) {
    sent.add(key);
    await sentRef.child(key).set(ts).catch((e) => console.error("Sent mark failed:", e));
  } else if (attempt < 5) {
    setTimeout(() => pushOnce(key, ts, send, attempt + 1), 60 * 1000);
    return false;
  }
  busy.delete(key);
  return ok;
}

const startedAt = Date.now(); // শুধু কলের জন্য
const pushedCalls = new Set();

// ---- ১:১ চ্যাট ----------------------------------------------------------
/** {root}/{uid}/{peerUid}/messages শোনে */
function watchChat(root, userUid) {
  chatDb.ref(`/${root}/${userUid}`).on("child_added", (peerSnap) => {
    const peerUid = peerSnap.key;
    if (peerUid === userUid) return;
    // পুরো ইতিহাস নয়, শুধু না-পাঠানো সময়ের পরের মেসেজ: সার্ভার দ্রুত চালু হয়, মেমরি কম লাগে
    chatDb.ref(`/${root}/${userUid}/${peerUid}/messages`)
      .orderByChild("timestamp").startAt(replayFrom + 1)
      .on("child_added", async (msgSnap) => {
      const message = msgSnap.val();
      // শুধু প্রেরকের কপি পুশ ট্রিগার করে
      if (!message || message.senderUid !== userUid) return;
      if (!(message.timestamp > replayFrom)) return;

      try {
        const sender = (await db.ref(`/${NODE_PROFILES}/${userUid}`).get()).val() || {};
        const senderName = sender.fullName || sender.name || sender.displayName || "Feelivya user";

        let preview = "New message";
        if (message.type === "text" && message.text) preview = message.text;
        else if (message.type === "voice") preview = "Voice message";
        else if (message.type === "image") preview = "Photo";
        else if (message.type === "video") preview = "Video";
        else if (message.type) preview = "Attachment";

        await pushOnce(`msg_${msgSnap.key}`, message.timestamp, () => sendOneSignalPush({
          externalId: peerUid,
          headings: senderName,
          contents: preview,
          priority: 10,
          data: {
            conversationId: [userUid, peerUid].sort().join("_"),
            senderUid: userUid,
            senderName,
            preview,
            messageId: msgSnap.key,
            type: message.type || null,
          },
        }));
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
      if (job.timestamp > replayFrom) {
        const members = (await chatDb.ref(`/${NODE_GROUPS}/${job.groupId}/members`).get()).val() || {};
        const targets = Object.keys(members).filter((uid) => uid !== job.senderUid);
        const preview = job.preview || "New message";
        if (targets.length) {
          const ok = await pushOnce(`grp_${jobSnap.key}`, job.timestamp, () => sendOneSignalPush({
            externalId: targets,
            headings: job.senderName || "Feelivya",
            contents: preview,
            priority: 10,
            data: {
              groupId: job.groupId,
              messageId: jobSnap.key,
              senderUid: job.senderUid,
              senderName: job.senderName || "",
              preview,
              timestamp: job.timestamp,
            },
          }));
          if (!ok) return; // জবটা থেকে যাবে, পরে আবার যাবে
        }
      }
      await jobSnap.ref.remove();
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
    if (!(notif.timestamp > replayFrom)) return;
    try {
      const fromName = notif.fromName || "Someone";
      const { title, body } = describeNotification(notif, fromName);
      await pushOnce(`ntf_${notifSnap.key}`, notif.timestamp, () => sendOneSignalPush({
        externalId: userUid,
        headings: title,
        contents: body,
        data: {
          type: notif.type,
          fromUid: notif.fromUid,
          fromName,
          targetPostId: notif.targetPostId || null,
        },
      }));
    } catch (err) {
      console.error("Notification push send failed", err);
    }
  });

  // ইনকামিং কল
  // কলের id প্রতিবার একই (callerUid_calleeUid) আর ইনবক্স এন্ট্রি মোছা হয় না (0 হয়ে থাকে)।
  // তাই প্রথম কল child_added, পরের সব কল child_changed হয়ে আসে। দুটোই শুনতে হবে।
  const onCallInbox = async (callSnap) => {
    const callId = callSnap.key;
    const inboxTimestamp = callSnap.val();
    // 0 = কল শেষ; ১ মিনিট ছাড় = কলারের ফোনের ঘড়ি একটু পিছিয়ে থাকলেও বাদ না পড়ে
    if (typeof inboxTimestamp === "number" && inboxTimestamp < startedAt - 60 * 1000) return;
    const dedupeKey = `${callId}_${inboxTimestamp}`;
    if (pushedCalls.has(dedupeKey)) return;
    pushedCalls.add(dedupeKey);
    if (pushedCalls.size > 5000) pushedCalls.clear();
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
  };
  const inbox = db.ref(`/${NODE_CALL_INBOX}/${userUid}`);
  inbox.on("child_added", onCallInbox);
  inbox.on("child_changed", onCallInbox);
}

const notifiedCallIds = new Set();
const TERMINAL = new Set(["rejected", "cancelled", "timeout", "failed", "ended", "busy"]);

/** কল শেষ হলে দুই পক্ষকেই "Call ended" পুশ দেয় */
function watchCalls() {
  db.ref(`/${NODE_CALLS}`).on("child_changed", async (callSnap) => {
    try {
      const callId = callSnap.key;
      const call = callSnap.val();
      if (!call) return;
      if (!TERMINAL.has(call.status)) {
        notifiedCallIds.delete(callId); // একই id তে নতুন কল শুরু হয়েছে
        return;
      }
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
      include_aliases: { external_id: [].concat(externalId) },
      target_channel: "push",
      headings: { en: headings },
      contents: { en: contents },
      data,
      ttl: ttl || TTL_DEFAULT,
      ...(priority ? { priority } : {}),
    }),
  });
  const body = await res.json().catch(() => ({}));
  // ডিভাইস না পেলে OneSignal id দেয় না, সেটাও ব্যর্থ ধরা হবে
  if (!res.ok || !body.id) {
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
  await loadState();
  watchCalls();
  watchGroupQueue();
  db.ref(`/${NODE_PROFILES}`).on("child_added", (userSnap) => watchUser(userSnap.key));
  console.log("Feelivya OneSignal push server running.");
})();


