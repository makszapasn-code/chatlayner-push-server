const express = require("express");
const admin = require("firebase-admin");
const firebaseApp = require("firebase-admin/app");
const { getDatabase } = require("firebase-admin/database");
const { getMessaging } = require("firebase-admin/messaging");

const app = express();
const PORT = process.env.PORT || 3000;

if (!process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {
  console.error("Ошибка: не задана переменная окружения FIREBASE_SERVICE_ACCOUNT_JSON");
  process.exit(1);
}

const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
const databaseURL =
  process.env.FIREBASE_DATABASE_URL ||
  (serviceAccount.project_id
    ? `https://${serviceAccount.project_id}-default-rtdb.firebaseio.com`
    : undefined);

const certFn =
  (admin.credential && typeof admin.credential.cert === "function" && admin.credential.cert) ||
  (firebaseApp.credential && typeof firebaseApp.credential.cert === "function" && firebaseApp.credential.cert) ||
  (typeof firebaseApp.cert === "function" && firebaseApp.cert);

if (!certFn) {
  console.error("firebase-admin keys:", Object.keys(admin));
  console.error("firebase-admin/app keys:", Object.keys(firebaseApp));
  throw new Error("Не удалось найти функцию cert в firebase-admin");
}

const firebaseAppInstance = admin.initializeApp({
  credential: certFn(serviceAccount),
  ...(databaseURL ? { databaseURL } : {})
});

const db =
  typeof getDatabase === "function"
    ? getDatabase(firebaseAppInstance)
    : admin.database();

const messaging =
  typeof getMessaging === "function"
    ? getMessaging(firebaseAppInstance)
    : admin.messaging();

const startedAt = Date.now();

function isRecentEvent(data, fallbackMs = 15000) {
  const ts = data && (data.timestamp || data.createdAt || data.sentAt);
  if (typeof ts === "number") {
    return ts >= startedAt - 5000;
  }
  return Date.now() - startedAt >= fallbackMs;
}

// 1. Входящий личный звонок: calls/direct_{targetId}/offer
function listenDirectCalls() {
  db.ref("calls").on("child_added", async (callSnap) => {
    const key = callSnap.key || "";
    if (!key.startsWith("direct_")) return;
    const targetId = key.slice("direct_".length);
    if (!targetId) return;

    const offerSnap = callSnap.child("offer");
    if (offerSnap.exists()) {
      await sendDirectCallPush(targetId, offerSnap.val());
    }
  });

  db.ref("calls").on("child_changed", async (callSnap) => {
    const key = callSnap.key || "";
    if (!key.startsWith("direct_")) return;
    const targetId = key.slice("direct_".length);
    if (!targetId) return;

    const offerSnap = callSnap.child("offer");
    if (offerSnap.exists()) {
      await sendDirectCallPush(targetId, offerSnap.val());
    }
  });
}

const processedDirectOffers = new Set();

async function sendDirectCallPush(targetId, offer) {
  if (!offer || !targetId) return;

  const dedupKey = `direct_${targetId}_${offer.callerId || ""}_${offer.replyCallKey || ""}_${offer.sdp ? offer.sdp.length : ""}_${offer.withVideo}`;
  if (processedDirectOffers.has(dedupKey)) return;
  processedDirectOffers.add(dedupKey);
  if (processedDirectOffers.size > 500) {
    const first = processedDirectOffers.values().next().value;
    processedDirectOffers.delete(first);
  }

  console.log(`[DIRECT CALL] Получен offer для ${targetId} от ${offer.callerId || "unknown"}`);

  const tokenSnap = await db.ref(`users/${targetId}/fcmToken`).get();
  const fcmToken = tokenSnap.val();
  if (!fcmToken) {
    console.log(`[DIRECT CALL] У пользователя ${targetId} нет fcmToken`);
    return;
  }

  try {
    const res = await messaging.send({
      token: fcmToken,
      notification: {
        title: offer.withVideo ? "Входящий видеозвонок" : "Входящий аудиозвонок",
        body: `Звонит ${offer.callerName || offer.callerId}`
      },
      data: {
        type: "incoming_call",
        callerId: String(offer.callerId || ""),
        callerName: String(offer.callerName || ""),
        withVideo: String(!!offer.withVideo),
        replyCallKey: String(offer.replyCallKey || "")
      },
      android: {
        priority: "high",
        notification: {
          channelId: "calls_channel",
          priority: "high"
        }
      }
    });
    console.log(`[DIRECT CALL] Пуш отправлен на ${targetId}:`, res);
  } catch (err) {
    console.error(`[DIRECT CALL] Ошибка отправки пуша на ${targetId}:`, err);
  }
}

// 2. Новое личное сообщение: dms/{pairKey}/messages/{msgId}
const processedMessages = new Set();

function listenDmMessages() {
  db.ref("dms").on("child_added", (dmSnap) => {
    const pairKey = dmSnap.key;
    if (!pairKey) return;

    dmSnap.child("messages").ref.on("child_added", async (msgSnap) => {
      const msg = msgSnap.val();
      const msgId = msgSnap.key;
      if (!msg || !msg.senderId || !msgId) return;
      if (!isRecentEvent(msg)) return;

      const dedupKey = `${pairKey}_${msgId}`;
      if (processedMessages.has(dedupKey)) return;
      processedMessages.add(dedupKey);
      if (processedMessages.size > 1000) {
        const first = processedMessages.values().next().value;
        processedMessages.delete(first);
      }

      const parts = pairKey.split("_");
      const recipientId = parts.find((id) => id && id !== msg.senderId);
      if (!recipientId) return;

      const tokenSnap = await db.ref(`users/${recipientId}/fcmToken`).get();
      const fcmToken = tokenSnap.val();
      if (!fcmToken) {
        console.log(`[DM] У пользователя ${recipientId} нет fcmToken`);
        return;
      }

      try {
        const res = await messaging.send({
          token: fcmToken,
          notification: {
            title: msg.author || msg.senderId,
            body: msg.text || msg.fileName || "Новое сообщение"
          },
          data: {
            type: "chat_message",
            senderId: String(msg.senderId),
            chatId: `dm_${pairKey}`
          },
          android: {
            priority: "high"
          }
        });
        console.log(`[DM] Пуш отправлен на ${recipientId}:`, res);
      } catch (err) {
        console.error(`[DM] Ошибка отправки пуша на ${recipientId}:`, err);
      }
    });
  });
}

// 3. Звонок в комнате: calls/room_{roomId}/offer
const processedRoomOffers = new Set();

async function handleRoomOffer(roomKey, offer) {
  if (!offer || !offer.callerId) return;

  const dedupKey = `${roomKey}_${offer.callerId}_${offer.replyCallKey || ""}_${offer.sdp ? offer.sdp.length : ""}_${offer.withVideo}`;
  if (processedRoomOffers.has(dedupKey)) return;
  processedRoomOffers.add(dedupKey);
  if (processedRoomOffers.size > 500) {
    const first = processedRoomOffers.values().next().value;
    processedRoomOffers.delete(first);
  }

  console.log(`[ROOM CALL] Получен offer в ${roomKey} от ${offer.callerId}`);

  const callerId = String(offer.callerId);
  const usersSnap = await db.ref("users").get();
  const usersVal = usersSnap.val() || {};

  const tokens = Object.entries(usersVal)
    .filter(([uid, u]) => uid && uid !== callerId && u && typeof u.fcmToken === "string" && u.fcmToken.trim())
    .map(([, u]) => u.fcmToken.trim());

  if (!tokens.length) {
    console.log(`[ROOM CALL] Нет токенов получателей для ${roomKey}`);
    return;
  }

  try {
    const res = await messaging.sendEachForMulticast({
      tokens,
      notification: {
        title: offer.withVideo ? "Входящий видеозвонок" : "Входящий аудиозвонок",
        body: `Звонит ${offer.callerName || callerId}`
      },
      data: {
        type: "incoming_call",
        callerId,
        callerName: String(offer.callerName || ""),
        withVideo: String(!!offer.withVideo),
        replyCallKey: String(offer.replyCallKey || "")
      },
      android: {
        priority: "high",
        notification: {
          channelId: "calls_channel",
          priority: "high"
        }
      }
    });
    console.log(`[ROOM CALL] Отправлено ${res.successCount} пушей, ошибок: ${res.failureCount}`);
  } catch (err) {
    console.error(`[ROOM CALL] Ошибка отправки пушей для ${roomKey}:`, err);
  }
}

function listenRoomCalls() {
  db.ref("calls").on("child_added", async (callSnap) => {
    const key = callSnap.key || "";
    if (!key.startsWith("room_")) return;
    const offerSnap = callSnap.child("offer");
    if (offerSnap.exists()) {
      await handleRoomOffer(key, offerSnap.val());
    }
  });

  db.ref("calls").on("child_changed", async (callSnap) => {
    const key = callSnap.key || "";
    if (!key.startsWith("room_")) return;
    const offerSnap = callSnap.child("offer");
    if (offerSnap.exists()) {
      await handleRoomOffer(key, offerSnap.val());
    }
  });
}

listenDirectCalls();
listenDmMessages();
listenRoomCalls();

app.get("/", (req, res) => {
  res.status(200).send("ChatLayner push server is running");
});

app.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
});
