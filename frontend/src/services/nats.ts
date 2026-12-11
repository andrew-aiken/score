import { create } from "zustand";
import {
  connect,
  StringCodec,
  jwtAuthenticator,
  AckPolicy,
  DeliverPolicy,
  JsHeaders,
  createInbox,
  isHeartbeatMsg,
  nanos,
  nuid,
} from "nats.ws";
import type {
  NatsConnection,
  JetStreamClient,
  JetStreamManager,
  Msg,
  Subscription,
} from "nats.ws";
import type { ConnectionStatus, NatsMessage } from "../types";
import {
  getCredentials,
  clearCredentials,
  isTokenExpired,
  getTeamIdFromJwt,
} from "./auth";
import { getConfig } from "./api";

function redirectToLogin(): void {
  window.location.href = "/login";
}

// NATS runs as a separate websocket service.
// If the server wasn't started with a public NATS URL, fall back to it shares a host with the page.
const wsProtocol = window.location.protocol === "https:" ? "wss:" : "ws:";
const FALLBACK_NATS_URL = `${wsProtocol}//${window.location.hostname}:8080`;

// Cached across calls (e.g. reconnects) so GET /api/config is only fetched once per page load.
let natsUrlPromise: Promise<string> | null = null;
function resolveNatsUrl(): Promise<string> {
  if (!natsUrlPromise) {
    natsUrlPromise = getConfig()
      .then((config) => config.natsUrl || FALLBACK_NATS_URL)
      .catch(() => FALLBACK_NATS_URL);
  }
  return natsUrlPromise;
}

const sc = StringCodec();

// How often the server sends idle heartbeats on the results feed; three missed heartbeats restart the feed
const HEARTBEAT_MS = 5_000;
// How long the server keeps a feed's consumer after its subscriber goes away
const INACTIVE_THRESHOLD_MS = 30_000;

interface DeliveryInfo {
  streamSeq: number;
  deliverySeq: number;
  timestampNanos: number;
}

// parseAckSubject reads the JetStream metadata from a pushed message's reply subject:
// $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<dseq>.<ts>.<pending> or the 12-token form with domain and account hash
function parseAckSubject(reply: string | undefined): DeliveryInfo | null {
  const tokens = reply?.split(".") ?? [];
  if (tokens[0] !== "$JS" || tokens[1] !== "ACK") {
    return null;
  }

  const offset = tokens.length === 9 ? 5 : tokens.length >= 12 ? 7 : -1;
  if (offset === -1) {
    return null;
  }

  return {
    streamSeq: Number(tokens[offset]),
    deliverySeq: Number(tokens[offset + 1]),
    timestampNanos: Number(tokens[offset + 2]),
  };
}

interface ResultsFeed {
  stop: () => void;
}

// startResultsFeed pushes the stream's messages for subject to this connection's own inbox.
// Users hold no pull or delete rights, so the consumer is push-based and removed by the server once unsubscribed.
// Like an ordered consumer, it is recreated from the last seen stream sequence on a gap or missed heartbeats.
async function startResultsFeed(
  nc: NatsConnection,
  inboxPrefix: string,
  jsm: JetStreamManager,
  stream: string,
  subject: string,
  deliverPolicy: DeliverPolicy | undefined,
  onMessage: (msg: Msg, info: DeliveryInfo) => void,
): Promise<ResultsFeed> {
  let stopped = false;
  let sub: Subscription | null = null;
  let lastStreamSeq = 0;
  let lastDeliverySeq = 0;
  let lastActivity = Date.now();

  const consume = async (current: Subscription) => {
    for await (const msg of current) {
      lastActivity = Date.now();

      if (isHeartbeatMsg(msg)) {
        // The server reports the last delivery it sent; a mismatch means messages were lost
        const lastSent = Number(msg.headers?.get(JsHeaders.LastConsumerSeqHdr) || 0);
        if (lastSent !== lastDeliverySeq) {
          restart();
        }
        continue;
      }

      const info = parseAckSubject(msg.reply);
      if (!info) {
        continue;
      }
      if (info.deliverySeq !== lastDeliverySeq + 1) {
        restart();
        break;
      }

      lastDeliverySeq = info.deliverySeq;
      lastStreamSeq = info.streamSeq;
      onMessage(msg, info);
    }
  };

  const start = async () => {
    sub?.unsubscribe();
    lastDeliverySeq = 0;
    lastActivity = Date.now();

    // Subscribe before creating the consumer so no deliveries are missed
    const deliver = createInbox(inboxPrefix);
    const current = nc.subscribe(deliver);
    sub = current;
    void consume(current);

    // A single string filter with a name keeps the request on
    // $JS.API.CONSUMER.CREATE.<stream>.<name>.<filter>, which matches the team JWT
    // pub allow ($JS.API.CONSUMER.CREATE.results.*.results.<team>.>)
    await jsm.consumers.add(stream, {
      name: nuid.next(),
      filter_subject: subject,
      deliver_subject: deliver,
      ack_policy: AckPolicy.None,
      idle_heartbeat: nanos(HEARTBEAT_MS),
      inactive_threshold: nanos(INACTIVE_THRESHOLD_MS),
      mem_storage: true,
      num_replicas: 1,
      ...(lastStreamSeq > 0
        ? { deliver_policy: DeliverPolicy.StartSequence, opt_start_seq: lastStreamSeq + 1 }
        : deliverPolicy !== undefined
          ? { deliver_policy: deliverPolicy }
          : {}),
    });
  };

  const restart = () => {
    if (stopped) return;
    console.log(`[JetStream] Restarting ${subject} feed after stream seq ${lastStreamSeq}`);
    start().catch((err) => {
      console.error("[JetStream] Failed to restart results feed:", err);
    });
  };

  const watchdog = setInterval(() => {
    if (Date.now() - lastActivity > 3 * HEARTBEAT_MS) {
      restart();
    }
  }, HEARTBEAT_MS);

  const stop = () => {
    stopped = true;
    clearInterval(watchdog);
    sub?.unsubscribe();
    sub = null;
  };

  try {
    await start();
  } catch (err) {
    stop();
    throw err;
  }

  return { stop };
}

interface NatsState {
  status: ConnectionStatus;
  messages: NatsMessage[];
  error: string | null;
  subscribedSubject: string | null;
  connect: () => Promise<void>;
  disconnect: () => Promise<void>;
  subscribeToStream: (
    subject: string,
    opts?: { deliverPolicy?: DeliverPolicy },
  ) => Promise<void>;
  clearMessages: () => void;
  getSubscribedSubjects: () => string[];
  getKvValue: (bucket: string, key: string) => Promise<string | null>;
  putKvValue: (bucket: string, key: string, value: string) => Promise<void>;
}

// Store connection references outside of Zustand state (non-serializable)
let connection: NatsConnection | null = null;
let jetstream: JetStreamClient | null = null;
let resultsFeed: ResultsFeed | null = null;
// JWT the live connection was authenticated with, so we can detect a user switch
let connectedJwt: string | null = null;
// Inbox prefix of the live connection; the user JWT only allows subscribing under _INBOX.<team>.>
let connectionInboxPrefix = "";

export const useNatsStore = create<NatsState>((set, get) => ({
  status: "disconnected",
  messages: [],
  error: null,
  subscribedSubject: null,

  connect: async () => {
    // Get credentials from auth service
    const creds = getCredentials();
    if (!creds) {
      console.log("No credentials found, redirecting to login");
      redirectToLogin();
      return;
    }

    if (connection && connectedJwt === creds.jwt) {
      return;
    }

    if (connection) {
      // A different user has logged in since this connection was opened
      console.log("Credentials changed, reconnecting to NATS");
      await get().disconnect();
    }

    set({ status: "connecting", error: null, messages: [] });

    // Check if JWT is expired
    if (isTokenExpired(creds.jwt)) {
      console.log("JWT expired, redirecting to login");
      clearCredentials();
      redirectToLogin();
      return;
    }

    // Get team ID from JWT
    const teamId = getTeamIdFromJwt(creds.jwt);
    if (!teamId) {
      console.log("No team ID in JWT, redirecting to login");
      clearCredentials();
      redirectToLogin();
      return;
    }
    // The "observer" role isn't a real team - it's granted read access to
    // every team's results, so its subject must be the wildcard rather than
    // the literal (and non-existent) "results.observer.>".
    const subject = teamId === "observer" ? "results.>" : `results.${teamId}.>`;

    try {
      const encoder = new TextEncoder();
      const natsUrl = await resolveNatsUrl();
      const inboxPrefix = "_INBOX." + teamId + "." + crypto.randomUUID();
      connection = await connect({
        authenticator: jwtAuthenticator(creds.jwt, encoder.encode(creds.seed)),
        inboxPrefix,
        servers: natsUrl,
      });
      connectedJwt = creds.jwt;
      connectionInboxPrefix = inboxPrefix;

      set({ status: "connected" });
      console.log("Connected to NATS");

      // Get JetStream context
      jetstream = connection.jetstream();
      console.log("JetStream context created");

      // Monitor connection status
      const done = connection.closed();
      done.then((err) => {
        set({ status: "disconnected" });
        connection = null;
        jetstream = null;
        connectedJwt = null;
        console.log("NATS connection closed");

        // If closed due to auth error, clear credentials and redirect to login
        if (
          err &&
          (err.message?.includes("authorization") ||
            err.message?.includes("auth"))
        ) {
          console.log(
            "Connection closed due to auth error, redirecting to login",
          );
          clearCredentials();
          redirectToLogin();
        }
      });

      // Auto-subscribe to stream with history
      await get().subscribeToStream(subject);
    } catch (err) {
      const errorMessage =
        err instanceof Error ? err.message : "Failed to connect";

      // Check if this is an auth error
      if (
        errorMessage.includes("authorization") ||
        errorMessage.includes("auth")
      ) {
        console.log(
          "Auth error during connect, clearing credentials and redirecting to login",
        );
        clearCredentials();
        redirectToLogin();
        return;
      }

      set({
        status: "error",
        error: errorMessage,
      });
      console.error("Failed to connect to NATS:", err);
      throw err;
    }
  },

  disconnect: async () => {
    if (!connection) return;

    // Stop consuming messages from JetStream
    if (resultsFeed) {
      resultsFeed.stop();
      resultsFeed = null;
      set({ subscribedSubject: null });
    }

    await connection.drain();
    connection = null;
    jetstream = null;
    connectedJwt = null;
    set({ status: "disconnected" });
  },

  subscribeToStream: async (
    subject: string,
    opts?: { deliverPolicy?: DeliverPolicy },
  ) => {
    if (!connection || !jetstream) {
      throw new Error("Not connected to NATS");
    }

    if (resultsFeed) {
      console.log("Already subscribed, stopping first...");
      resultsFeed.stop();
      resultsFeed = null;
    }

    try {
      const deliverPolicy = opts?.deliverPolicy;
      const replayLabel =
        deliverPolicy === DeliverPolicy.LastPerSubject
          ? "last message per subject only"
          : deliverPolicy === DeliverPolicy.New
            ? "new messages only"
            : deliverPolicy === DeliverPolicy.Last
              ? "from last stream message"
              : "with history";
      console.log(`Subscribing to JetStream: ${subject} (${replayLabel})`);

      // Find the stream that contains this subject
      const jsm = await connection.jetstreamManager();
      const streamName = await jsm.streams.find(subject);

      // Replay depends on deliver_policy
      resultsFeed = await startResultsFeed(
        connection,
        connectionInboxPrefix,
        jsm,
        streamName,
        subject,
        deliverPolicy,
        (msg, info) => {
          try {
            const payload = sc.decode(msg.data);
            const timestamp = info.timestampNanos
              ? new Date(info.timestampNanos / 1_000_000)
              : new Date();

            console.log(
              `[JetStream] ${msg.subject} (seq: ${info.streamSeq}):`,
              payload,
            );

            const natsMessage: NatsMessage = {
              id: `${info.streamSeq || crypto.randomUUID()}`,
              subject: msg.subject,
              payload,
              timestamp,
              sequence: info.streamSeq,
            };

            // Add messages - deduplicate by ID to prevent duplicates
            set((state) => {
              // Check if message already exists
              if (state.messages.some((m) => m.id === natsMessage.id)) {
                return state;
              }
              return {
                messages: [...state.messages, natsMessage].slice(-501), // TODO: Set the limit on how many results that can be shown
              };
            });
          } catch (err) {
            console.error("[JetStream] Error processing message:", err);
          }
        },
      );
      set({ subscribedSubject: subject });

      console.log(`Subscribed to ${subject} - consuming...`);
    } catch (err) {
      console.error("Failed to subscribe to JetStream:", err);
      set({
        error: err instanceof Error ? err.message : "Failed to subscribe",
      });
      throw err;
    }
  },

  clearMessages: () => {
    set({ messages: [] });
  },

  getSubscribedSubjects: () => {
    const { subscribedSubject } = get();
    return subscribedSubject ? [subscribedSubject] : [];
  },

  getKvValue: async (bucket: string, key: string): Promise<string | null> => {
    if (!jetstream) {
      throw new Error("Not connected to NATS");
    }

    try {
      const kv = await jetstream.views.kv(bucket);
      const entry = await kv.get(key);

      if (entry && entry.value) {
        return sc.decode(entry.value);
      }
      return null;
    } catch (err) {
      console.error(`Failed to get KV value ${bucket}/${key}:`, err);
      throw err;
    }
  },

  putKvValue: async (
    bucket: string,
    key: string,
    value: string,
  ): Promise<void> => {
    if (!jetstream) {
      throw new Error("Not connected to NATS");
    }

    try {
      const kv = await jetstream.views.kv(bucket);
      await kv.put(key, sc.encode(value));
      console.log(`Updated KV ${bucket}/${key}`);
    } catch (err) {
      console.error(`Failed to put KV value ${bucket}/${key}:`, err);
      throw err;
    }
  },
}));
