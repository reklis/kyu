import { Client } from '@stomp/stompjs';

/**
 * Reactive STOMP-over-WebSocket chat client backed by kyu `/topic/` pub/sub.
 */
export class ChatClient {
  status = $state('disconnected'); // 'disconnected' | 'connecting' | 'connected' | 'error'
  serverInfo = $state('');
  error = $state('');
  brokerUrl = $state('ws://127.0.0.1:61613/stomp');
  username = $state(`user-${Math.floor(1000 + Math.random() * 9000)}`);
  rooms = $state(['general', 'random', 'dev']);
  activeRoom = $state('general');
  messagesByRoom = $state({ general: [], random: [], dev: [] });

  #client = null;
  #subscription = null;
  #clientId = crypto.randomUUID?.() ?? String(Math.random());

  get activeMessages() {
    return this.messagesByRoom[this.activeRoom] ?? [];
  }

  get activeDestination() {
    return `/topic/chat-${this.activeRoom}`;
  }

  connect() {
    if (this.#client) {
      this.disconnect();
    }
    this.status = 'connecting';
    this.error = '';

    const client = new Client({
      brokerURL: this.brokerUrl,
      connectHeaders: { host: 'localhost' },
      heartbeatIncoming: 10_000,
      heartbeatOutgoing: 10_000,
      reconnectDelay: 2_000,
      onConnect: (frame) => {
        this.status = 'connected';
        this.serverInfo = frame.headers.server ?? 'STOMP 1.2';
        this.error = '';
        this.#subscribeRoom(this.activeRoom);
      },
      onStompError: (frame) => {
        this.status = 'error';
        this.error = frame.headers.message || 'STOMP protocol error';
      },
      onWebSocketError: () => {
        this.status = 'error';
        this.error = `Unable to reach ${this.brokerUrl}`;
      },
      onWebSocketClose: () => {
        if (this.status === 'connected') {
          this.status = 'disconnected';
        }
        this.#subscription = null;
      },
    });

    this.#client = client;
    client.activate();
  }

  disconnect() {
    if (this.#client?.connected) {
      this.#publishSystem(this.activeRoom, `${this.username} left #${this.activeRoom}`);
    }
    this.#subscription?.unsubscribe();
    this.#subscription = null;
    this.#client?.deactivate();
    this.#client = null;
    this.status = 'disconnected';
    this.serverInfo = '';
  }

  switchRoom(room) {
    const clean = room.trim().toLowerCase().replace(/[^a-z0-9-_]/g, '');
    if (!clean) return;
    if (!this.rooms.includes(clean)) {
      this.rooms = [...this.rooms, clean];
      this.messagesByRoom[clean] = [];
    }
    if (clean === this.activeRoom) return;

    if (this.#client?.connected) {
      this.#publishSystem(this.activeRoom, `${this.username} left #${this.activeRoom}`);
    }
    this.activeRoom = clean;
    if (this.#client?.connected) {
      this.#subscribeRoom(clean);
    }
  }

  sendMessage(text) {
    const body = text.trim();
    if (!body || !this.#client?.connected) return false;

    const payload = JSON.stringify({
      kind: 'chat',
      user: this.username,
      clientId: this.#clientId,
      text: body,
      sentAt: performance.now(),
      time: new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }),
    });

    this.#client.publish({
      destination: this.activeDestination,
      body: payload,
      headers: { 'content-type': 'application/json' },
    });
    return true;
  }

  #publishSystem(room, text) {
    if (!this.#client?.connected) return;
    this.#client.publish({
      destination: `/topic/chat-${room}`,
      body: JSON.stringify({
        kind: 'system',
        text,
        time: new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }),
      }),
      headers: { 'content-type': 'application/json' },
    });
  }

  #subscribeRoom(room) {
    this.#subscription?.unsubscribe();
    if (!this.messagesByRoom[room]) {
      this.messagesByRoom[room] = [];
    }
    const destination = `/topic/chat-${room}`;
    this.#subscription = this.#client.subscribe(destination, (frame) => {
      let data;
      try {
        data = JSON.parse(frame.body);
      } catch {
        data = {
          kind: 'chat',
          user: 'external',
          text: frame.body,
          time: new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }),
        };
      }
      const isSelf = data.clientId === this.#clientId;
      const rttMs = isSelf && typeof data.sentAt === 'number'
        ? Math.max(0, performance.now() - data.sentAt)
        : null;

      this.messagesByRoom[room] = [
        ...this.messagesByRoom[room],
        {
          id: frame.headers['message-id'] ?? crypto.randomUUID?.() ?? String(Math.random()),
          kind: data.kind ?? 'chat',
          user: data.user ?? 'anonymous',
          text: data.text ?? '',
          time: data.time ?? '',
          isSelf,
          rttMs,
        },
      ];
    });
    this.#publishSystem(room, `${this.username} joined #${room}`);
  }
}
