<script>
  import { onDestroy } from 'svelte';
  import { ChatClient } from '#lib/stomp.svelte.js';

  const chat = new ChatClient();
  let draft = $state('');
  let newRoom = $state('');
  let feedEl = $state(null);

  $effect(() => {
    // Auto-scroll when messages arrive in the active room.
    chat.activeMessages.length;
    if (feedEl) {
      feedEl.scrollTop = feedEl.scrollHeight;
    }
  });

  onDestroy(() => chat.disconnect());

  function onSend(e) {
    e.preventDefault();
    if (chat.sendMessage(draft)) {
      draft = '';
    }
  }

  function onAddRoom(e) {
    e.preventDefault();
    if (newRoom.trim()) {
      chat.switchRoom(newRoom);
      newRoom = '';
    }
  }

  function toggleConnection() {
    if (chat.status === 'connected' || chat.status === 'connecting') {
      chat.disconnect();
    } else {
      chat.connect();
    }
  }
</script>

<div class="shell">
  <aside class="sidebar">
    <div class="brand">
      <span class="logo">kyu</span>
      <span class="subtitle">STOMP 1.2 WebSocket Chat</span>
    </div>

    <section class="panel">
      <label class="field">
        <span>Broker WebSocket URL</span>
        <input
          type="text"
          bind:value={chat.brokerUrl}
          disabled={chat.status === 'connected' || chat.status === 'connecting'}
          placeholder="ws://127.0.0.1:61613/stomp"
        />
      </label>

      <label class="field">
        <span>Username</span>
        <input
          type="text"
          bind:value={chat.username}
          disabled={chat.status === 'connected'}
          placeholder="alice"
        />
      </label>

      <button
        class="btn"
        class:disconnect={chat.status === 'connected' || chat.status === 'connecting'}
        onclick={toggleConnection}
      >
        {#if chat.status === 'connected'}
          Disconnect
        {:else if chat.status === 'connecting'}
          Connecting…
        {:else}
          Connect
        {/if}
      </button>

      <div class="status-row">
        <span class="dot {chat.status}"></span>
        <span class="status-text">
          {#if chat.status === 'connected'}
            Connected ({chat.serverInfo})
          {:else if chat.status === 'connecting'}
            Connecting…
          {:else if chat.status === 'error'}
            Error
          {:else}
            Disconnected
          {/if}
        </span>
      </div>
      {#if chat.error}
        <p class="error-msg">{chat.error}</p>
      {/if}
    </section>

    <section class="rooms">
      <h2>Topics</h2>
      <ul>
        {#each chat.rooms as room}
          <li>
            <button
              class="room-btn"
              class:active={chat.activeRoom === room}
              onclick={() => chat.switchRoom(room)}
            >
              <span># {room}</span>
              {#if (chat.messagesByRoom[room]?.length ?? 0) > 0}
                <span class="count">{chat.messagesByRoom[room].length}</span>
              {/if}
            </button>
          </li>
        {/each}
      </ul>

      <form class="add-room" onsubmit={onAddRoom}>
        <input type="text" bind:value={newRoom} placeholder="new room…" />
        <button type="submit">+</button>
      </form>
    </section>
  </aside>

  <main class="chat">
    <header class="chat-header">
      <div>
        <h1>#{chat.activeRoom}</h1>
        <code>{chat.activeDestination}</code>
      </div>
      <span class="hint">Open two tabs to see live pub/sub fanout</span>
    </header>

    <div class="feed" bind:this={feedEl}>
      {#if chat.activeMessages.length === 0}
        <div class="empty">
          {#if chat.status === 'connected'}
            No messages in <strong>#{chat.activeRoom}</strong> yet. Say hi!
          {:else}
            Start <code>kyu-server</code> and click <strong>Connect</strong> to start chatting.
          {/if}
        </div>
      {/if}

      {#each chat.activeMessages as msg (msg.id)}
        {#if msg.kind === 'system'}
          <div class="system-msg">
            <span>{msg.text}</span>
            <time>{msg.time}</time>
          </div>
        {:else}
          <div class="msg" class:self={msg.isSelf}>
            <div class="meta">
              <strong>{msg.user}</strong>
              <time>{msg.time}</time>
              {#if msg.rttMs !== null}
                <span class="rtt">{msg.rttMs.toFixed(1)} ms RTT</span>
              {/if}
            </div>
            <div class="bubble">{msg.text}</div>
          </div>
        {/if}
      {/each}
    </div>

    <form class="composer" onsubmit={onSend}>
      <input
        type="text"
        bind:value={draft}
        disabled={chat.status !== 'connected'}
        placeholder={chat.status === 'connected'
          ? `Message #${chat.activeRoom}…`
          : 'Connect to send messages'}
      />
      <button type="submit" disabled={chat.status !== 'connected' || !draft.trim()}>
        Send
      </button>
    </form>
  </main>
</div>

<style>
  :global(*) {
    box-sizing: border-box;
  }
  :global(body) {
    margin: 0;
    background: #0d1117;
    color: #e6edf3;
    font-family: system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
  }

  .shell {
    display: grid;
    grid-template-columns: 280px 1fr;
    height: 100vh;
  }

  .sidebar {
    background: #161b22;
    border-right: 1px solid #30363d;
    display: flex;
    flex-direction: column;
    padding: 1rem;
    gap: 1.25rem;
    overflow-y: auto;
  }

  .brand {
    display: flex;
    flex-direction: column;
    gap: 0.15rem;
  }
  .logo {
    font-size: 1.4rem;
    font-weight: 800;
    letter-spacing: -0.02em;
    color: #58a6ff;
  }
  .subtitle {
    font-size: 0.78rem;
    color: #8b949e;
  }

  .panel {
    display: flex;
    flex-direction: column;
    gap: 0.65rem;
    padding-bottom: 1rem;
    border-bottom: 1px solid #30363d;
  }

  .field {
    display: flex;
    flex-direction: column;
    gap: 0.25rem;
    font-size: 0.78rem;
    color: #8b949e;
  }

  input {
    background: #0d1117;
    border: 1px solid #30363d;
    border-radius: 6px;
    color: #e6edf3;
    padding: 0.45rem 0.6rem;
    font-size: 0.88rem;
  }
  input:focus {
    outline: none;
    border-color: #58a6ff;
  }
  input:disabled {
    opacity: 0.6;
  }

  .btn {
    background: #238636;
    color: #fff;
    border: none;
    border-radius: 6px;
    padding: 0.55rem 0.8rem;
    font-weight: 600;
    cursor: pointer;
  }
  .btn:hover {
    background: #2ea043;
  }
  .btn.disconnect {
    background: #da3633;
  }
  .btn.disconnect:hover {
    background: #f85149;
  }

  .status-row {
    display: flex;
    align-items: center;
    gap: 0.45rem;
    font-size: 0.8rem;
    color: #8b949e;
  }
  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: #6e7681;
  }
  .dot.connected {
    background: #3fb950;
  }
  .dot.connecting {
    background: #d29922;
  }
  .dot.error {
    background: #f85149;
  }
  .error-msg {
    margin: 0;
    font-size: 0.78rem;
    color: #f85149;
  }

  .rooms h2 {
    margin: 0 0 0.5rem;
    font-size: 0.75rem;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: #8b949e;
  }
  .rooms ul {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 0.25rem;
  }
  .room-btn {
    width: 100%;
    display: flex;
    justify-content: space-between;
    align-items: center;
    background: transparent;
    border: none;
    border-radius: 6px;
    color: #c9d1d9;
    padding: 0.45rem 0.6rem;
    font-size: 0.9rem;
    cursor: pointer;
    text-align: left;
  }
  .room-btn:hover {
    background: #21262d;
  }
  .room-btn.active {
    background: #1f6feb33;
    color: #58a6ff;
    font-weight: 600;
  }
  .count {
    font-size: 0.72rem;
    background: #30363d;
    color: #c9d1d9;
    border-radius: 999px;
    padding: 0.1rem 0.45rem;
  }

  .add-room {
    display: flex;
    gap: 0.35rem;
    margin-top: 0.6rem;
  }
  .add-room input {
    flex: 1;
    min-width: 0;
  }
  .add-room button {
    background: #21262d;
    color: #e6edf3;
    border: 1px solid #30363d;
    border-radius: 6px;
    padding: 0 0.65rem;
    cursor: pointer;
  }

  .chat {
    display: flex;
    flex-direction: column;
    height: 100vh;
    min-width: 0;
  }

  .chat-header {
    padding: 0.9rem 1.25rem;
    border-bottom: 1px solid #30363d;
    display: flex;
    justify-content: space-between;
    align-items: center;
    background: #161b22;
  }
  .chat-header h1 {
    margin: 0;
    font-size: 1.05rem;
  }
  .chat-header code {
    font-size: 0.75rem;
    color: #8b949e;
  }
  .hint {
    font-size: 0.78rem;
    color: #8b949e;
  }

  .feed {
    flex: 1;
    overflow-y: auto;
    padding: 1.25rem;
    display: flex;
    flex-direction: column;
    gap: 0.75rem;
  }

  .empty {
    margin: auto;
    color: #8b949e;
    font-size: 0.92rem;
    text-align: center;
  }

  .system-msg {
    display: flex;
    justify-content: center;
    gap: 0.5rem;
    font-size: 0.78rem;
    color: #8b949e;
  }

  .msg {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    max-width: 72%;
  }
  .msg.self {
    align-self: flex-end;
    align-items: flex-end;
  }

  .meta {
    display: flex;
    align-items: center;
    gap: 0.45rem;
    font-size: 0.75rem;
    color: #8b949e;
    margin-bottom: 0.2rem;
  }
  .rtt {
    color: #3fb950;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 0.7rem;
  }

  .bubble {
    background: #21262d;
    border: 1px solid #30363d;
    padding: 0.55rem 0.85rem;
    border-radius: 12px;
    line-height: 1.4;
    word-break: break-word;
  }
  .msg.self .bubble {
    background: #1f6feb;
    border-color: #388bfd;
    color: #fff;
  }

  .composer {
    display: flex;
    gap: 0.5rem;
    padding: 0.9rem 1.25rem;
    border-top: 1px solid #30363d;
    background: #161b22;
  }
  .composer input {
    flex: 1;
    padding: 0.6rem 0.8rem;
  }
  .composer button {
    background: #1f6feb;
    color: #fff;
    border: none;
    border-radius: 6px;
    padding: 0 1.2rem;
    font-weight: 600;
    cursor: pointer;
  }
  .composer button:disabled {
    opacity: 0.45;
    cursor: not-allowed;
  }

  @media (max-width: 720px) {
    .shell {
      grid-template-columns: 1fr;
      grid-template-rows: auto 1fr;
    }
    .sidebar {
      border-right: none;
      border-bottom: 1px solid #30363d;
    }
  }
</style>
