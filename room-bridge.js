/*
 * room-bridge.js — 「みんなの遊び場」ロビー接続ブリッジ
 *
 * index.html（ロビー）で一度だけ接続し、その接続のままゲームを選んで遊ぶための仕組み。
 * ゲームは index の iframe の中で開かれ、このスクリプトが PeerJS の代わりに
 * 親ページ（ロビー）経由の仮想接続を提供する。ゲーム本体のコードは変更不要。
 *
 * URLパラメータ:
 *   roommode=host|guest  … ロビー経由で開かれたときだけ有効（無い場合は何もしない＝単体でも遊べる）
 *   name=名前             … ロビーで入力した名前を各ゲームに引き継ぐ
 */
(function () {
  "use strict";
  var params = new URLSearchParams(location.search);
  var mode = params.get("roommode");
  if (mode !== "host" && mode !== "guest") return;
  var myName = (params.get("name") || "").trim().slice(0, 12);

  // ロビーの名前を各ゲームの名前欄に引き継ぐ（ゲーム側は localStorage から読み込む）
  if (myName) {
    try {
      ["party-host-name", "party-guest-name", "tilt-name", "train-name", "paint-name"]
        .forEach(function (k) { localStorage.setItem(k, myName); });
    } catch (e) {}
  }

  var targetOrigin = /^https?:$/.test(location.protocol) ? location.origin : "*";
  function post(msg) {
    msg.__room = 1;
    try { window.parent.postMessage(msg, targetOrigin); } catch (e) {}
  }

  // ゲーム側の MQTT 中継は使わない（接続はロビー側で一本化する）。
  // ブローカー宛ての WebSocket だけ、つながらないダミーに差し替える。
  var RealWebSocket = window.WebSocket;
  if (RealWebSocket) {
    window.WebSocket = function (url, protocols) {
      if (/shiftr\.io|emqx\.io|hivemq\.com|mosquitto\.org/.test(String(url))) {
        return {
          readyState: 0, binaryType: "blob",
          send: function () {}, close: function () { this.readyState = 3; },
          addEventListener: function () {}, removeEventListener: function () {}
        };
      }
      return protocols ? new RealWebSocket(url, protocols) : new RealWebSocket(url);
    };
  }

  /* ---------- 仮想 Peer / 接続（PeerJS 互換の最小実装） ---------- */
  var hostConns = {};        // ホスト側: guestId -> VirtualConn
  var pendingIncoming = [];  // ホスト側: Peer 生成前に届いた参加
  var pendingData = {};      // 接続が開く前に届いたデータ（相手ID -> [data]）
  var guestConn = null;      // ゲスト側: ホストへの接続
  var currentPeer = null;

  function VirtualConn(peerId) {
    this.peer = peerId;
    this.open = false;
    this._handlers = {};
    this._queue = [];
  }
  VirtualConn.prototype.on = function (ev, cb) {
    (this._handlers[ev] = this._handlers[ev] || []).push(cb);
    return this;
  };
  VirtualConn.prototype._emit = function (ev, arg) {
    (this._handlers[ev] || []).slice().forEach(function (cb) {
      try { cb(arg); } catch (e) {}
    });
  };
  VirtualConn.prototype.send = function (data) {
    if (!this.open) { this._queue.push(data); return; }
    post({ type: "data", to: this.peer, data: data });
  };
  VirtualConn.prototype.close = function () {
    if (!this.open && !this._queue.length) return;
    this.open = false;
    post({ type: "close-conn", to: this.peer });
  };
  VirtualConn.prototype._open = function () {
    if (this.open) return;
    this.open = true;
    this._emit("open");
    var q = this._queue; this._queue = [];
    var self = this;
    q.forEach(function (d) { post({ type: "data", to: self.peer, data: d }); });
    var pd = pendingData[this.peer] || [];
    delete pendingData[this.peer];
    pd.forEach(function (d) { self._emit("data", d); });
  };
  VirtualConn.prototype._deliver = function (data) {
    if (!this.open) {
      (pendingData[this.peer] = pendingData[this.peer] || []).push(data);
      return;
    }
    this._emit("data", data);
  };
  VirtualConn.prototype._remoteClose = function () {
    this.open = false;
    this._emit("close");
  };

  function VirtualPeer(id) {
    this.id = typeof id === "string" ? id : (mode === "host" ? "host" : "guest");
    this.destroyed = false;
    this._handlers = {};
    currentPeer = this;
    var self = this;
    setTimeout(function () { if (!self.destroyed) self._emit("open", self.id); }, 0);
    setTimeout(flushIncoming, 0);
  }
  VirtualPeer.prototype.on = function (ev, cb) {
    (this._handlers[ev] = this._handlers[ev] || []).push(cb);
    if (ev === "connection") setTimeout(flushIncoming, 0);
    return this;
  };
  VirtualPeer.prototype._emit = function (ev, arg) {
    (this._handlers[ev] || []).slice().forEach(function (cb) {
      try { cb(arg); } catch (e) {}
    });
  };
  VirtualPeer.prototype.connect = function () {
    // ゲスト側: 相手は常にロビーのホスト
    guestConn = new VirtualConn("host");
    post({ type: "connect" });
    return guestConn;
  };
  VirtualPeer.prototype.destroy = function () {
    if (this.destroyed) return;
    this.destroyed = true;
    post({ type: "peer-destroy" });
  };
  VirtualPeer.prototype.reconnect = function () {};
  window.Peer = VirtualPeer;

  function flushIncoming() {
    if (mode !== "host" || !currentPeer || currentPeer.destroyed) return;
    if (!currentPeer._handlers.connection) return;
    var list = pendingIncoming; pendingIncoming = [];
    list.forEach(handleIncoming);
  }
  function handleIncoming(guestId) {
    var existing = hostConns[guestId];
    if (existing && existing.open) { post({ type: "connect-ack", to: guestId }); return; }
    var conn = new VirtualConn(guestId);
    hostConns[guestId] = conn;
    currentPeer._emit("connection", conn);
    conn._open();
    post({ type: "connect-ack", to: guestId });
  }

  /* ---------- 親ページ（ロビー）からの受信 ---------- */
  window.addEventListener("message", function (ev) {
    if (ev.source !== window.parent) return;
    var msg = ev.data;
    if (!msg || msg.__room !== 1) return;
    if (msg.type === "incoming" && mode === "host") {
      if (currentPeer && !currentPeer.destroyed && currentPeer._handlers.connection) {
        handleIncoming(msg.from);
      } else if (pendingIncoming.indexOf(msg.from) < 0) {
        pendingIncoming.push(msg.from);
      }
    } else if (msg.type === "connect-ack" && mode === "guest") {
      if (guestConn) guestConn._open();
    } else if (msg.type === "data") {
      if (mode === "host") {
        var c = hostConns[msg.from];
        if (c) c._deliver(msg.data);
        else (pendingData[msg.from] = pendingData[msg.from] || []).push(msg.data);
      } else if (guestConn) {
        guestConn._deliver(msg.data);
      } else {
        (pendingData.host = pendingData.host || []).push(msg.data);
      }
    } else if (msg.type === "close-conn") {
      if (mode === "host") {
        var hc = hostConns[msg.from];
        if (hc) { delete hostConns[msg.from]; hc._remoteClose(); }
      } else if (guestConn) {
        guestConn._remoteClose();
      }
    }
  });

  /* ---------- 画面まわり: 招待UIを隠し、自動で部屋に入る ---------- */
  // 招待UIは描画前に隠す（ちらつき防止）
  try {
    var style = document.createElement("style");
    style.textContent =
      "#inviteBox,#inviteCard,#qrOverlay,#qrBtn,#qrBox,#roomCodeText,#roomCodeLabel," +
      "#guestCode{display:none!important}";
    (document.head || document.documentElement).appendChild(style);
  } catch (e) {}

  function hideInviteUi() {
    // QRラベルやコピーボタンの行など、id の無い招待まわりも隠す
    ["copyBtn", "guestCode", "guestRoomCode"].forEach(function (id) {
      var el = document.getElementById(id);
      if (!el) return;
      var row = el.closest(".row, p, .invite-row, .link-row") || el;
      row.style.display = "none";
    });
    var qr = document.getElementById("qrBox");
    if (qr && qr.parentElement) {
      var first = qr.parentElement.querySelector(":scope > .small");
      if (first && /QR/.test(first.textContent)) first.style.display = "none";
    }
  }

  function clickIfVisible(id) {
    var el = document.getElementById(id);
    if (el && el.offsetParent !== null && !el.disabled) { el.click(); return true; }
    return false;
  }

  function autoStart() {
    hideInviteUi();
    if (mode === "host") {
      // 五目並べ／パーティーは createRoomBtn、かたむけ／育成／ぬりぬりは hostBtn。
      // お絵描きは開いた時点で自動でホストになる。
      if (!clickIfVisible("createRoomBtn")) clickIfVisible("hostBtn");
      // 五目並べ: ロビーで参加済みの相手なので、参加許可は自動で出す
      setInterval(function () { clickIfVisible("approveBtn"); }, 800);
    } else {
      // かたむけ／育成／ぬりぬり: 名前を入れて接続ボタンを押す
      var nameInput = document.getElementById("nameInput");
      if (nameInput && myName) nameInput.value = myName;
      if (clickIfVisible("connectBtn")) return;
      // パーティー: 通常は名前保存済みで自動参加する。念のため未参加なら押す
      var guestName = document.getElementById("guestNameInput");
      if (guestName && myName && !guestName.value) guestName.value = myName;
      setTimeout(function () { clickIfVisible("joinBtn"); }, 400);
    }
  }

  // 「ロビーに戻る」やゲーム内の「部屋を出る」は、ロビー側の全員同期に戻す
  document.addEventListener("click", function (ev) {
    var t = ev.target;
    if (!t || !t.closest) return;
    var back = t.closest('a[href="index.html"]');
    var leave = t.closest("#leaveBtn");
    if (back || leave) {
      ev.preventDefault();
      ev.stopPropagation();
      post({ type: "lobby-request" });
    }
  }, true);

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", autoStart);
  } else {
    setTimeout(autoStart, 0);
  }

  post({ type: "ready" });
})();
