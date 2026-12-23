import { deleteOffer, patchOffer, postOffer } from "./api.js";

const PING_INTERVAL_MS = 1000;
const ICE_BATCH_MS = 40;
// Changing networks takes a phone off the tailnet for seconds, and the call picks up again by itself.
// The daemon gives a silent phone about 30 seconds.
const DISCONNECT_GRACE_MS = 25000;
const METER_MS = 20;
const REMOTE_SPEECH = 250 / 32768; // the int16 level the daemon and scripts/call.py count as speech
const LOCAL_SPEECH = 0.02; // a phone mic hears its room above the reply threshold
const REPLY_GAP_MS = 300; // a reply is over after this much silence

export class CallController {
  constructor({ audioEl, onState, onLevel }) {
    this._audioEl = audioEl;
    this._onState = onState;
    this._onLevel = onLevel;

    this._state = "idle";
    this._muted = false;
    this._startedAt = null;
    this._target = { session: null, host: null, label: "No callable session" };
    this._wakeLocked = false;
    this._notice = "";
    this._noticeKind = "info";
    this._iceState = "new";

    this._token = 0;
    this._pc = null;
    this._pcId = null;
    this._dc = null;
    this._localStream = null;
    this._audioCtx = null;
    this._panos = null; // the call screen the daemon sends: state, open card, hints
    this._meters = {};
    this._meterSources = [];
    this._meterTimer = null;
    this._spokeAt = this._replyEnd = this._hot = 0; // voice-to-voice probe: user speech end, reply end, loud ticks
    this._statsTimer = null;
    this._pingTimer = null;
    this._disconnectTimer = null;
    this._iceTimer = null;
    this._pendingCandidates = [];
    this._pendingCloses = new Set();
    this._wakeLock = null;

    document.addEventListener("visibilitychange", () => {
      if (document.visibilityState !== "hidden") return;
      if (this.isActive()) {
        this.hangup({ notice: "Call ended because PanVoice moved to the background.", noticeKind: "warn", immediate: true });
      }
      this._flushPendingCloses();
    });
    window.addEventListener("pagehide", () => {
      if (this.isActive()) {
        this.hangup({ notice: "Call ended because the page closed.", noticeKind: "warn", immediate: true });
      }
      this._flushPendingCloses();
    });
  }

  isActive() {
    return this._state === "connecting" || this._state === "connected";
  }

  snapshot() {
    return {
      state: this._state,
      muted: this._muted,
      startedAt: this._startedAt,
      target: { ...this._target },
      wakeLocked: this._wakeLocked,
      notice: this._notice,
      noticeKind: this._noticeKind,
      iceState: this._iceState,
      reconnecting: this._disconnectTimer !== null,
      panos: this._panos,
    };
  }

  // A tap on the call screen's card: { allow } for an approval, { option } for a question.
  tap(id, answer) {
    this._send({ type: "tap", id, ...answer });
  }

  _send(message) {
    try {
      if (this._dc?.readyState === "open") this._dc.send(JSON.stringify(message));
    } catch {}
  }

  setTarget(target) {
    this._target = {
      session: target?.session || null,
      host: target?.host || null,
      label: target?.label || (target?.session ? `Session ${target.session}` : "No callable session"),
    };
    this._emit();
  }

  clearNotice() {
    if (!this._notice) return;
    this._notice = "";
    this._noticeKind = "info";
    this._emit();
  }

  _failNotice(notice, noticeKind) {
    this._notice = notice;
    this._noticeKind = noticeKind;
    this._emit();
  }

  // Must run synchronously inside a user tap handler for iOS Safari AudioContext + getUserMedia.
  start(target = null) {
    if (this.isActive()) return;
    if (target) this.setTarget(target);
    if (!this._target.session) {
      return this._failNotice(
        "Select a callable session first. Type /attach pair in its terminal and watch it in Inbox.",
        "warn"
      );
    }
    if (!navigator.mediaDevices?.getUserMedia || typeof RTCPeerConnection === "undefined") {
      return this._failNotice("Microphone or WebRTC is unavailable in this browser context (HTTPS required).", "error");
    }

    const token = ++this._token;
    this._state = "connecting";
    this._muted = false;
    this._startedAt = null;
    this._notice = "";
    this._noticeKind = "info";
    this._iceState = "new";
    this._panos = null;
    this._emit();

    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (AudioCtx) {
      try {
        if (!this._audioCtx || this._audioCtx.state === "closed") this._audioCtx = new AudioCtx();
        if (this._audioCtx.state === "suspended") this._audioCtx.resume().catch(() => {});
      } catch {
        this._audioCtx = null;
      }
    }

    if (this._audioEl) {
      this._audioEl.autoplay = true;
      this._audioEl.playsInline = true;
      this._audioEl.muted = false;
    }

    const mediaPromise = navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true },
      video: false,
    });
    this._acquireWakeLock(token);
    this._connect(token, mediaPromise);
  }

  async _connect(token, mediaPromise) {
    let stream;
    try {
      stream = await mediaPromise;
    } catch (err) {
      if (token !== this._token) return;
      const msg = err?.name === "NotAllowedError" ? "Microphone access was denied." : err?.message || "Could not open microphone.";
      return this.hangup({ notice: msg, noticeKind: "error" });
    }
    if (token !== this._token) {
      stream.getTracks().forEach((t) => t.stop());
      return;
    }

    this._localStream = stream;
    const pc = new RTCPeerConnection();
    this._pc = pc;
    this._pcId = null;
    this._pendingCandidates = [];

    // Audio must be transceiver 0 (sendrecv) for pipecat SmallWebRTCConnection.
    for (const track of stream.getAudioTracks()) pc.addTrack(track, stream);

    const dc = pc.createDataChannel("chat", { ordered: true });
    this._dc = dc;
    dc.onopen = () => token === this._token && this._startPinging(token);
    dc.onmessage = (ev) => {
      if (token !== this._token || typeof ev.data !== "string") return;
      try {
        const msg = JSON.parse(ev.data);
        if (msg?.type === "panos") {
          this._panos = msg;
          this._emit();
        } else if (msg?.type === "signalling" && msg?.message?.type === "peerLeft") {
          this.hangup({ notice: `${this._panos?.name || "The agent"} ended the call.`, noticeKind: "info", notifyPeer: false });
        }
      } catch {}
    };

    pc.ontrack = (event) => {
      if (token !== this._token) return;
      const remoteStream = event.streams?.[0] || new MediaStream([event.track]);
      if (this._audioEl) {
        this._audioEl.srcObject = remoteStream;
        this._audioEl.play().catch(() => {});
      }
      this._attachMeter("remote", remoteStream);
    };

    let endOfCandidatesSent = false;
    pc.onicecandidate = (event) => {
      if (token !== this._token) return;
      if (event.candidate === null) {
        if (endOfCandidatesSent) return;
        endOfCandidatesSent = true;
        this._pendingCandidates.push({ candidate: "", sdp_mid: "", sdp_mline_index: 0 });
        if (this._pcId) this._scheduleIceFlush(token);
        return;
      }
      if (!event.candidate.candidate) return;
      this._pendingCandidates.push({
        candidate: event.candidate.candidate,
        sdp_mid: event.candidate.sdpMid ?? "",
        sdp_mline_index: event.candidate.sdpMLineIndex ?? 0,
      });
      if (this._pcId) this._scheduleIceFlush(token);
    };

    pc.oniceconnectionstatechange = () => {
      if (token !== this._token) return;
      this._iceState = pc.iceConnectionState;
      this._emit();
    };

    pc.onconnectionstatechange = () => {
      if (token !== this._token) return;
      const cs = pc.connectionState;
      if (cs === "connected") {
        if (this._disconnectTimer !== null) {
          clearTimeout(this._disconnectTimer);
          this._disconnectTimer = null;
          this._emit();
        }
        if (this._state !== "connected") {
          this._state = "connected";
          this._startedAt = Date.now();
          this._emit();
          // RTT is known once a few connectivity checks have run.
          this._statsTimer = setTimeout(() => this._reportIce(token), 2000);
        }
      } else if (cs === "disconnected") {
        clearTimeout(this._disconnectTimer);
        this._disconnectTimer = setTimeout(() => {
          if (token === this._token && this._pc?.connectionState === "disconnected") {
            this.hangup({ notice: "Call disconnected.", noticeKind: "warn" });
          }
        }, DISCONNECT_GRACE_MS);
        this._emit();
      } else if (cs === "failed") {
        this.hangup({ notice: "Call connection failed.", noticeKind: "error" });
      } else if (cs === "closed" && this.isActive()) {
        this.hangup({ notice: "Call closed.", noticeKind: "info" });
      }
    };

    this._attachMeter("local", stream);

    try {
      const offer = await pc.createOffer();
      if (token !== this._token) return;
      await pc.setLocalDescription(offer);
      if (token !== this._token) return;

      const answer = await postOffer({
        sdp: pc.localDescription.sdp,
        type: pc.localDescription.type,
        session: this._target.session,
        host: this._target.host,
      });
      if (token !== this._token) {
        if (answer?.pc_id) deleteOffer(answer.pc_id);
        return;
      }
      if (!answer?.sdp || !answer?.type) throw new Error("Server returned an invalid WebRTC answer.");

      this._pcId = answer.pc_id || null;
      await pc.setRemoteDescription({ type: answer.type, sdp: answer.sdp });
      if (token === this._token && this._pcId && this._pendingCandidates.length > 0) {
        this._flushIceCandidates(token);
      }
    } catch (err) {
      if (token === this._token) {
        this.hangup({ notice: err?.message || "Failed to connect call.", noticeKind: "error" });
      }
    }
  }

  toggleMute() {
    if (!this._localStream || !this.isActive()) return;
    this._muted = !this._muted;
    for (const track of this._localStream.getAudioTracks()) track.enabled = !this._muted;
    this._emit();
  }

  hangup({ notice = "", noticeKind = "info", notifyPeer = true, immediate = false } = {}) {
    this._token += 1;
    this._clearTimers();
    this._stopMeter();

    const { _dc: dc, _pc: pc, _pcId: pcId, _localStream: localStream, _audioCtx: audioCtx } = this;
    this._dc = this._pc = this._pcId = this._localStream = this._audioCtx = null;
    this._pendingCandidates = [];

    if (audioCtx && audioCtx.state !== "closed") {
      try { audioCtx.close()?.catch?.(() => {}); } catch {}
    }

    localStream?.getTracks().forEach((t) => {
      t.enabled = false;
      t.stop();
    });

    if (pc) {
      pc.onicecandidate = pc.ontrack = pc.onconnectionstatechange = pc.oniceconnectionstatechange = null;
    }

    let closed = false;
    let closeTimer = null;
    const closeTransport = () => {
      if (closed) return;
      closed = true;
      if (closeTimer !== null) {
        clearTimeout(closeTimer);
        closeTimer = null;
      }
      this._pendingCloses.delete(closeTransport);
      try { dc?.close(); } catch {}
      try { pc?.close(); } catch {}
    };

    if (notifyPeer && dc?.readyState === "open") {
      try { dc.send(JSON.stringify({ type: "hangup" })); } catch {}
      if (immediate || document.visibilityState === "hidden") {
        closeTransport();
      } else {
        this._pendingCloses.add(closeTransport);
        closeTimer = setTimeout(closeTransport, 80);
      }
    } else {
      if (notifyPeer && pcId) deleteOffer(pcId);
      closeTransport();
    }

    if (this._audioEl) {
      this._audioEl.pause();
      this._audioEl.srcObject = null;
    }
    this._releaseWakeLock();

    this._state = "idle";
    this._muted = false;
    this._startedAt = null;
    this._iceState = "closed";
    this._panos = null;
    this._notice = notice;
    this._noticeKind = noticeKind;
    this._onLevel?.(0);
    this._emit();
  }

  _startPinging(token) {
    clearInterval(this._pingTimer);
    const sendPing = () => {
      if (token !== this._token || this._dc?.readyState !== "open") return;
      try { this._dc.send(`ping:${Date.now()}`); } catch {}
    };
    sendPing();
    this._pingTimer = setInterval(sendPing, PING_INTERVAL_MS);
  }

  _scheduleIceFlush(token) {
    if (this._iceTimer) return;
    this._iceTimer = setTimeout(() => {
      this._iceTimer = null;
      this._flushIceCandidates(token);
    }, ICE_BATCH_MS);
  }

  async _flushIceCandidates(token) {
    if (token !== this._token || !this._pcId || this._pendingCandidates.length === 0) return;
    const batch = this._pendingCandidates.splice(0, this._pendingCandidates.length);
    try { await patchOffer(this._pcId, batch); } catch {}
  }

  async _acquireWakeLock(token) {
    if (!navigator.wakeLock?.request) return;
    try {
      const sentinel = await navigator.wakeLock.request("screen");
      if (token !== this._token) return sentinel.release().catch(() => {});
      this._wakeLock = sentinel;
      this._wakeLocked = true;
      sentinel.addEventListener("release", () => {
        if (this._wakeLock === sentinel) {
          this._wakeLock = null;
          this._wakeLocked = false;
          this._emit();
        }
      });
      this._emit();
    } catch {
      this._wakeLocked = false;
    }
  }

  _releaseWakeLock() {
    const sentinel = this._wakeLock;
    if (!sentinel) return;
    this._wakeLock = null;
    this._wakeLocked = false;
    sentinel.release().catch(() => {});
  }

  _attachMeter(role, stream) {
    if (!this._audioCtx) return;
    try {
      const analyser = this._audioCtx.createAnalyser();
      analyser.fftSize = 2048; // about 43 ms, longer than a tick, so no sample goes unseen
      const source = this._audioCtx.createMediaStreamSource(stream);
      source.connect(analyser);
      this._meterSources.push(source);
      this._meters[role] = { analyser, buf: new Float32Array(analyser.fftSize) };
      this._meterTimer ||= setInterval(() => this._tickMeters(), METER_MS);
    } catch {}
  }

  // Drives the level meter and measures the phone's own voice-to-voice per turn: the user's last audible
  // sample to the first audible reply sample after it, sent to the daemon over the data channel.
  _tickMeters() {
    const now = performance.now();
    let level = 0;
    const scan = (role, threshold) => {
      const m = this._meters[role];
      if (!m) return null;
      m.analyser.getFloatTimeDomainData(m.buf);
      let first = -1, last = -1, sum = 0;
      m.buf.forEach((v, i) => {
        sum += v * v;
        if (Math.abs(v) >= threshold) {
          if (first < 0) first = i;
          last = i;
        }
      });
      level = Math.max(level, Math.sqrt(sum / m.buf.length));
      const at = (i) => now - ((m.buf.length - 1 - i) / this._audioCtx.sampleRate) * 1000;
      return first < 0 ? null : { first: at(first), last: at(last) };
    };
    const reply = scan("remote", REMOTE_SPEECH);
    const mine = this._muted ? null : scan("local", LOCAL_SPEECH);
    if (reply) {
      if (now > this._replyEnd && this._spokeAt) {
        this._send({ type: "phone-turn", v2v_ms: Math.round(reply.first - this._spokeAt) });
        this._spokeAt = 0;
      }
      this._replyEnd = reply.last + REPLY_GAP_MS;
    }
    // Three loud ticks in a row are speech, not a click; the reply's own echo never counts.
    this._hot = mine ? this._hot + 1 : 0;
    if (mine && this._hot >= 3 && now > this._replyEnd) this._spokeAt = mine.last;
    this._onLevel?.(Math.min(1, level * 3.8));
  }

  async _reportIce(token) {
    const stats = await this._pc?.getStats().catch(() => null);
    if (!stats || token !== this._token) return;
    let pair = null;
    stats.forEach((s) => {
      if (s.type === "transport" && s.selectedCandidatePairId) pair = stats.get(s.selectedCandidatePairId);
    });
    if (!pair) return;
    const end = (id) => {
      const c = stats.get(id);
      return c ? `${c.candidateType} ${c.address || c.ip}:${c.port}/${c.protocol}` : "?";
    };
    const rtt = pair.currentRoundTripTime;
    this._send({ type: "phone-ice", pair: `${end(pair.localCandidateId)} -> ${end(pair.remoteCandidateId)}`, rtt_ms: rtt == null ? null : Math.round(rtt * 1000) });
  }

  _stopMeter() {
    clearInterval(this._meterTimer);
    this._meterTimer = null;
    for (const src of this._meterSources) {
      try { src.disconnect(); } catch {}
    }
    this._meterSources = [];
    this._meters = {};
    this._spokeAt = this._replyEnd = this._hot = 0;
  }

  _flushPendingCloses() {
    for (const close of [...this._pendingCloses]) close();
  }

  _clearTimers() {
    clearTimeout(this._disconnectTimer);
    clearInterval(this._pingTimer);
    clearTimeout(this._iceTimer);
    clearTimeout(this._statsTimer);
    this._disconnectTimer = this._pingTimer = this._iceTimer = this._statsTimer = null;
  }

  _emit() {
    this._onState?.(this.snapshot());
  }
}
