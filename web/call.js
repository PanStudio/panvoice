import { patchOffer, postOffer } from "./api.js";

const PING_INTERVAL_MS = 1000;
const ICE_BATCH_MS = 40;
const DISCONNECT_GRACE_MS = 4000;

export class CallController {
  constructor({ audioEl, onState, onLevel }) {
    this._audioEl = audioEl;
    this._onState = onState;
    this._onLevel = onLevel;

    this._state = "idle";
    this._muted = false;
    this._startedAt = null;
    this._target = { session: null, host: null, label: "Panos" };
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
    this._analyser = null;
    this._analyserData = null;
    this._meterSources = [];
    this._rafId = null;
    this._pingTimer = null;
    this._disconnectTimer = null;
    this._iceTimer = null;
    this._pendingCandidates = [];
    this._wakeLock = null;

    this._handleVisibilityChange = () => {
      if (document.visibilityState === "hidden" && this.isActive()) {
        this.hangup({
          notice: "Call ended because PanVoice moved to the background.",
          noticeKind: "warn",
        });
      }
    };
    this._handlePageHide = () => {
      if (this.isActive()) {
        this.hangup({
          notice: "Call ended because the page closed.",
          noticeKind: "warn",
        });
      }
    };

    document.addEventListener("visibilitychange", this._handleVisibilityChange);
    window.addEventListener("pagehide", this._handlePageHide);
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
    };
  }

  setTarget(target) {
    this._target = {
      session: target?.session || null,
      host: target?.host || null,
      label: target?.label || (target?.session ? `Session ${target.session}` : "Panos"),
    };
    this._emit();
  }

  clearNotice() {
    if (!this._notice) return;
    this._notice = "";
    this._noticeKind = "info";
    this._emit();
  }

  /**
   * Must be called directly inside a user tap/click handler so iOS Safari
   * starts AudioContext and getUserMedia in the same user gesture turn.
   */
  start(target = null) {
    if (this.isActive()) return;
    if (target) this.setTarget(target);

    if (!this._target.session) {
      this._notice = "Select a callable session first. Type /attach pair in its terminal and watch it in Inbox.";
      this._noticeKind = "warn";
      this._emit();
      return;
    }

    if (!navigator.mediaDevices?.getUserMedia || typeof RTCPeerConnection === "undefined") {
      this._notice = "Microphone or WebRTC is unavailable in this browser context (HTTPS required).";
      this._noticeKind = "error";
      this._emit();
      return;
    }

    const token = ++this._token;
    this._state = "connecting";
    this._muted = false;
    this._startedAt = null;
    this._notice = "";
    this._noticeKind = "info";
    this._iceState = "new";
    this._emit();

    // iOS Safari requires AudioContext creation/resume and getUserMedia
    // to begin synchronously in the same tap before any await.
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (AudioCtx) {
      try {
        if (!this._audioCtx || this._audioCtx.state === "closed") {
          this._audioCtx = new AudioCtx();
        }
        if (this._audioCtx.state === "suspended") {
          this._audioCtx.resume().catch(() => {});
        }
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
      audio: {
        echoCancellation: true,
        noiseSuppression: true,
        autoGainControl: true,
      },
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
      const msg =
        err?.name === "NotAllowedError"
          ? "Microphone access was denied."
          : err?.message || "Could not open microphone.";
      this.hangup({ notice: msg, noticeKind: "error" });
      return;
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
    for (const track of stream.getAudioTracks()) {
      pc.addTrack(track, stream);
    }

    // SmallWebRTCConnection uses data-channel "ping" frames for liveness and
    // sends signalling messages such as peerLeft over this channel.
    const dc = pc.createDataChannel("chat", { ordered: true });
    this._dc = dc;
    dc.onopen = () => {
      if (token !== this._token) return;
      this._startPinging(token);
    };
    dc.onmessage = (ev) => {
      if (token !== this._token || typeof ev.data !== "string") return;
      try {
        const msg = JSON.parse(ev.data);
        if (msg?.type === "signalling" && msg?.message?.type === "peerLeft") {
          this.hangup({ notice: "Panos ended the call.", noticeKind: "info", notifyPeer: false });
        }
      } catch {
        // Ignore non-JSON channel messages.
      }
    };

    pc.ontrack = (event) => {
      if (token !== this._token) return;
      const remoteStream = event.streams?.[0] || new MediaStream([event.track]);
      if (this._audioEl) {
        this._audioEl.srcObject = remoteStream;
        this._audioEl.play().catch(() => {});
      }
      this._attachMeter(remoteStream);
    };

    pc.onicecandidate = (event) => {
      if (token !== this._token) return;
      // pipecat IceCandidate requires non-null sdp_mid (str) and sdp_mline_index (int).
      if (!event.candidate || !event.candidate.candidate) return;
      this._pendingCandidates.push({
        candidate: event.candidate.candidate,
        sdp_mid: event.candidate.sdpMid ?? "",
        sdp_mline_index: event.candidate.sdpMLineIndex ?? 0,
      });
      if (this._pcId) {
        this._scheduleIceFlush(token);
      }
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
        this._clearDisconnectTimer();
        if (this._state !== "connected") {
          this._state = "connected";
          this._startedAt = Date.now();
          this._emit();
        }
      } else if (cs === "disconnected") {
        this._clearDisconnectTimer();
        this._disconnectTimer = setTimeout(() => {
          if (token === this._token && this._pc?.connectionState === "disconnected") {
            this.hangup({ notice: "Call disconnected.", noticeKind: "warn" });
          }
        }, DISCONNECT_GRACE_MS);
      } else if (cs === "failed") {
        this.hangup({ notice: "Call connection failed.", noticeKind: "error" });
      } else if (cs === "closed" && this.isActive()) {
        this.hangup({ notice: "Call closed.", noticeKind: "info" });
      }
    };

    this._attachMeter(stream);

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
      if (token !== this._token) return;

      if (!answer?.sdp || !answer?.type) {
        throw new Error("Server returned an invalid WebRTC answer.");
      }
      this._pcId = answer.pc_id || null;
      await pc.setRemoteDescription({ type: answer.type, sdp: answer.sdp });
      if (token !== this._token) return;

      if (this._pcId && this._pendingCandidates.length > 0) {
        this._flushIceCandidates(token);
      }
    } catch (err) {
      if (token !== this._token) return;
      this.hangup({
        notice: err?.message || "Failed to connect call.",
        noticeKind: "error",
      });
    }
  }

  toggleMute() {
    if (!this._localStream || !this.isActive()) return;
    this._muted = !this._muted;
    for (const track of this._localStream.getAudioTracks()) {
      track.enabled = !this._muted;
    }
    this._emit();
  }

  hangup({ notice = "", noticeKind = "info", notifyPeer = true } = {}) {
    this._token += 1;
    this._clearTimers();
    this._stopMeter();

    const dc = this._dc;
    const pc = this._pc;
    const localStream = this._localStream;
    this._dc = null;
    this._pc = null;
    this._pcId = null;
    this._pendingCandidates = [];
    this._localStream = null;

    if (pc) {
      pc.onicecandidate = null;
      pc.ontrack = null;
      pc.onconnectionstatechange = null;
      pc.oniceconnectionstatechange = null;
    }

    const closeTransport = () => {
      if (dc) {
        try {
          dc.close();
        } catch {
          // Ignore already-closed channel.
        }
      }
      if (pc) {
        try {
          pc.close();
        } catch {
          // Ignore close errors.
        }
      }
      if (localStream) {
        localStream.getTracks().forEach((t) => t.stop());
      }
    };

    if (notifyPeer && dc?.readyState === "open") {
      if (localStream) {
        for (const track of localStream.getAudioTracks()) {
          track.enabled = false;
        }
      }
      try {
        dc.send(JSON.stringify({ type: "hangup" }));
      } catch {
        // Channel closing.
      }
      setTimeout(closeTransport, 80);
    } else {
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
    this._notice = notice;
    this._noticeKind = noticeKind;
    this._onLevel?.(0);
    this._emit();
  }

  _startPinging(token) {
    if (this._pingTimer) clearInterval(this._pingTimer);
    const sendPing = () => {
      if (token !== this._token || this._dc?.readyState !== "open") return;
      try {
        this._dc.send(`ping:${Date.now()}`);
      } catch {
        // Channel closing.
      }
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
    try {
      await patchOffer(this._pcId, batch);
    } catch {
      // Trickle ICE errors are non-fatal if another candidate path succeeds.
    }
  }

  async _acquireWakeLock(token) {
    if (!navigator.wakeLock?.request) return;
    try {
      const sentinel = await navigator.wakeLock.request("screen");
      if (token !== this._token) {
        sentinel.release().catch(() => {});
        return;
      }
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
    if (!this._wakeLock) return;
    const sentinel = this._wakeLock;
    this._wakeLock = null;
    this._wakeLocked = false;
    sentinel.release().catch(() => {});
  }

  _attachMeter(stream) {
    if (!this._audioCtx || !this._onLevel) return;
    try {
      if (!this._analyser) {
        this._analyser = this._audioCtx.createAnalyser();
        this._analyser.fftSize = 256;
        this._analyser.smoothingTimeConstant = 0.78;
        this._analyserData = new Uint8Array(this._analyser.frequencyBinCount);
      }
      const source = this._audioCtx.createMediaStreamSource(stream);
      source.connect(this._analyser);
      this._meterSources.push(source);
      if (!this._rafId) {
        const tick = () => {
          if (!this._analyser || !this.isActive()) {
            this._rafId = null;
            return;
          }
          this._analyser.getByteTimeDomainData(this._analyserData);
          let sum = 0;
          for (let i = 0; i < this._analyserData.length; i += 1) {
            const v = (this._analyserData[i] - 128) / 128;
            sum += v * v;
          }
          const rms = Math.sqrt(sum / this._analyserData.length);
          this._onLevel(Math.min(1, rms * 3.8));
          this._rafId = requestAnimationFrame(tick);
        };
        this._rafId = requestAnimationFrame(tick);
      }
    } catch {
      // Metering is decorative; never fail a call over AudioContext wiring.
    }
  }

  _stopMeter() {
    if (this._rafId) {
      cancelAnimationFrame(this._rafId);
      this._rafId = null;
    }
    for (const src of this._meterSources) {
      try {
        src.disconnect();
      } catch {
        // Ignore disconnect errors.
      }
    }
    this._meterSources = [];
    this._analyser = null;
    this._analyserData = null;
  }

  _clearDisconnectTimer() {
    if (this._disconnectTimer) {
      clearTimeout(this._disconnectTimer);
      this._disconnectTimer = null;
    }
  }

  _clearTimers() {
    this._clearDisconnectTimer();
    if (this._pingTimer) {
      clearInterval(this._pingTimer);
      this._pingTimer = null;
    }
    if (this._iceTimer) {
      clearTimeout(this._iceTimer);
      this._iceTimer = null;
    }
  }

  _emit() {
    this._onState?.(this.snapshot());
  }
}
