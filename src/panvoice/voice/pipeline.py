"""Pipecat 1.18 voice pipeline runner for a single SmallWebRTC call."""

import asyncio
from collections.abc import Callable, Sequence
from contextlib import suppress
import gc
import ipaddress

from aioice import ice as aioice_ice
from aiortc import rtcrtpreceiver
import ifaddr
from loguru import logger

from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMUserAggregator
from pipecat.transports.base_transport import TransportParams
from pipecat.transports.smallwebrtc.connection import SmallWebRTCConnection
from pipecat.transports.smallwebrtc.transport import SmallWebRTCTransport
from pipecat.workers.runner import WorkerRunner

from panvoice.line import Line, Manifest
from panvoice.voice.bridge import CardPlayed, LineBridge
from panvoice.voice.latency import TurnLatencyObserver
from panvoice.voice.services import LEMONADE_TTS_SAMPLE_RATE, create_stt
from panvoice.voice.tts import create_tts
from panvoice.voice.turns import user_turn_params

AUDIO_IN_SAMPLE_RATE = 16000
CONNECT_TIMEOUT_SECS = 30.0

_TAILSCALE_V4 = ipaddress.ip_network("100.64.0.0/10")
_TAILSCALE_V6 = ipaddress.ip_network("fd7a:115c:a1e0::/48")


def _is_tailscale(addr: str) -> bool:
    ip = ipaddress.ip_address(addr)
    return ip in _TAILSCALE_V4 if ip.version == 4 else ip in _TAILSCALE_V6


def _host_addresses(use_ipv4: bool, use_ipv6: bool) -> list[str]:
    """Skip loopback adapters (including WSL2's 10.255.255.254 on lo) and try tailnet addresses first."""
    tailnet: list[str] = []
    other: list[str] = []
    for adapter in ifaddr.get_adapters():
        parsed = []
        is_loopback_adapter = False
        for ip in adapter.ips:
            raw = ip.ip if isinstance(ip.ip, str) else ip.ip[0]
            try:
                addr_obj = ipaddress.ip_address(raw)
            except ValueError:
                continue
            if addr_obj.is_loopback:
                is_loopback_adapter = True
                break
            if isinstance(ip.ip, str) and use_ipv4:
                parsed.append(ip.ip)
            elif isinstance(ip.ip, tuple) and use_ipv6 and ip.ip[2] == 0:
                parsed.append(ip.ip[0])
        if is_loopback_adapter:
            continue
        for addr in parsed:
            (tailnet if _is_tailscale(addr) else other).append(addr)
    return [*tailnet, *other]


aioice_ice.get_host_addresses = _host_addresses

# aiortc holds three 20 ms packets of incoming audio back for reordering (rtcrtpreceiver.py:305), so the
# end of every utterance reaches VAD 60 ms late. The call only listens, so releasing each packet once its
# successor is complete keeps reordering safety for one packet and gives back 40 ms per turn.
_JitterBuffer = rtcrtpreceiver.JitterBuffer
rtcrtpreceiver.JitterBuffer = lambda capacity, prefetch=0, is_video=False: _JitterBuffer(capacity, min(prefetch, 2), is_video)


async def run_call(
    connection: SmallWebRTCConnection,
    line: Line,
    manifest: Manifest,
    pages: Sequence[tuple[str, str]],
    on_heard: Callable[[str], None],
) -> None:
    """Run one voice call on an opened line over SmallWebRTC until the peer disconnects; the caller closes the line.

    Pages are spoken first, and on_heard gets each page id once its speech played out.
    """
    bridge = LineBridge(line, manifest, pages, on_heard)
    transport = SmallWebRTCTransport(
        webrtc_connection=connection,
        params=TransportParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            audio_in_sample_rate=AUDIO_IN_SAMPLE_RATE,
            audio_out_sample_rate=LEMONADE_TTS_SAMPLE_RATE,
        ),
    )

    stt = create_stt(line.target)
    tts = create_tts(line.target.agent)
    # Loading Silero VAD and Smart Turn ONNX models takes 100-600 ms; keep them off the event loop
    # so ICE candidate patches and STUN binding checks run without a handshake stall.
    turn_params = await asyncio.to_thread(user_turn_params)
    if connection._pc is None or connection._pc.connectionState in ("closed", "failed"):
        return

    user_aggregator = LLMUserAggregator(
        LLMContext(),
        params=turn_params,
    )

    pipeline = Pipeline(
        [
            transport.input(),
            stt,
            user_aggregator,
            bridge,
            tts,
            transport.output(),
            CardPlayed(),
        ]
    )

    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=AUDIO_IN_SAMPLE_RATE,
            audio_out_sample_rate=LEMONADE_TTS_SAMPLE_RATE,
            enable_metrics=True,
        ),
        observers=[TurnLatencyObserver()],
        idle_timeout_secs=None,
        enable_rtvi=False,  # the phone speaks this call's own small protocol, not RTVI
    )

    connected = asyncio.Event()

    @transport.event_handler("on_client_connected")
    async def _on_client_connected(_transport, _client) -> None:
        connected.set()
        logger.info("Voice peer connected (pc_id={})", connection.pc_id)
        bridge.start()

    @transport.event_handler("on_app_message")
    async def _on_app_message(_transport, message, _sender) -> None:
        match message:
            case {"type": "hangup"}:
                logger.info("Voice peer hung up (pc_id={})", connection.pc_id)
                await worker.cancel()
            case {"type": "tap"}:
                await bridge.tap(message)
            # The phone measures its own voice-to-voice, end of the user's speech to the first audible reply sample.
            case {"type": "phone-turn", "v2v_ms": ms}:
                logger.info("phone turn: v2v={}ms", ms)
            case {"type": "phone-ice", "pair": pair, "rtt_ms": rtt}:
                logger.info("phone ice: {} rtt={}ms", pair, rtt)

    @worker.event_handler("on_pipeline_error")
    async def _on_pipeline_error(_worker, frame) -> None:
        if frame.processor is stt:
            await bridge.cannot_hear()

    @transport.event_handler("on_client_disconnected")
    async def _on_client_disconnected(_transport, _client) -> None:
        logger.info("Voice peer disconnected (pc_id={})", connection.pc_id)
        await worker.cancel()

    # SmallWebRTCConnection only starts its own timeout once ICE enters "connecting"; a peer that aborts
    # before sending PATCH /api/offer stays "new" forever unless we bound the full handshake here.
    async def _connect_watchdog() -> None:
        try:
            await asyncio.wait_for(connected.wait(), timeout=CONNECT_TIMEOUT_SECS)
        except TimeoutError:
            logger.warning("Voice peer did not connect within {}s (pc_id={}); closing", CONNECT_TIMEOUT_SECS, connection.pc_id)
            with suppress(Exception):
                await connection.disconnect()
            await worker.cancel()

    # Disable signal handlers because run_call runs inside the FastAPI/uvicorn event loop.
    runner = WorkerRunner(handle_sigint=False, handle_sigterm=False)
    await runner.add_workers(worker)
    watchdog = asyncio.create_task(_connect_watchdog())
    try:
        await runner.run()
    finally:
        watchdog.cancel()
        with suppress(asyncio.CancelledError):
            await watchdog
        # A finished pipeline is a web of reference cycles holding the VAD and Smart Turn sessions and their
        # native threads; collecting now frees them at hangup instead of at some later allocation burst.
        gc.collect()
