"""Pipecat 1.18 voice pipeline runner for a single SmallWebRTC call."""

from collections.abc import Callable, Sequence
import gc

from aiortc import rtcrtpreceiver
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
from panvoice.voice.bridge import LineBridge
from panvoice.voice.latency import TurnLatencyObserver
from panvoice.voice.services import LEMONADE_TTS_SAMPLE_RATE, create_stt
from panvoice.voice.tts import create_tts
from panvoice.voice.turns import user_turn_params

AUDIO_IN_SAMPLE_RATE = 16000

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

    user_aggregator = LLMUserAggregator(
        LLMContext(),
        params=user_turn_params(),
    )

    pipeline = Pipeline(
        [
            transport.input(),
            stt,
            user_aggregator,
            bridge,
            tts,
            transport.output(),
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

    @transport.event_handler("on_client_connected")
    async def _on_client_connected(_transport, _client) -> None:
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

    # Disable signal handlers because run_call runs inside the FastAPI/uvicorn event loop.
    runner = WorkerRunner(handle_sigint=False, handle_sigterm=False)
    await runner.add_workers(worker)
    try:
        await runner.run()
    finally:
        # A finished pipeline is a web of reference cycles holding the VAD and Smart Turn sessions and their
        # native threads; collecting now frees them at hangup instead of at some later allocation burst.
        gc.collect()
