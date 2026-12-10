"""Pipecat 1.18 voice pipeline runner for a single SmallWebRTC call."""

from loguru import logger

from pipecat.audio.turn.smart_turn.base_smart_turn import SmartTurnParams
from pipecat.audio.turn.smart_turn.local_smart_turn_v3 import LocalSmartTurnAnalyzerV3
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMUserAggregator,
    LLMUserAggregatorParams,
)
from pipecat.transports.base_transport import TransportParams
from pipecat.transports.smallwebrtc.connection import SmallWebRTCConnection
from pipecat.transports.smallwebrtc.transport import SmallWebRTCTransport
from pipecat.turns.user_stop import TurnAnalyzerUserTurnStopStrategy
from pipecat.turns.user_turn_strategies import UserTurnStrategies
from pipecat.workers.runner import WorkerRunner

from panvoice.line import Line, Manifest
from panvoice.voice.bridge import LineBridge
from panvoice.voice.latency import TurnLatencyObserver
from panvoice.voice.services import (
    LEMONADE_TTS_SAMPLE_RATE,
    VoiceSettings,
    create_stt,
    create_tts,
)

AUDIO_IN_SAMPLE_RATE = 16000


async def run_call(connection: SmallWebRTCConnection, line: Line, manifest: Manifest) -> None:
    """Run one voice call on an opened line over SmallWebRTC until the peer disconnects."""
    settings = VoiceSettings.from_env()
    try:
        bridge = LineBridge(line, manifest)
        transport = SmallWebRTCTransport(
            webrtc_connection=connection,
            params=TransportParams(
                audio_in_enabled=True,
                audio_out_enabled=True,
                audio_in_sample_rate=AUDIO_IN_SAMPLE_RATE,
                audio_out_sample_rate=LEMONADE_TTS_SAMPLE_RATE,
            ),
        )

        stt = create_stt(settings)
        tts = create_tts(settings)

        user_aggregator = LLMUserAggregator(
            LLMContext(),
            params=LLMUserAggregatorParams(
                vad_analyzer=SileroVADAnalyzer(params=VADParams(stop_secs=0.2)),
                user_turn_strategies=UserTurnStrategies(
                    stop=[
                        TurnAnalyzerUserTurnStopStrategy(
                            turn_analyzer=LocalSmartTurnAnalyzerV3(
                                cpu_count=2,
                                params=SmartTurnParams(stop_secs=1.5),
                            )
                        )
                    ]
                ),
            ),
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
        )

        @transport.event_handler("on_client_connected")
        async def _on_client_connected(_transport, _client) -> None:
            logger.info("Voice peer connected (pc_id={})", connection.pc_id)
            bridge.start()

        @transport.event_handler("on_app_message")
        async def _on_app_message(_transport, message, _sender) -> None:
            if isinstance(message, dict) and message.get("type") == "hangup":
                logger.info("Voice peer hung up (pc_id={})", connection.pc_id)
                await worker.cancel()

        @transport.event_handler("on_client_disconnected")
        async def _on_client_disconnected(_transport, _client) -> None:
            logger.info("Voice peer disconnected (pc_id={})", connection.pc_id)
            await worker.cancel()

        # Disable signal handlers because run_call runs inside the FastAPI/uvicorn event loop.
        runner = WorkerRunner(handle_sigint=False, handle_sigterm=False)
        await runner.add_workers(worker)
        await runner.run()
    finally:
        await line.close()
