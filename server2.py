import asyncio
import json
import logging
import os
import uuid
import numpy as np
import queue
import threading
import time
from typing import Iterator, Optional

from aiohttp import web
from aiortc import RTCPeerConnection, RTCSessionDescription, MediaStreamTrack
from dotenv import load_dotenv

from diart import SpeakerDiarization
from diart.inference import StreamingInference
from diart.sinks import RTTMWriter
from diart.sources import AudioSource

# Load environment variables
load_dotenv()

# Setup HuggingFace token for pyannote models
hf_token = os.getenv("HUGGINGFACE_TOKEN") or os.getenv("HF_TOKEN") or os.getenv("token")
if hf_token:
    os.environ["HUGGINGFACE_HUB_TOKEN"] = hf_token
    os.environ["HF_TOKEN"] = hf_token

# Logger setup
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("webrtc_diart")

# Global variables
pc = None
current_session = None

class WebRTCAudioSource(AudioSource):
    """Custom audio source that feeds audio to Diart from WebRTC frames."""

    def __init__(self, sample_rate: int = 16000, uri: str = "webrtc"):
        super().__init__(uri, sample_rate)
        self.sample_rate = sample_rate
        self.audio_queue = queue.Queue(maxsize=200)
        self.running = False
        self._stop_event = threading.Event()

    def put_audio(self, audio_data: np.ndarray):
        """Add audio data to the queue for processing."""
        try:
            if not self.audio_queue.full() and self.running:
                # Ensure audio is in the correct format (float32, mono)
                if len(audio_data.shape) > 1:
                    audio_data = np.mean(audio_data, axis=1)
                
                # Normalize to [-1, 1] range if needed
                if audio_data.dtype == np.int16:
                    audio_data = audio_data.astype(np.float32) / 32768.0
                elif audio_data.dtype != np.float32:
                    audio_data = audio_data.astype(np.float32)
                
                self.audio_queue.put(audio_data, block=False)
        except queue.Full:
            logger.warning("Audio queue full, dropping frame")
        except Exception as e:
            logger.error(f"Error adding audio to queue: {e}")

    def __iter__(self) -> Iterator[np.ndarray]:
        """Iterator that yields audio chunks for Diart processing."""
        self.running = True
        self._stop_event.clear()
        
        while self.running and not self._stop_event.is_set():
            try:
                # Get audio chunk with timeout
                audio_chunk = self.audio_queue.get(timeout=0.1)
                if audio_chunk is not None:
                    yield audio_chunk
            except queue.Empty:
                continue
            except Exception as e:
                logger.error(f"Audio source iterator error: {e}")
                break

    def stop(self):
        """Stop the audio source."""
        logger.info("Stopping WebRTC audio source")
        self.running = False
        self._stop_event.set()

class AudioProcessingTrack(MediaStreamTrack):
    """WebRTC audio track that processes audio through Diart."""
    
    kind = "audio"

    def __init__(self, track):
        super().__init__()
        self.track = track
        self.session_id = str(uuid.uuid4())[:8]
        
        logger.info(f"Initializing audio processing session: {self.session_id}")
        
        # Initialize audio source
        self.audio_source = WebRTCAudioSource(uri=f"session_{self.session_id}")
        
        # Initialize Diart pipeline with proper configuration
        try:
            self.pipeline = SpeakerDiarization(
                segmentation="pyannote/segmentation",
                embedding="pyannote/embedding", 
                clustering="pyannote/clustering",
                step=0.5,  # 500ms step
                latency=1.0,  # 1s latency
            )
            logger.info("Diart pipeline initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Diart pipeline: {e}")
            # Fallback to default pipeline
            self.pipeline = SpeakerDiarization()
        
        # Setup streaming inference
        self.inference = StreamingInference(
            self.pipeline,
            self.audio_source,
            do_plot=False,
        )
        
        # Setup output writer
        output_path = f"./output_{self.session_id}.rttm"
        self.rttm_writer = RTTMWriter(uri=f"session_{self.session_id}", path=output_path)
        self.inference.attach_observers(self.rttm_writer)
        
        # Start diarization in separate thread
        self.diarization_thread = threading.Thread(
            target=self._run_diarization,
            name=f"diart_{self.session_id}",
            daemon=True
        )
        self.diarization_running = True
        self.diarization_thread.start()
        
        logger.info(f"Started audio processing session: {self.session_id}")

    def _run_diarization(self):
        """Run the Diart diarization pipeline."""
        try:
            logger.info(f"Starting diarization for session {self.session_id}")
            
            # Start the streaming inference
            prediction = self.inference()
            
            logger.info("=== Diarization Results ===")
            for segment, _, speaker in prediction.itertracks(yield_label=True):
                if not self.diarization_running:
                    break
                logger.info(f"Session {self.session_id} - Speaker {speaker}: {segment.start:.2f}s → {segment.end:.2f}s")
                
        except Exception as e:
            logger.error(f"Diarization error in session {self.session_id}: {e}")
        finally:
            logger.info(f"Diarization thread ended for session {self.session_id}")

    async def recv(self):
        """Receive and process audio frames."""
        try:
            frame = await self.track.recv()
            
            # Convert frame to numpy array
            if hasattr(frame, 'to_ndarray'):
                # Modern aiortc version
                audio_data = frame.to_ndarray()
            else:
                # Older aiortc version - access raw audio data
                if hasattr(frame, 'planes') and frame.planes:
                    audio_data = np.frombuffer(frame.planes[0], dtype=np.int16)
                else:
                    # Fallback - try to get raw bytes
                    audio_bytes = bytes(frame)
                    audio_data = np.frombuffer(audio_bytes, dtype=np.int16)
            
            # Process the audio data
            if audio_data.size > 0:
                self.audio_source.put_audio(audio_data)
            
            return frame
            
        except Exception as e:
            logger.error(f"Frame processing error in session {self.session_id}: {e}")
            # Return original frame on error to maintain WebRTC connection
            try:
                return await self.track.recv()
            except:
                raise e

    def stop(self):
        """Stop the audio processing track."""
        logger.info(f"Stopping audio processing session: {self.session_id}")
        
        self.diarization_running = False
        
        if hasattr(self, 'audio_source'):
            self.audio_source.stop()
        
        # Wait for diarization thread to finish (with timeout)
        if hasattr(self, 'diarization_thread') and self.diarization_thread.is_alive():
            self.diarization_thread.join(timeout=2.0)
        
        # Close RTTM writer
        if hasattr(self, 'rttm_writer'):
            try:
                self.rttm_writer.close()
            except:
                pass

# CORS middleware
@web.middleware
async def cors_handler(request, handler):
    if request.method == "OPTIONS":
        response = web.Response()
    else:
        response = await handler(request)

    response.headers['Access-Control-Allow-Origin'] = '*'
    response.headers['Access-Control-Allow-Methods'] = 'GET, POST, OPTIONS'
    response.headers['Access-Control-Allow-Headers'] = 'Content-Type'
    return response

async def offer_handler(request):
    """Handle WebRTC offer and create peer connection."""
    global pc, current_session
    
    try:
        data = await request.json()
        offer = RTCSessionDescription(sdp=data["sdp"], type=data["type"])

        # Clean up any existing connection
        if pc:
            await cleanup_connection()

        # Create new peer connection
        pc = RTCPeerConnection()
        session_id = str(uuid.uuid4())[:8]

        logger.info(f"Created peer connection: {session_id}")

        @pc.on("connectionstatechange")
        async def on_connectionstatechange():
            logger.info(f"Connection state: {pc.connectionState}")
            if pc.connectionState in ["failed", "closed"]:
                await cleanup_connection()

        @pc.on("track")
        def on_track(track):
            global current_session
            logger.info(f"Received {track.kind} track")

            if track.kind == "audio":
                # Create audio processing track
                current_session = AudioProcessingTrack(track)
                # Note: We don't add the processed track back to avoid echo
                logger.info("Started audio processing with Diart")

            @track.on("ended")
            async def on_ended():
                logger.info(f"Track {track.kind} ended")
                await cleanup_connection()

        # Set remote description and create answer
        await pc.setRemoteDescription(offer)
        answer = await pc.createAnswer()
        await pc.setLocalDescription(answer)

        return web.json_response({
            "sdp": pc.localDescription.sdp,
            "type": pc.localDescription.type
        })

    except Exception as e:
        logger.error(f"Error handling offer: {e}")
        await cleanup_connection()
        return web.json_response({"error": str(e)}, status=500)

async def stop_handler(request):
    """Handle stop request."""
    await cleanup_connection()
    return web.json_response({"status": "stopped"})

async def status_handler(request):
    """Handle status request."""
    global pc
    status = "disconnected"
    if pc and hasattr(pc, 'connectionState'):
        status = pc.connectionState
    return web.json_response({"status": status})

async def cleanup_connection():
    """Clean up WebRTC connection and resources."""
    global pc, current_session
    
    try:
        logger.info("Cleaning up connection...")
        
        # Stop current session
        if current_session:
            current_session.stop()
            current_session = None

        # Close peer connection
        if pc:
            await pc.close()
            pc = None

        logger.info("Connection cleaned up successfully")

    except Exception as e:
        logger.error(f"Cleanup error: {e}")

async def init_app():
    """Initialize the web application."""
    app = web.Application(middlewares=[cors_handler])
    app.router.add_post('/offer', offer_handler)
    app.router.add_post('/stop', stop_handler)
    app.router.add_get('/status', status_handler)
    
    # Add static file serving for testing
    app.router.add_get('/', lambda request: web.FileResponse('./index.html'))
    
    return app

async def cleanup_on_exit(app):
    """Cleanup when application exits."""
    await cleanup_connection()

def main():
    """Main entry point."""
    # Check for required token
    if not hf_token:
        logger.warning("No HuggingFace token found. Set HUGGINGFACE_TOKEN, HF_TOKEN, or token in your .env file")
        logger.warning("You may need to accept the pyannote model user conditions on HuggingFace Hub")
    
    # Create and run application
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    
    app = loop.run_until_complete(init_app())
    app.on_cleanup.append(cleanup_on_exit)
    
    print("=" * 60)
    print("🎙️  WebRTC + Diart Speaker Diarization Server")
    print("=" * 60)
    print("Server: http://localhost:8080")
    print("Status: Ready for React frontend connection")
    
    if hf_token:
        print("✅ HuggingFace token configured")
    else:
        print("⚠️  HuggingFace token not found - may cause issues")
    
    print("=" * 60)
    
    try:
        web.run_app(app, host='localhost', port=8080)
    except KeyboardInterrupt:
        print("\n🛑 Server stopped by user")
    except Exception as e:
        logger.error(f"Server error: {e}")

if __name__ == "__main__":
    main()