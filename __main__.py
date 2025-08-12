import asyncio
import json
import logging
import os
from pathlib import Path
import random # To simulate diarization results

from aiohttp import web
import aiohttp_cors
from aiortc import RTCPeerConnection, RTCSessionDescription
from aiortc.contrib.media import MediaRecorder

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global sets to keep track of active connections
pcs = set()
websockets = set() # Store active WebSocket connections
ROOT = Path(__file__).parent

# --- Diarization Simulation ---
async def simulate_diarization(app):
    """A background task to simulate receiving diarization results."""
    speakers = ["SPEAKER_00", "SPEAKER_01"]
    while True:
        await asyncio.sleep(random.uniform(2, 5)) # Wait for a few seconds
        if websockets: # Only send if there are connected clients
            speaker = random.choice(speakers)
            message = {"type": "diarization", "speaker": speaker}
            # Send the update to all connected WebSocket clients
            await asyncio.gather(*(ws.send_json(message) for ws in websockets))
            logger.info(f"Sent diarization update: {message}")

async def start_background_tasks(app):
    app['diarization_simulator'] = asyncio.create_task(simulate_diarization(app))

async def cleanup_background_tasks(app):
    app['diarization_simulator'].cancel()
    try:
        await app['diarization_simulator']
    except asyncio.CancelledError:
        pass # Task cancellation is expected

# --- WebRTC and HTTP Handlers ---
async def index(request):
    """Serves the main HTML file."""
    try:
        content = open(Path(ROOT, "index.html"), "r").read()
        return web.Response(content_type="text/html", text=content)
    except FileNotFoundError:
        return web.Response(status=404, text="index.html not found.")

async def offer(request):
    """Handles the WebRTC offer from the client."""
    params = await request.json()
    offer = RTCSessionDescription(sdp=params["sdp"], type=params["type"])

    pc = RTCPeerConnection()
    pcs.add(pc)
    
    output_path = ROOT / "output.wav"
    recorder = MediaRecorder(str(output_path))

    @pc.on("connectionstatechange")
    async def on_connectionstatechange():
        logger.info(f"Connection state is {pc.connectionState}")
        if pc.connectionState in ["failed", "closed", "disconnected"]:
            await pc.close()
            pcs.discard(pc)
            await recorder.stop()

    @pc.on("track")
    async def on_track(track):
        logger.info(f"Track {track.kind} received")
        if track.kind == "audio":
            recorder.add_track(track)
        
        @track.on("ended")
        async def on_ended():
            logger.info(f"Track {track.kind} ended")
            await recorder.stop()

    await pc.setRemoteDescription(offer)
    await recorder.start()

    answer = await pc.createAnswer()
    await pc.setLocalDescription(answer)

    logger.info("Peer connection created and answer sent.")
    return web.Response(
        content_type="application/json",
        text=json.dumps({"sdp": pc.localDescription.sdp, "type": pc.localDescription.type}),
    )

async def stop_streaming(request):
    """Endpoint to handle graceful cleanup."""
    logger.info("Stop request received. Closing all peer connections.")
    coros = [pc.close() for pc in pcs]
    await asyncio.gather(*coros)
    pcs.clear()
    return web.Response(status=200)

# --- WebSocket Handler ---
async def websocket_handler(request):
    """Handles WebSocket connections for sending live updates."""
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    websockets.add(ws)
    logger.info("WebSocket connection established.")
    
    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.TEXT:
                logger.info(f"Received WebSocket message: {msg.data}")
            elif msg.type == web.WSMsgType.ERROR:
                logger.error(f"WebSocket connection closed with exception {ws.exception()}")
    finally:
        websockets.discard(ws)
        logger.info("WebSocket connection closed.")
        
    return ws

# --- Application Setup ---
async def on_shutdown(app):
    """Clean up connections on server shutdown."""
    logger.info("Server shutting down. Closing all connections.")
    for ws in websockets:
        await ws.close(code=web.WSCloseCode.GOING_AWAY, message='Server shutdown')
    coros = [pc.close() for pc in pcs]
    await asyncio.gather(*coros)
    pcs.clear()

if __name__ == "__main__":
    app = web.Application()
    
    # Add startup and cleanup tasks
    app.on_startup.append(start_background_tasks)
    app.on_cleanup.append(cleanup_background_tasks)
    app.on_shutdown.append(on_shutdown)

    # Configure CORS
    cors = aiohttp_cors.setup(app, defaults={
        "*": aiohttp_cors.ResourceOptions(
            allow_credentials=True,
            expose_headers="*",
            allow_headers="*",
            allow_methods="*", # Allow all methods
        )
    })

    # --- Corrected Route and CORS Registration ---
    # Add WebSocket route FIRST, without CORS middleware.
    app.router.add_route("GET", "/ws", websocket_handler)

    # Add standard HTTP routes and apply CORS to them.
    # This is a more robust method.
    offer_resource = cors.add(app.router.add_resource("/offer"))
    cors.add(offer_resource.add_route("POST", offer))

    stop_resource = cors.add(app.router.add_resource("/stop"))
    cors.add(stop_resource.add_route("POST", stop_streaming))
    
    index_resource = cors.add(app.router.add_resource("/"))
    cors.add(index_resource.add_route("GET", index))
    
    logger.info("======== Starting server on http://0.0.0.0:8080 ========")
    web.run_app(app, host="0.0.0.0", port=8080)
import asyncio
import json
import logging
import os
from pathlib import Path
import random # To simulate diarization results

from aiohttp import web
import aiohttp_cors
from aiortc import RTCPeerConnection, RTCSessionDescription
from aiortc.contrib.media import MediaRecorder

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global sets to keep track of active connections
pcs = set()
websockets = set() # Store active WebSocket connections
ROOT = Path(__file__).parent

# --- Diarization Simulation ---
async def simulate_diarization(app):
    """A background task to simulate receiving diarization results."""
    speakers = ["SPEAKER_00", "SPEAKER_01"]
    while True:
        await asyncio.sleep(random.uniform(2, 5)) # Wait for a few seconds
        if websockets: # Only send if there are connected clients
            speaker = random.choice(speakers)
            message = {"type": "diarization", "speaker": speaker}
            # Send the update to all connected WebSocket clients
            await asyncio.gather(*(ws.send_json(message) for ws in websockets), return_exceptions=True)
            logger.info(f"Sent diarization update: {message}")

async def start_background_tasks(app):
    app['diarization_simulator'] = asyncio.create_task(simulate_diarization(app))

async def cleanup_background_tasks(app):
    app['diarization_simulator'].cancel()
    try:
        await app['diarization_simulator']
    except asyncio.CancelledError:
        pass # Task cancellation is expected

# --- WebRTC and HTTP Handlers ---
async def index(request):
    """Serves the main HTML file."""
    try:
        content = open(Path(ROOT, "index.html"), "r").read()
        return web.Response(content_type="text/html", text=content)
    except FileNotFoundError:
        return web.Response(status=404, text="index.html not found.")

async def offer(request):
    """Handles the WebRTC offer from the client."""
    params = await request.json()
    offer = RTCSessionDescription(sdp=params["sdp"], type=params["type"])

    pc = RTCPeerConnection()
    pcs.add(pc)
    
    output_path = ROOT / "output.wav"
    recorder = MediaRecorder(str(output_path))

    @pc.on("connectionstatechange")
    async def on_connectionstatechange():
        logger.info(f"Connection state is {pc.connectionState}")
        if pc.connectionState in ["failed", "closed", "disconnected"]:
            await pc.close()
            pcs.discard(pc)
            await recorder.stop()

    @pc.on("track")
    async def on_track(track):
        logger.info(f"Track {track.kind} received")
        if track.kind == "audio":
            recorder.add_track(track)
        
        @track.on("ended")
        async def on_ended():
            logger.info(f"Track {track.kind} ended")
            await recorder.stop()

    await pc.setRemoteDescription(offer)
    await recorder.start()

    answer = await pc.createAnswer()
    await pc.setLocalDescription(answer)

    logger.info("Peer connection created and answer sent.")
    return web.Response(
        content_type="application/json",
        text=json.dumps({"sdp": pc.localDescription.sdp, "type": pc.localDescription.type}),
    )

async def stop_streaming(request):
    """Endpoint to handle graceful cleanup."""
    logger.info("Stop request received. Closing all peer connections.")
    coros = [pc.close() for pc in pcs]
    await asyncio.gather(*coros)
    pcs.clear()
    return web.Response(status=200)

# --- WebSocket Handler ---
async def websocket_handler(request):
    """Handles WebSocket connections for sending live updates."""
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    websockets.add(ws)
    logger.info("WebSocket connection established.")
    
    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.TEXT:
                logger.info(f"Received WebSocket message: {msg.data}")
            elif msg.type == web.WSMsgType.ERROR:
                logger.error(f"WebSocket connection closed with exception {ws.exception()}")
    finally:
        websockets.discard(ws)
        logger.info("WebSocket connection closed.")
        
    return ws

# --- Application Setup ---
async def on_shutdown(app):
    """Clean up connections on server shutdown."""
    logger.info("Server shutting down. Closing all connections.")
    for ws in websockets:
        await ws.close(code=web.WSCloseCode.GOING_AWAY, message='Server shutdown')
    coros = [pc.close() for pc in pcs]
    await asyncio.gather(*coros)
    pcs.clear()

if __name__ == "__main__":
    app = web.Application()
    
    # Add startup and cleanup tasks
    app.on_startup.append(start_background_tasks)
    app.on_cleanup.append(cleanup_background_tasks)
    app.on_shutdown.append(on_shutdown)

    # Configure CORS to apply to all routes
    cors = aiohttp_cors.setup(app, defaults={
        "*": aiohttp_cors.ResourceOptions(
            allow_credentials=True,
            expose_headers="*",
            allow_headers="*",
            allow_methods="*", # Allow all methods including GET, POST, OPTIONS
        )
    })

    # Add all routes to the application
    app.router.add_get("/", index)
    app.router.add_post("/offer", offer)
    app.router.add_post("/stop", stop_streaming)
    app.router.add_get("/ws", websocket_handler)

    # Apply CORS to all registered routes. This is the key fix.
    for route in list(app.router.routes()):
        cors.add(route)
    
    logger.info("======== Starting server on http://0.0.0.0:8080 ========")
    web.run_app(app, host="0.0.0.0", port=8080)
