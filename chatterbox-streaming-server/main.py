import os
import requests
from fastapi import FastAPI, HTTPException, status
from fastapi.responses import StreamingResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="Chatterbox Streaming API")

# Enable CORS for frontend access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Configuration
# This points to the 'voices' folder in the container/root
VOICE_DIR = os.path.join(os.path.dirname(__file__), "voices")
# The internal Docker URL for the TTS engine
CHATTERBOX_URL = os.getenv("CHATTERBOX_URL", "http://tts-service:5123/v1/audio/speech/stream/upload")

@app.get("/health")
def health_check():
    return {"status": "ok", "service": "streaming-api"}

@app.get("/voices")
def list_voices():
    """List available voice IDs based on files in the voices directory."""
    if not os.path.exists(VOICE_DIR):
        return {"voices": []}
    
    files = [f for f in os.listdir(VOICE_DIR) if f.endswith(".wav")]
    # voice_id is just the filename without extension (e.g. 'alex.wav' -> 'alex')
    voices = [{"id": f.rsplit('.', 1)[0], "filename": f} for f in files]
    return {"voices": voices}

@app.post("/stream")
async def handle_tts_stream(
    text: str, 
    voice_id: str, 
    strategy: str = "word",
    speed: str = "balanced"
):
    """
    Handles the TTS request.
    1. Looks for voices/{voice_id}.wav
    2. Uploads it to the TTS engine
    3. Streams the audio back
    """
    
    # Security check: prevent directory traversal
    safe_voice_id = os.path.basename(voice_id)
    voice_path = os.path.join(VOICE_DIR, f"{safe_voice_id}.wav")
    
    if not os.path.exists(voice_path):
        raise HTTPException(
            status_code=404, 
            detail=f"Voice ID '{safe_voice_id}' not found in voices directory."
        )

    try:
        # Prepare the multipart upload
        # We need to open the file in binary mode
        files = {
            'voice_file': (f"{safe_voice_id}.wav", open(voice_path, 'rb'), 'audio/wav')
        }
        
        # specific optimizations for mobile
        chunk_size = 200
        if strategy == 'word':
            chunk_size = 30
        elif strategy == 'paragraph':
            chunk_size = 400

        data = {
            'input': text,
            'streaming_strategy': strategy,
            'streaming_chunk_size': chunk_size,
            'streaming_quality': speed
        }

        # Stream=True is critical
        print(f"Sending request to TTS engine for voice: {safe_voice_id}")
        tts_response = requests.post(CHATTERBOX_URL, files=files, data=data, stream=True)
        
        if tts_response.status_code != 200:
            print(f"TTS Error: {tts_response.text}")
            raise HTTPException(
                status_code=tts_response.status_code, 
                detail=f"TTS Engine Error: {tts_response.text}"
            )

        return StreamingResponse(
            tts_response.iter_content(chunk_size=4096),
            media_type="audio/wav"
        )

    except Exception as e:
        print(f"Stream Error: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))
