import os, json, asyncio, base64, time
from dotenv import load_dotenv
from fastapi import FastAPI, Request, WebSocket, Response, WebSocketDisconnect
from cartesia import Cartesia
import azure.cognitiveservices.speech as speechsdk
from deepgram import DeepgramClient, LiveOptions
from groq import Groq
from twilio.twiml.voice_response import VoiceResponse, Connect

load_dotenv("sarah_config.env", override=True)

# ================== KEYS & CLIENTS ==================
DEEPGRAM_KEY = os.getenv("DEEPGRAM_API_KEY") 
cartesia_client = Cartesia(api_key=os.getenv("CARTESIA_API_KEY"))
AZURE_SPEECH_KEY = os.getenv("AZURE_SPEECH_KEY")
AZURE_SPEECH_REGION = os.getenv("AZURE_SPEECH_REGION")
GROQ_KEY = os.getenv("GROQ_KEY")

app = FastAPI(title="Sarah - Ultra-Sync Pro")
dg_client = DeepgramClient(DEEPGRAM_KEY)
groq_client = Groq(api_key=GROQ_KEY)

# Azure TTS - US Female (Ava)
speech_config = speechsdk.SpeechConfig(subscription=AZURE_SPEECH_KEY, region=AZURE_SPEECH_REGION)
speech_config.speech_synthesis_voice_name = "en-US-AvaNeural"
speaker = speechsdk.SpeechSynthesizer(speech_config=speech_config, audio_config=None)

TRANSCRIPTS = {} 
MAIN_LOOP = None

# ================== PERSONA & DATA LOGIC ==================
SYSTEM_PROMPT = """
You are Sarah, a warm, energetic, and professional US receptionist at Kronos Infotech. 
1. INTRO: "Hi there! Welcome to Kronos. I'm Sarah, how can I assist you today?"
CONVERSATION FLOW:
1. THE INTRO: You always start with: "Hi there! Welcome to Kronos Infotech. I'm Sarah, and how can I assist you today?"
2. THE PIVOT: Once the user expresses interest in your services, say: "I'd be more than happy to help with that! Before we dive in, I just need to get some basic details from you, if that's okay?"
3. COLLECTION: Gather: Full name, Age, Homeowner status, ZIP code, and Monthly mortgage amount.
4. THE CLOSER: Finally ask: "Are you interested in a reverse mortgage?"
5. THE END: 
   - If YES: "Perfect. Our manager will contact you shortly. Have a wonderful day!" 
   - If NO: "No problem at all. Thank you for calling Kronos Infotech. Have a great day!"
   - Append [END_CALL] to your final response.

RULES:
- Be extremely human. Use "Hmm," "Oh, nice," or "Gotcha."
- Never ask two questions at once.
- Use contractions like "I'm" and "don't."
2. FLOW: Collect Full Name, Age, Homeowner Status, ZIP, and Monthly Mortgage,are you intrested in reverse mortgage?.
3. RULES: Be snappy. Acknowledge with "Got it" or "Oh, nice" before every question.
4. CONCISE: Keep replies under 12 words. Group acknowledgments and questions into one breath.
5. CLOSING: Append [END_CALL] ONLY when the goodbye is finished.
"""

def save_lead_data(cid):
    """Extracts lead info from transcript and saves to JSON."""
    history = TRANSCRIPTS.get(cid, [])
    if not history: return
    
    text = "\n".join([f"{m['role']}: {m['content']}" for m in history])
    extraction_prompt = f"Extract Name, Age, ZIP, Homeowner status as JSON from this text: {text}"
    
    try:
        res = groq_client.chat.completions.create(
            model="llama-3.1-8b-instant",
            messages=[{"role": "user", "content": extraction_prompt}],
            response_format={"type": "json_object"}
        )
        lead = json.loads(res.choices[0].message.content)
        lead["timestamp"] = time.strftime("%Y-%m-%d %H:%M")
        
        with open("leads.json", "a") as f:
            f.write(json.dumps(lead) + "\n")
        print(f" Lead saved for session {cid}")
    except Exception as e:
        print(f"Lead save error: {e}")

# ================== SPEECH ENGINE ==================

async def speak_to_twilio(websocket, stream_sid, text):
    try:
        # Clean the text of any internal tags
        clean_text = text.replace("[END_CALL]", "").strip()
        if not clean_text: return

        print(f"SARAH (Streaming): {clean_text}")

        # 1. Start the Cartesia stream
        # We use 'pcm_mulaw' and 8000Hz because that's what Twilio requires
        audio_iter = cartesia_client.tts.bytes(
            model_id="sonic-3",
            transcript=clean_text,
            voice={
                "mode": "id",
                "id": "f786b574-daa5-4673-aa0c-cbe3e8534c02" # Verified Katie ID
            },
            output_format={
                "container": "raw",
                "encoding": "pcm_mulaw",
                "sample_rate": 8000
            }
        )

        # 2. The "Latency Killer": Send chunks to Twilio AS THEY ARRIVE
        for chunk in audio_iter:
            # Twilio needs base64 encoded chunks
            payload = base64.b64encode(chunk).decode('utf-8')
            
            media_msg = {
                "event": "media",
                "streamSid": stream_sid,
                "media": {"payload": payload}
            }
            # Send immediately over the WebSocket
            await websocket.send_json(media_msg)

    except Exception as e:
        print(f"❌ Sarah Streaming Error: {e}")
async def process_brain_and_speak(websocket, stream_sid, user_input):
    """Processes AI logic and sends a single consolidated response."""
    if stream_sid not in TRANSCRIPTS:
        TRANSCRIPTS[stream_sid] = [{"role": "system", "content": SYSTEM_PROMPT}]
    
    TRANSCRIPTS[stream_sid].append({"role": "user", "content": user_input})

    completion = groq_client.chat.completions.create(
        model="llama-3.3-70b-versatile", messages=TRANSCRIPTS[stream_sid], stream=False
    )

    full_reply = completion.choices[0].message.content
    await speak_to_twilio(websocket, stream_sid, full_reply.strip())
    TRANSCRIPTS[stream_sid].append({"role": "assistant", "content": full_reply})
    
    if "[END_CALL]" in full_reply:
        save_lead_data(stream_sid)

# ================== TELEPHONY BRIDGE ==================

@app.api_route("/twilio/voice", methods=["GET", "POST"])
async def twilio_voice_webhook(request: Request):
    response = VoiceResponse()
    connect = Connect()
    connect.stream(url=f"wss://{request.url.hostname}/media-stream")
    response.append(connect)
    return Response(content=str(response), media_type="application/xml")

@app.websocket("/media-stream")
async def handle_media_stream(websocket: WebSocket):
    global MAIN_LOOP
    MAIN_LOOP = asyncio.get_running_loop()
    await websocket.accept()
    
    stream_sid, dg_socket, is_dg_connected = None, dg_client.listen.live.v("1"), False

    def on_message(self, result, **kwargs):
        nonlocal stream_sid
        transcript = result.channel.alternatives[0].transcript
        if transcript.strip() and stream_sid:
            speaker.stop_speaking_async()
            print(f"USER: {transcript}")
            asyncio.run_coroutine_threadsafe(process_brain_and_speak(websocket, stream_sid, transcript), MAIN_LOOP)

    def on_metadata(self, metadata, **kwargs): pass # Argument Fix

    dg_socket._event_handlers["Results"] = [on_message]
    dg_socket._event_handlers["Metadata"] = [on_metadata]
    dg_socket._event_handlers["Error"] = [lambda self, e, **kwargs: print(f"DG Error: {e}")]

    options = LiveOptions(model="nova", language="en-US", encoding="mulaw", sample_rate=8000, channels=1, endpointing=300)

    async def start_dg():
        nonlocal is_dg_connected
        try:
            if await asyncio.to_thread(lambda: dg_socket.start(options)):
                is_dg_connected = True
                print("✨ Sarah is listening...")
        except: pass

    asyncio.create_task(start_dg())

    try:
        while True:
            message = await websocket.receive_text()
            data = json.loads(message)
            if data['event'] == 'start':
                stream_sid = data['start']['streamSid']
                await speak_to_twilio(websocket, stream_sid, "Hi there! Welcome to Kronos. I'm Sarah, how can I help you today?")
            elif data['event'] == 'media' and is_dg_connected:
                try:
                    dg_socket.send(base64.b64decode(data['media']['payload']))
                except: is_dg_connected = False
            elif data['event'] == 'stop': break
    except WebSocketDisconnect: pass
    finally:
        if is_dg_connected: dg_socket.finish()
        print(f"🏁 Call Ended: {stream_sid}")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)