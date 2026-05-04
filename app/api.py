from fastapi import FastAPI

app = FastAPI(
    title="Multimodal Video Search",
    description="Netflix-style multimodal video search — YOLO + Whisper + spaCy + Elasticsearch",
    version="0.1.0",
)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "multimodal-video-search", "version": "0.1.0"}
