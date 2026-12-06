import os, re, uuid, threading, subprocess, tempfile, time, shutil
from pathlib import Path
from urllib.parse import urlparse
from flask import Flask, request, jsonify, send_file, render_template, abort

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 16 * 1024
JOBS = {}
LOCK = threading.Lock()
ACTIVE = 0
MAX_ACTIVE = int(os.environ.get("MAX_CONCURRENT_DOWNLOADS", "2"))
DOWNLOAD_TOKEN = os.environ.get("DOWNLOAD_TOKEN", "").strip()
BASE = Path(os.environ.get("JOB_DIR", "/tmp/media-jobs"))
BASE.mkdir(parents=True, exist_ok=True)

def valid_youtube_url(value):
    try:
        p = urlparse(value)
        host = (p.hostname or "").lower()
        allowed = host in {"youtu.be", "youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtube-nocookie.com", "www.youtube-nocookie.com"}
        return p.scheme in {"http", "https"} and allowed
    except Exception:
        return False

def worker(job_id, payload):
    global ACTIVE
    job_dir = BASE / job_id
    job_dir.mkdir(parents=True, exist_ok=True)
    try:
        url, mode = payload["url"], payload["mode"]
        output = str(job_dir / "%(title).120B_%(id)s.%(ext)s")
        cmd = ["yt-dlp", "--no-playlist", "--no-warnings", "--restrict-filenames",
               "--output", output, "--print", "after_move:filepath"]
        if mode == "audio":
            bitrate = str(payload.get("bitrate", "320"))
            if bitrate not in {"128", "192", "256", "320"}:
                raise ValueError("Invalid MP3 bitrate.")
            cmd += ["-x", "--audio-format", "mp3", "--audio-quality", bitrate + "K"]
        else:
            q = str(payload.get("quality", "1080"))
            if q == "best":
                fmt = "bv*+ba/b"
            elif q in {"240", "360", "480", "720", "1080", "1440", "2160"}:
                fmt = f"bv*[height<={q}]+ba/b[height<={q}]/b[height<={q}]"
            else:
                raise ValueError("Unsupported video quality.")
            cmd += ["-f", fmt, "--merge-output-format", "mp4"]
        cmd.append(url)
        with LOCK:
            JOBS[job_id]["message"] = "Downloading and converting…"
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60*60, check=False)
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "Download failed").strip()
            # Keep errors concise and avoid leaking internal paths.
            raise RuntimeError(err[-1100:])
        candidates = [p for p in job_dir.iterdir() if p.is_file() and not p.name.endswith((".part", ".jpg", ".webp", ".png", ".json"))]
        if not candidates:
            raise RuntimeError("Output file was not created. Try a lower quality or another permitted video.")
        result = max(candidates, key=lambda p: p.stat().st_mtime)
        with LOCK:
            JOBS[job_id].update(state="done", message="Ready to download.", filename=result.name, path=str(result))
    except subprocess.TimeoutExpired:
        with LOCK:
            JOBS[job_id].update(state="error", message="Download timed out after 60 minutes.")
    except Exception as exc:
        msg = str(exc)
        if "Sign in" in msg or "login" in msg.lower():
            msg = "This video requires sign-in or restricted access. This app does not bypass access controls."
        with LOCK:
            JOBS[job_id].update(state="error", message=msg[:1000])
    finally:
        with LOCK:
            ACTIVE -= 1

@app.get("/")
def home():
    return render_template("index.html", token_required=bool(DOWNLOAD_TOKEN))

@app.get("/health")
def health():
    return jsonify(ok=True)

@app.post("/api/start")
def start():
    global ACTIVE
    data = request.get_json(silent=True) or {}
    url = str(data.get("url", "")).strip()
    mode = data.get("mode")
    if not valid_youtube_url(url):
        return jsonify(error="Please paste a valid YouTube URL."), 400
    if mode not in {"video", "audio"}:
        return jsonify(error="Choose video or MP3."), 400
    if DOWNLOAD_TOKEN and data.get("token", "") != DOWNLOAD_TOKEN:
        return jsonify(error="Incorrect site access code."), 403
    with LOCK:
        if ACTIVE >= MAX_ACTIVE:
            return jsonify(error="Server is busy. Try again in a minute."), 429
        ACTIVE += 1
        job_id = uuid.uuid4().hex
        JOBS[job_id] = {"state":"running", "message":"Queued…", "created":time.time()}
    threading.Thread(target=worker, args=(job_id, data), daemon=True).start()
    return jsonify(id=job_id)

@app.get("/api/status/<job_id>")
def status(job_id):
    with LOCK:
        job = JOBS.get(job_id)
        if not job:
            return jsonify(error="Job not found or expired."), 404
        return jsonify({k:v for k,v in job.items() if k not in {"path", "created"}})

@app.get("/api/file/<job_id>")
def file(job_id):
    with LOCK:
        job = JOBS.get(job_id)
        if not job or job.get("state") != "done":
            abort(404)
        path = Path(job["path"])
        filename = job["filename"]
    if not path.is_file():
        abort(404)
    return send_file(path, as_attachment=True, download_name=filename, conditional=True)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "10000")))
