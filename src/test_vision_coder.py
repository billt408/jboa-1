import sys
import json
import base64
from io import BytesIO
import requests
from PIL import Image

OLLAMA_URL = "http://localhost:11434/api/generate"

def encode_resized_image(image_path: str, max_size: int = 896) -> str:
    with Image.open(image_path) as img:
        img.thumbnail((max_size, max_size))
        buf = BytesIO()
        img.save(buf, format="PNG")
        return base64.b64encode(buf.getvalue()).decode("utf-8")

def stream_ollama(payload: dict) -> str:
    payload["stream"] = True
    full_text = []
    with requests.post(OLLAMA_URL, json=payload, stream=True) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if line:
                chunk = json.loads(line)
                token = chunk.get("response", "")
                print(token, end="", flush=True)
                full_text.append(token)
    print("\n")
    return "".join(full_text)

def ask_multi_llm(user_prompt: str, image_path: str):
    img_b64 = encode_resized_image(image_path)

    print("1/2: Reading screenshot with gemma3:4b (20-40s image encoding on CPU, then streaming)...\n")
    vision_res = stream_ollama({
        "model": "gemma3:4b",
        "prompt": f"Extract all text, numbers, and errors from this image relevant to: {user_prompt}",
        "images": [img_b64],
        "options": {"num_thread": 4, "num_ctx": 4096}
    })

    print("2/2: Generating code with qwen2.5-coder:7b...\n")
    coder_prompt = (
        f"Visual context extracted from screenshot:\n{vision_res}\n\n"
        f"User request: {user_prompt}\n"
        f"Write clean, complete Python code to fulfill the request."
    )
    return stream_ollama({
        "model": "qwen2.5-coder:7b",
        "prompt": coder_prompt,
        "options": {"num_thread": 4, "num_ctx": 32768}
    })

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python test_vision_coder.py <path_to_image> [optional_prompt]")
        sys.exit(1)
    prompt = sys.argv[2] if len(sys.argv) > 2 else "Write a Python function to parse and evaluate these metrics."
    ask_multi_llm(prompt, sys.argv[1])
