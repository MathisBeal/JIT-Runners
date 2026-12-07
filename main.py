import hashlib
import hmac
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import docker
import jwt
import requests
from fastapi import FastAPI, Header, HTTPException, Request

# Configuration des logs propres
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("orchestrator")

app = FastAPI()
docker_client = docker.from_env()

# Variables d'environnement
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"].encode()
APP_ID = os.environ["GITHUB_APP_ID"]
INSTALLATION_ID = os.environ["GITHUB_INSTALLATION_ID"]
MAX_CONCURRENT_RUNNERS = int(os.getenv("MAX_CONCURRENT_RUNNERS", "2"))
RUNNER_IMAGE = os.getenv("RUNNER_IMAGE", "ghcr.io/actions/actions-runner:latest")

with open("/opt/github-orchestrator/private-key.pem", "r") as f:
    PRIVATE_KEY = f.read()

# Limiteur de concurrence (évite de saturer la RAM/CPU de la machine)
runner_semaphore = threading.Semaphore(MAX_CONCURRENT_RUNNERS)
executor = ThreadPoolExecutor(max_workers=10)


def get_installation_token() -> str:
    now = int(time.time())
    payload = {"iat": now - 60, "exp": now + 540, "iss": APP_ID}
    encoded_jwt = jwt.encode(payload, PRIVATE_KEY, algorithm="RS256")
    res = requests.post(
        f"https://api.github.com/app/installations/{INSTALLATION_ID}/access_tokens",
        headers={
            "Authorization": f"Bearer {encoded_jwt}",
            "Accept": "application/vnd.github+json",
        },
        timeout=10,
    )
    res.raise_for_status()
    return res.json()["token"]


def spawn_ephemeral_runner(repo_full_name: str, job_id: int):
    # Attend qu'un slot se libère si MAX_CONCURRENT_RUNNERS est atteint
    with runner_semaphore:
        logger.info(f"[Job {job_id}] Slot acquis. Génération de la config JIT...")
        try:
            token = get_installation_token()
            jit_res = requests.post(
                f"https://api.github.com/repos/{repo_full_name}/actions/runners/generate-jitconfig",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/vnd.github+json",
                },
                json={
                    "name": f"jit-runner-{job_id}",
                    "runner_group_id": 1,
                    "labels": ["self-hosted", "linux", "jit"],
                    "work_folder": "_work",
                },
                timeout=10,
            )
            jit_res.raise_for_status()
            encoded_jit = jit_res.json()["encoded_jit_config"]

            logger.info(f"[Job {job_id}] Démarrage du conteneur éphémère...")
            container = docker_client.containers.run(
                image=RUNNER_IMAGE,
                command=["./run.sh", "--jitconfig", encoded_jit],
                name=f"gh-runner-{job_id}",
                remove=True,  # Destruction auto à la fin
                detach=True,
                tmpfs={"/home/runner/_work": "size=2G,exec"},
                mem_limit="4g",  # Sécurité : empêche un job de tuer l'hôte
                security_opt=["no-new-privileges:true"],
                cap_drop=["ALL"],
            )

            # On attend la fin du conteneur pour libérer le sémaphore au bon moment
            exit_status = container.wait()
            logger.info(f"[Job {job_id}] Terminé (code: {exit_status.get('StatusCode')}). Conteneur détruit.")

        except Exception as e:
            logger.error(f"[Job {job_id}] Erreur critique : {e}")


@app.post("/webhook", status_code=202)
async def github_webhook(
    request: Request,
    x_hub_signature_256: str = Header(None),
    x_github_event: str = Header(None),
):
    raw_body = await request.body()

    # 1. Vérification HMAC
    if not x_hub_signature_256:
        raise HTTPException(status_code=401, detail="Signature manquante")
    expected_sig = "sha256=" + hmac.new(WEBHOOK_SECRET, raw_body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(x_hub_signature_256, expected_sig):
        raise HTTPException(status_code=401, detail="Signature invalide")

    if x_github_event == "ping":
        return {"status": "pong"}

    if x_github_event != "workflow_job":
        return {"status": "ignored_event"}

    data = await request.json()
    if data.get("action") == "queued":
        labels = data.get("workflow_job", {}).get("labels", [])
        if "jit" in labels:
            repo_name = data["repository"]["full_name"]
            job_id = data["workflow_job"]["id"]
            logger.info(f"[Job {job_id}] Reçu pour {repo_name}. Mise en file d'attente.")
            # Exécution en arrière-plan pour répondre immédiatement 202 à GitHub
            executor.submit(spawn_ephemeral_runner, repo_name, job_id)

    return {"status": "accepted"}

