#!/usr/bin/env python3
import json
import os
import subprocess
import time
import uuid
import sys
from datetime import datetime

# Append bloodbank helper paths
BLOODBANK_PATH = "/home/delorenj/code/33GOD/bloodbank/services/agent-hooks"
if BLOODBANK_PATH not in sys.path:
    sys.path.insert(0, BLOODBANK_PATH)

try:
    from core.nats_publish import publish as nats_publish
    from core.envelope import build_envelope
except ImportError as e:
    print(f"Could not import Bloodbank client: {e}")
    # Fallback inline minimal publisher in case 33GOD repository path is missing/moved
    import socket
    def nats_publish(subject: str, body: bytes, *, client_name: str = "vexa-transcription-fallback") -> None:
        host = os.environ.get("BLOODBANK_NATS_HOST", "127.0.0.1")
        port = int(os.environ.get("BLOODBANK_NATS_PORT", "4222"))
        with socket.create_connection((host, port), timeout=3.0) as sock:
            f = sock.makefile("rwb", buffering=0)
            f.readline()  # discard server INFO
            connect_opts = {"verbose": False, "pedantic": False, "name": client_name}
            f.write(b"CONNECT " + json.dumps(connect_opts).encode("utf-8") + b"\r\n")
            f.write(b"PUB " + subject.encode("ascii") + b" " + str(len(body)).encode("ascii") + b"\r\n" + body + b"\r\n")
            f.write(b"PING\r\n")
            f.flush()
            f.readline()  # discard PONG

    KIND_MARKERS = {"event": "evt", "command": "cmd", "reply": "rpy"}

    def build_envelope(**kwargs):
        # Barebones CloudEvent envelope mirroring core.envelope under the
        # Bloodbank Event Naming Contract v1: the type is exactly
        # bloodbank.<domain>.<entity>.<action> and the subject is that same
        # string with the kind marker inserted after the vendor token. Derive
        # both from ce_type so the fallback can never publish a shape the real
        # builder would reject.
        ce_type = kwargs.get("ce_type")
        parts = ce_type.split(".")
        if len(parts) != 4:
            raise ValueError(f"type {ce_type!r} must be exactly 4 dotted tokens")
        vendor, domain, entity, action = parts
        marker = KIND_MARKERS[kwargs.get("kind", "event")]
        return {
            "specversion": "1.0",
            "id": kwargs.get("event_id") or str(uuid.uuid4()),
            "source": kwargs.get("source"),
            "type": ce_type,
            "subject": kwargs.get("subject") or f"{vendor}.{marker}.{domain}.{entity}.{action}",
            "time": datetime.utcnow().isoformat() + "Z",
            "datacontenttype": "application/json",
            "correlationid": kwargs.get("correlation_id"),
            "causationid": kwargs.get("causation_id"),
            "producer": kwargs.get("producer"),
            "service": kwargs.get("service"),
            "domain": domain,
            "kind": kwargs.get("kind", "event"),
            "actor": kwargs.get("actor"),
            "data": kwargs.get("data"),
            "ordering_key": kwargs.get("ordering_key")
        }

# Wait for nvidia-smi / GPU to be ready (up to 30 seconds)
gpu_ready = False
for i in range(10):
    try:
        res = subprocess.run(["nvidia-smi"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if res.returncode == 0:
            gpu_ready = True
            break
    except Exception:
        pass
    time.sleep(3)

if not gpu_ready:
    print("Nvidia GPU/driver not ready or available after timeout. Proceeding anyway.")

COMPOSE_FILE = "/home/delorenj/code/vexa/services/transcription-service/docker-compose.yml"
status = "unknown"

try:
    print("Checking transcription service container health...")
    # Check if workers are running
    res = subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "ps", "--format", "json"], capture_output=True, text=True)
    
    # Run compose up to ensure all services are started
    subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "up", "-d"], check=True)
    
    # Restart the load balancer Nginx container to resolve the DNS upstream resolution loop
    subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "restart", "transcription-api"], check=True)
    
    status = "recovered"
    print("Transcription stack successfully started and load balancer restarted.")
except Exception as e:
    status = "failed"
    print(f"Failed to auto-start transcription service stack: {e}")

# Build and publish CloudEvent to Bloodbank event bus
try:
    # Bloodbank Event Naming Contract v1: bloodbank.<domain>.<entity>.<action>,
    # four tokens, no version token. "vexa" is NOT an allowed domain (see
    # ALLOWED_DOMAINS in bloodbank/services/agent-hooks/core/validate.py) --
    # the allowed domain for transcription facts is "audio", and the vexa
    # identity moves into the payload alongside the rest of the service context.
    ce_type = "bloodbank.audio.transcription.started" if status == "recovered" else "bloodbank.audio.transcription.failed"
    correlation_id = str(uuid.uuid4())
    
    actor = {
        "type": "service",
        "agent_id": "service:vexa-transcription-monitor",
    }
    
    data = {
        # Product/repo identity lives here now that it is out of the type.
        "project": "vexa",
        "component": "transcription-service",
        "compose_file": COMPOSE_FILE,
        "status": status,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "message": "Transcription service workers and load balancer auto-started successfully." if status == "recovered" else "Transcription service auto-startup failed."
    }
    
    envelope = build_envelope(
        ce_type=ce_type,
        kind="event",
        source="urn:33god:vexa:transcription:monitor",
        producer="vexa-transcription-monitor",
        service="vexa-transcription",
        actor=actor,
        data=data,
        correlation_id=correlation_id,
        causation_id=correlation_id,
        ordering_key="service:vexa-transcription",
    )
    
    subject = envelope["subject"]
    body = json.dumps(envelope).encode("utf-8")
    
    nats_publish(subject, body, client_name="vexa-transcription-monitor")
    print(f"✅ Published Bloodbank system event on NATS subject: {subject}")
except Exception as e:
    print(f"❌ Failed to emit Bloodbank event: {e}")
