"""
Deploy jurisprudencia-api to VPS as Docker container.
Uses paramiko for SSH/SFTP.
"""

import paramiko
import os
import time

# --- Config ---
HOST = os.environ.get("VPS_HOST", "76.13.71.141")
USER = os.environ.get("VPS_USER", "root")
PASSWORD = os.environ.get("VPS_PASSWORD", "")
if not PASSWORD:
    raise SystemExit("Set VPS_PASSWORD env var before running deploy_api.py")
REMOTE_DIR = "/opt/jurisprudencia-api"
CONTAINER_NAME = "jurisprudencia-api"
IMAGE_NAME = "jurisprudencia-api"

LOCAL_BASE = r"c:\Users\nicoq\OneDrive\Escritorio\AUTOMATIZACION IA\PROGRAMADOR N8N\jurisprudencia-argentina"

FILES_TO_TRANSFER = [
    ("api/main.py", "main.py"),
    ("api/requirements.txt", "requirements.txt"),
    ("api/Dockerfile", "Dockerfile"),
]

FRONTEND_FILE = ("frontend/index.html", "frontend/index.html")

DATABASE_URL = os.environ.get("DATABASE_URL", "")
if not DATABASE_URL:
    raise SystemExit("Set DATABASE_URL env var before running deploy_api.py")


def safe_print(text):
    """Print text safely, replacing non-encodable chars."""
    try:
        print(text)
    except UnicodeEncodeError:
        print(text.encode("ascii", errors="replace").decode("ascii"))


def ssh_exec(ssh, cmd, desc="", timeout=120):
    """Execute command via SSH, print output, return exit status."""
    if desc:
        safe_print(f"\n>>> {desc}")
    safe_print(f"$ {cmd}")
    stdin, stdout, stderr = ssh.exec_command(cmd, timeout=timeout)
    exit_status = stdout.channel.recv_exit_status()
    out = stdout.read().decode("utf-8", errors="replace").strip()
    err = stderr.read().decode("utf-8", errors="replace").strip()
    if out:
        safe_print(out)
    if err:
        safe_print(f"STDERR: {err}")
    safe_print(f"Exit status: {exit_status}")
    return exit_status, out, err


def main():
    print("=" * 60)
    print("Deploying Jurisprudencia API to VPS")
    print("=" * 60)

    # Connect
    print(f"\nConnecting to {HOST}...")
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(HOST, username=USER, password=PASSWORD, timeout=30)
    sftp = ssh.open_sftp()
    print("Connected.")

    # Step 1: Create remote directories
    ssh_exec(ssh, f"mkdir -p {REMOTE_DIR}/frontend", "Creating remote directories")

    # Step 2: Transfer API files
    print("\n>>> Transferring API files...")
    for local_rel, remote_rel in FILES_TO_TRANSFER:
        local_path = os.path.join(LOCAL_BASE, local_rel)
        remote_path = f"{REMOTE_DIR}/{remote_rel}"
        print(f"  {local_rel} -> {remote_path}")
        sftp.put(local_path, remote_path)
    print("API files transferred.")

    # Step 3: Transfer frontend
    print("\n>>> Transferring frontend...")
    local_path = os.path.join(LOCAL_BASE, FRONTEND_FILE[0])
    remote_path = f"{REMOTE_DIR}/{FRONTEND_FILE[1]}"
    print(f"  {FRONTEND_FILE[0]} -> {remote_path}")
    sftp.put(local_path, remote_path)
    print("Frontend transferred.")

    sftp.close()

    # Step 4: Verify files on remote
    ssh_exec(ssh, f"ls -la {REMOTE_DIR}/", "Listing remote directory")
    ssh_exec(ssh, f"ls -la {REMOTE_DIR}/frontend/", "Listing frontend directory")

    # Step 5: Stop and remove existing container (if any)
    ssh_exec(ssh, f"docker stop {CONTAINER_NAME} 2>/dev/null; docker rm {CONTAINER_NAME} 2>/dev/null",
             "Removing existing container (if any)")

    # Step 6: Build Docker image
    exit_status, out, err = ssh_exec(ssh, f"cd {REMOTE_DIR} && docker build -t {IMAGE_NAME} .",
                                      "Building Docker image", timeout=300)
    if exit_status != 0:
        print("\nERROR: Docker build failed!")
        ssh.close()
        return

    # Step 7: Run container
    run_cmd = (
        f"docker run -d "
        f"--name {CONTAINER_NAME} "
        f"--restart unless-stopped "
        f"-p 8080:8080 "
        f'-e DATABASE_URL="{DATABASE_URL}" '
        f"--link jurisprudencia-db:jurisprudencia-db "
        f"{IMAGE_NAME}"
    )
    exit_status, out, err = ssh_exec(ssh, run_cmd, "Starting Docker container")
    if exit_status != 0:
        print("\nERROR: Container start failed!")
        ssh.close()
        return

    container_id = out.strip()[:12]
    print(f"Container started: {container_id}")

    # Step 8: Wait a moment and check logs
    time.sleep(3)
    ssh_exec(ssh, f"docker logs {CONTAINER_NAME} 2>&1 | tail -20", "Container logs")

    # Step 9: Verify container is running
    ssh_exec(ssh, f"docker ps --filter name={CONTAINER_NAME}", "Container status")

    # Step 10: Test health endpoint
    time.sleep(2)
    exit_status, out, err = ssh_exec(ssh, "curl -s http://localhost:8080/health",
                                      "Testing /health endpoint")

    # Step 11: Test stats endpoint
    exit_status, out, err = ssh_exec(ssh, "curl -s http://localhost:8080/api/stats",
                                      "Testing /api/stats endpoint")

    # Step 12: Check if frontend file is accessible
    ssh_exec(ssh, f"wc -c {REMOTE_DIR}/frontend/index.html", "Frontend file size")

    print("\n" + "=" * 60)
    print("DEPLOYMENT COMPLETE")
    print("=" * 60)
    print(f"API running at: http://{HOST}:8080")
    print(f"Health check:   http://{HOST}:8080/health")
    print(f"Stats:          http://{HOST}:8080/api/stats")
    print(f"Search:         http://{HOST}:8080/api/search?q=test")
    print(f"\nFrontend file at: {REMOTE_DIR}/frontend/index.html")
    print("(Frontend serving needs to be configured - either via FastAPI StaticFiles or nginx)")

    ssh.close()


if __name__ == "__main__":
    main()
