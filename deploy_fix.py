"""
Fix: port 8080 conflict - check what's using it, remove failed container, and re-run.
"""
import os
import paramiko
import time

HOST = os.environ.get("VPS_HOST", "76.13.71.141")
USER = os.environ.get("VPS_USER", "root")
PASSWORD = os.environ.get("VPS_PASSWORD", "")
if not PASSWORD:
    raise SystemExit("Set VPS_PASSWORD env var before running deploy_fix.py")

def safe_print(text):
    try:
        print(text)
    except UnicodeEncodeError:
        print(text.encode("ascii", errors="replace").decode("ascii"))

def ssh_exec(ssh, cmd, desc=""):
    if desc:
        safe_print(f"\n>>> {desc}")
    safe_print(f"$ {cmd}")
    stdin, stdout, stderr = ssh.exec_command(cmd, timeout=120)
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
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(HOST, username=USER, password=PASSWORD, timeout=30)
    print("Connected.")

    # Check what's on port 8080
    ssh_exec(ssh, "docker ps --format '{{.Names}} {{.Ports}}' | grep 8080", "Containers using port 8080")
    ssh_exec(ssh, "ss -tlnp | grep 8080", "Processes on port 8080")

    # Remove the failed container
    ssh_exec(ssh, "docker rm -f jurisprudencia-api 2>/dev/null", "Remove failed container")

    # Check all docker containers
    ssh_exec(ssh, "docker ps -a --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'", "All containers")

    # Try port 8081 instead
    DATABASE_URL = os.environ.get("DATABASE_URL", "")
    if not DATABASE_URL:
        raise SystemExit("Set DATABASE_URL env var (postgresql://...)")
    run_cmd = (
        f"docker run -d "
        f"--name jurisprudencia-api "
        f"--restart unless-stopped "
        f"-p 8081:8080 "
        f'-e DATABASE_URL="{DATABASE_URL}" '
        f"--link jurisprudencia-db:jurisprudencia-db "
        f"jurisprudencia-api"
    )
    exit_status, out, err = ssh_exec(ssh, run_cmd, "Starting container on port 8081")

    if exit_status != 0:
        print("\nFailed on 8081 too. Trying to find and stop whatever is on 8080...")
        # Maybe it's ComfyUI or something else - let's check
        ssh_exec(ssh, "docker ps", "All running containers")
        ssh.close()
        return

    time.sleep(3)
    ssh_exec(ssh, "docker logs jurisprudencia-api 2>&1 | tail -20", "Container logs")
    ssh_exec(ssh, "docker ps --filter name=jurisprudencia-api", "Container status")

    # Test endpoints
    time.sleep(2)
    ssh_exec(ssh, "curl -s http://localhost:8081/health", "Testing /health")
    ssh_exec(ssh, "curl -s http://localhost:8081/api/stats | head -c 500", "Testing /api/stats")

    print(f"\nAPI running at: http://{HOST}:8081")
    print(f"Health: http://{HOST}:8081/health")
    print(f"Stats: http://{HOST}:8081/api/stats")
    print(f"Search: http://{HOST}:8081/api/search?q=test")

    ssh.close()

if __name__ == "__main__":
    main()
