#!/usr/bin/env python3
"""Fix Latin-1 encoding corruption in jurisprudencia DB via SSH."""

import paramiko
import base64
import time

VPS_HOST = "76.13.71.141"
VPS_PASS = ",Oj@S'nf'#YT-mb6x9u1"

# The fix script to run ON the VPS
FIX_SCRIPT = r'''#!/usr/bin/env python3
import subprocess, sys

REPLACEMENTS = [
    ("\xc3\xa1".encode().decode("utf-8","replace"), "a_ACCENT"),
]

# Use direct psql with dollar-quoting to avoid shell escaping issues
PAIRS = [
    ("Ã¡", "á"), ("Ã©", "é"), ("Ã\xad", "í"), ("Ã³", "ó"), ("Ãº", "ú"),
    ("Ã±", "ñ"), ("Ã¼", "ü"), ("Â°", "°"),
]

FIELDS = ["caratula", "sumario", "texto_completo", "tribunal", "magistrados", "actor", "demandado", "materia"]

def run_sql(sql):
    cmd = ["docker", "exec", "jurisprudencia-db", "psql", "-U", "juris_admin", "-d", "jurisprudencia", "-t", "-c", sql]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    return r.stdout.strip(), r.returncode

for field in FIELDS:
    for bad, good in PAIRS:
        sql = f"UPDATE fallos SET {field} = REPLACE({field}, E'{bad}', E'{good}') WHERE {field} LIKE E'%{bad}%';"
        out, rc = run_sql(sql)
        if "UPDATE 0" not in out and out:
            print(f"  {field}: {bad!r} -> {good}: {out}")

# Voces array
for bad, good in PAIRS:
    sql = f"UPDATE fallos SET voces = array(SELECT REPLACE(unnest(voces), E'{bad}', E'{good}')) WHERE voces::text LIKE E'%{bad}%';"
    out, rc = run_sql(sql)
    if "UPDATE 0" not in out and out:
        print(f"  voces: {bad!r} -> {good}: {out}")

print("DONE")
'''

def main():
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(VPS_HOST, username="root", password=VPS_PASS, timeout=15)
    print("Connected to VPS")

    # Upload script as base64
    b64 = base64.b64encode(FIX_SCRIPT.encode("utf-8")).decode("ascii")

    # Write to VPS
    stdin, stdout, stderr = ssh.exec_command(
        f'echo "{b64}" | base64 -d > /tmp/fix_enc.py',
        timeout=10
    )
    stdout.channel.recv_exit_status()
    print("Script uploaded")

    # Run in background
    stdin, stdout, stderr = ssh.exec_command(
        'nohup python3 /tmp/fix_enc.py > /tmp/fix_enc.log 2>&1 &',
        timeout=10
    )
    stdout.channel.recv_exit_status()
    print("Fix launched in background")

    # Wait and check
    time.sleep(5)
    stdin, stdout, stderr = ssh.exec_command('cat /tmp/fix_enc.log', timeout=10)
    log = stdout.read().decode("utf-8", errors="replace")
    print(f"Initial log:\n{log}")

    ssh.close()
    print("\nMonitor on VPS: tail -f /tmp/fix_enc.log")


if __name__ == "__main__":
    main()
