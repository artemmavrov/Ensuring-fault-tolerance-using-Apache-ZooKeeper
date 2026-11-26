import logging
import socket
import subprocess
import time

from kazoo.client import KazooClient
from kazoo.handlers.threading import KazooTimeoutError

HOSTS = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183"


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def status(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
            sock.sendall(b"srvr")
            return sock.recv(8192).decode().strip().replace("\n", " | ")
    except OSError as exc:
        return str(exc)


def wait_roles():
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        statuses = [status(port) for port in (2181, 2182, 2183)]
        if sum("Mode: leader" in s for s in statuses) == 1 and sum("Mode: follower" in s for s in statuses) == 2:
            return statuses
        time.sleep(1)
    raise TimeoutError(statuses)


def main():
    logging.basicConfig(level=logging.CRITICAL)
    statuses = wait_roles()
    print("$ srvr on all three servers", flush=True)
    for i, text in enumerate(statuses, 1):
        print(f"zoo{i}: {text}", flush=True)
    followers = [i for i, s in enumerate(statuses, 1) if "Mode: follower" in s]
    try:
        print(f"$ docker compose stop zoo{followers[0]}", flush=True)
        compose("stop", f"zoo{followers[0]}")
        zk = KazooClient(hosts=HOSTS, timeout=5)
        zk.start(timeout=15)
        zk.ensure_path("/quorum-test")
        zk.set("/quorum-test", b"write-with-two")
        print(f"two servers: write/read={zk.get('/quorum-test')[0].decode()}", flush=True)
        zk.stop(); zk.close()
        print(f"$ docker compose stop zoo{followers[1]}", flush=True)
        compose("stop", f"zoo{followers[1]}")
        time.sleep(5)
        zk = KazooClient(hosts=HOSTS, timeout=4)
        try:
            zk.start(timeout=8)
            print("ERROR: unexpected connection with one server", flush=True)
            raise RuntimeError("quorum unexpectedly available")
        except KazooTimeoutError:
            print("one server: client connection timed out; quorum unavailable", flush=True)
        finally:
            zk.stop(); zk.close()
    finally:
        compose("start", *(f"zoo{i}" for i in followers))
    wait_roles()
    print("$ zkCli.sh: create -e /ephemeral-demo alive; quit", flush=True)
    zk = KazooClient(hosts=HOSTS, timeout=10)
    zk.start()
    if zk.exists("/ephemeral-demo"):
        zk.delete("/ephemeral-demo")
    proc = subprocess.Popen(["docker", "compose", "exec", "-T", "zoo2", "sh", "-c", "(echo 'create -e /ephemeral-demo alive'; sleep 12; echo quit) | /apache-zookeeper-3.9.6-bin/bin/zkCli.sh -server localhost:2181"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        for _ in range(50):
            if zk.exists("/ephemeral-demo"):
                break
            if proc.poll() is not None:
                raise RuntimeError(proc.stdout.read())
            time.sleep(.2)
        print(f"while client open: exists={bool(zk.exists('/ephemeral-demo'))}", flush=True)
        output, _ = proc.communicate(timeout=25)
        print(output, flush=True)
        for _ in range(50):
            if not zk.exists("/ephemeral-demo"):
                break
            time.sleep(.2)
        print(f"after client quit: exists={bool(zk.exists('/ephemeral-demo'))}", flush=True)
        if zk.exists("/ephemeral-demo"):
            raise RuntimeError("ephemeral node still exists")
    finally:
        if proc.poll() is None:
            proc.kill()
        zk.stop(); zk.close()


if __name__ == "__main__":
    main()
