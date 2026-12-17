from pathlib import Path
import subprocess
import sys
import os


def _run(cmd, cwd: Path | None = None, env: dict | None = None) -> None:
    print("[k8s_integr8s sidecar]+", " ".join(cmd), f"(cwd={cwd})")
    subprocess.run(
        cmd,
        check=True,
        cwd=str(cwd) if cwd else None,
        env=env or os.environ.copy(),
    )


def _compose_cmd() -> list[str]:
    """
    Prefer `docker compose`, fall back to `docker-compose` if needed.
    """
    for base in (["docker", "compose"], ["docker-compose"]):
        try:
            subprocess.run(base + ["version"], check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return base
        except Exception:
            continue
    print("[k8s_integr8s sidecar] ERROR: neither `docker compose` nor `docker-compose` found",
          file=sys.stderr)
    raise SystemExit(1)


def _compose_dir(proj_dir: str) -> Path:
    # <repo>/apps/client-econagent/autoscaling-fwks/k8s_integr8s
    root = Path(proj_dir) / ".."
    return root / "laissezcloud-deploy" / "autoscaling-fwks" / "k8s_integr8s"

def _autoscaler_src_dir(proj_dir: str) -> Path:
    # <repo>/apps/client-econagent/autoscaling-fwks/k8s_integr8s/cluster-autoscaler
    return _compose_dir(proj_dir) / "cluster-autoscaler"


def build(app: str, count: int, proj_dir: str, state_dir: str, target: str) -> None:
    """
    Optional build step for sidecar. Right now, nothing to build:
    images are pulled by docker compose as needed.

    If you later need to build lfc-plugin.so or the autoscaler binary,
    hook that in here.
    """
    image = "daiconfig"
    context = Path(proj_dir) / ".." 
    if not context.is_dir():
        print(f"[dynamo-sidecar] No build context at: {context}, skipping aiconfig build.")
        return

    _run(["docker", "build", "-f", "../laissezcloud-deploy/autoscaling-fwks/dynamo/Dockerfile", "-t", image, str(context)])

    compose_dir = _compose_dir(proj_dir)
    compose_file = compose_dir / "docker-compose.yaml"
    if not compose_file.is_file():
        print(f"[k8s_integr8s sidecar] WARNING: {compose_file} not found; skipping sidecar build")
        return

    autoscaler_dir = _autoscaler_src_dir(proj_dir)
    if autoscaler_dir.is_dir():
        print("[k8s_integr8s sidecar] Building cluster-autoscaler binary")
        _run(["bash", "-c", "GOOS=linux GOARCH=amd64 make build"], cwd=autoscaler_dir)

    cmd = _compose_cmd() + ["-f", str(compose_file), "pull", "etcd", "api-server", "controller-manager", "kube-scheduler", "cluster-autoscaler"]
    _run(cmd)

    _run(["docker", "build", "-f", "../laissezcloud-deploy/autoscaling-fwks/dynamo/Dockerfile", "-t", image, str(context)])
    cmd = _compose_cmd() + ["-f", str(compose_file), "build"]
    _run(cmd)


def up(app: str, idx: int, proj_dir: str, state_dir: str, target: str) -> None:
    """
    Start the k8s control-plane + cluster-autoscaler stack via docker compose.
    This is called BEFORE the EA containers are started.
    """
    compose_dir = _compose_dir(proj_dir)
    compose_file = compose_dir / "docker-compose.yaml"
    if not compose_file.is_file():
        print(f"[k8s_integr8s sidecar] ERROR: {compose_file} not found", file=sys.stderr)
        raise SystemExit(1)

    project = f"{app}-{idx}"  # e.g., k8s_integr8s_1, k8s_integr8s_2

    env = os.environ.copy()
    env["COMPOSE_PROJECT_NAME"] = project
    env["EA_APP_NAME"] = project

    # If you parameterized ports, set them here too, e.g.:
    base = 0 if idx == 1 else (idx - 1) * 10_000
    env["ETCD_PORT"] = str(2379 + base)
    env["APISERVER_PORT"] = str(6443 + base)
    # ...

    cmd = _compose_cmd() + ["-f", str(compose_file), "up", "-d"]
    _run(cmd, cwd=compose_dir, env=env)

    aiconfig_name = f"{project}-daiconfig"
    appnet = f"{project}_lfc-deploy-net" 
    image = "daiconfig"
    print(f"[dynamo-sidecar] Starting AIConfigurator: {aiconfig_name}")
    _run([
        "docker", "run", "-d",
        "--name", aiconfig_name,
        "--network", appnet,
        "-e", "AICONFIGURATOR_DUT_PORT=9000",
        image, "python", "dynamo_metrics_server.py"
    ])

    kubeconfig_rel_path =  f"kubeconfig-{project}"
    kubeconfig_path = Path(proj_dir) / ".." / "laissezcloud-deploy" / "autoscaling-fwks" / "dynamo" / kubeconfig_rel_path
    kubeconfig_path.write_text(f"""
    apiVersion: v1
    kind: Config
    clusters:
    - name: local
      cluster:
        server: https://127.0.0.1:{env['APISERVER_PORT']}
        insecure-skip-tls-verify: true
    contexts:
    - name: local
      context:
        cluster: local
        user: dev-user
    current-context: local
    users:
    - name: dev-user
      user:
        token: devtoken   # same token your apiserver's static-token.csv expects
    """)

    print(f"[dynamo-sidecar] DAIConfig RPC at: http://{aiconfig_name}:9000/marginal_ttft")

    # Make kubectl talk to the right API server for this cluster
    env["KUBECTL_BIN"] = f"kubectl --kubeconfig={kubeconfig_path}"
    env["HELM_BIN"]    = f"helm --kubeconfig={kubeconfig_path}"

    # Optional per-cluster namespace/version overrides
    env["NAMESPACE"] = f"dynamo-{project}"
    env["RELEASE_VERSION"] = "0.6.1"
    #env["KUBECTL_BIN"] = f"kubectl --kubeconfig={kubeconfig_path}"

    #_run(["bash", "../laissezcloud-deploy/autoscaling-fwks/dynamo/install_dynamo.sh"], env=env)

def _discover_projects_for_app(app: str) -> set[str]:
    """
    Discover all compose project names whose com.docker.compose.project label
    starts with f"{app}-".
    """
    ps = subprocess.run(
        [
            "docker", "ps", "-a",
            "--format", "{{.Label \"com.docker.compose.project\"}}",
        ],
        check=True,
        capture_output=True,
        text=True,
    )

    projects: set[str] = set()
    prefix = f"{app}-"

    for raw in ps.stdout.splitlines():
        proj = raw.strip()
        if not proj:
            continue
        if proj.startswith(prefix):
            projects.add(proj)

    return projects


def down(app: str, proj_dir: str, state_dir: str, target: str) -> None:
    """
    Tear down all compose stacks whose project label starts with f"{app}-".
    This lets you launch multiple idx instances and kill them all in one go.
    Pattern: "<app>_<i>-daiconfig"
    """
    ps = subprocess.run(
        ["docker", "ps", "-a", "--format", "{{.Names}}"],
        check=True,
        capture_output=True,
        text=True,
    )
    
    prefix = f"{app}-"
    suffix = "-daiconfig"

    names = [
        n.strip()
        for n in ps.stdout.splitlines()
        if n.startswith(prefix) and n.endswith(suffix)
    ]
    
    if not names:
        print("[dynamo-sidecar] No daiconfig sidecars found.")
    else :
        print("[dynamo-sidecar] Removing:", " ".join(names))
        _run(["docker", "rm", "-f", *names])

    compose_dir = _compose_dir(proj_dir)
    compose_file = compose_dir / "docker-compose.yaml"
    if not compose_file.is_file():
        print(f"[k8s_integr8s sidecar] WARNING: {compose_file} not found; skipping compose down")
        return

    projects = _discover_projects_for_app(app)
    if not projects:
        print(f"[k8s_integr8s sidecar] No compose projects found for prefix {app}-; nothing to do")
        return

    base = _compose_cmd()
    for project in sorted(projects):
        env = os.environ.copy()
        env["COMPOSE_PROJECT_NAME"] = project
        print(f"[k8s_integr8s sidecar] Bringing down compose project {project}")
        cmd = base + ["-f", str(compose_file), "down", "--remove-orphans"]
        _run(cmd, cwd=compose_dir, env=env)

