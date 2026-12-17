from pathlib import Path
import subprocess


def run(cmd: list[str]) -> None:
    print("[sailor-sidecar]+", " ".join(cmd))
    subprocess.run(cmd, check=True)


def build(app: str, count: int, proj_dir: str, state_dir: str, target: str) -> None:
    """
    Build the Sailor planner image.

    Image tag:   "<app>-splanner"
    Context dir: <proj_dir>/apps/client-econagent/sidecars/<app>/
    """
    #image = f"{app}-splanner"
    image = "splanner"
    #context = Path(proj_dir) / "apps" / "client-econagent" / "sidecars" / app
    context = Path(proj_dir) / ".." 

    if not context.is_dir():
        print(f"[sailor-sidecar] No build context at: {context}, skipping planner build.")
        return

    run(["docker", "buildx", "build", "-f", "../laissezcloud-deploy/autoscaling-fwks/sailor/Dockerfile", "-t", image, str(context)])


def up(app: str, idx: int, proj_dir: str, state_dir: str, target: str) -> None:
    """
    Start the planner sidecar for a single EA instance.

    EA instance name from run_agents.py:
        name = f"{app}_{idx}"

    Go side expects:
        opts.AppName == name
        endpoint = "http://%s-splanner:9000/marginal_tput" % opts.AppName

    So planner container must be:
        f"{name}-splanner"
    """
    #image = f"{app}-splanner"
    image = "splanner"
    ea_name = f"{app}_{idx}"
    planner_name = f"{ea_name}-splanner"

    # Remove stale container if any
    subprocess.run(["docker", "rm", "-f", planner_name], check=False, 
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,)

    print(f"[sailor-sidecar] Starting planner: {planner_name}")
    run([
        "docker", "run", "-d",
        "--name", planner_name,
        "--network", "lcnet",
        "-e", "SAILOR_PATH=/root/",
        "-e", "SAILOR_DUT_PORT=9000",
        "-e", "PYTHONUNBUFFERED=1",
        "-e", f"EA_APP_NAME={ea_name}",
        "-p", "9000:9000",
        "-p", "8080:8080",
        "-w", "/root/sailor",
        image, "./start.sh"
    ])

    print(f"[sailor-sidecar] Planner RPC at: http://{planner_name}:9000/marginal_tput")


def down(app: str, proj_dir: str, state_dir: str, target: str) -> None:
    """
    Stop and remove all Sailor planner sidecars for this app.

    Pattern: "<app>_<i>-splanner"
    """
    ps = subprocess.run(
        ["docker", "ps", "-a", "--format", "{{.Names}}"],
        check=True,
        capture_output=True,
        text=True,
    )

    prefix = f"{app}_"
    suffix = "-splanner"

    names = [
        n.strip()
        for n in ps.stdout.splitlines()
        if n.startswith(prefix) and n.endswith(suffix)
    ]

    if not names:
        print("[sailor-sidecar] No planner sidecars found.")
        return

    print("[sailor-sidecar] Removing:", " ".join(names))
    run(["docker", "rm", "-f", *names])
