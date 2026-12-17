#!/usr/bin/env python3
"""Fetch and verify the external traces the experiments read (python3 stdlib only).

  python3 traces/fetch.py            fetch what is missing, verify everything (sha256)
  python3 traces/fetch.py --verify   verify only, download nothing
  python3 traces/fetch.py --azure-excerpt
                                     rebuild the shipped Azure excerpt from the upstream
                                     release (HTTP range request) and check it is identical

Layout written (traces/cache/ is not part of the repository):
  traces/azure/AzureLLMInferenceTrace_code_1week.head20000.csv   shipped, CC-BY-4.0
  traces/cache/madcim/powerdata_2019/<cell>_pdu<N>.csv.gz        Google PowerData 2019, CC-BY-4.0
  traces/cache/madcim/job_info_df.csv                             Alibaba clusterdata (no licence file)

See traces/README.md for sources, licences and why an excerpt is enough.
"""
from __future__ import annotations

import argparse
import hashlib
import sys
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
QUIET = False
CACHE = HERE / "cache" / "madcim"

AZURE_EXCERPT = HERE / "azure" / "AzureLLMInferenceTrace_code_1week.head20000.csv"
AZURE_EXCERPT_SHA256 = "5fc223d97cd897c7f6e25df098dd4ac1f07cf287f9dd73b5ae868003b9bf3c4b"
AZURE_EXCERPT_LINES = 20001  # header + 20000 rows
AZURE_URL = ("https://github.com/Azure/AzurePublicDataset/releases/download/"
             "dataset-llm-2024/AzureLLMInferenceTrace_code_1week.csv")

POWER_BASE = "https://storage.googleapis.com/powerdata_2019/"
# (file, sha256) in the order cloud-madcim loads them (googpower.go DefaultPowerCSVURLs)
POWER = [
    ("cellc_pdu40.csv.gz", "957c040b296c917eaadec3ab533ca4b03ed6e73c2c45990082c3a56725178721"),
    ("cellh_pdu44.csv.gz", "64799615d180a73bb095a1ad5034f1e20e5ee616d699f9bc79326e88f03ea4b0"),
    ("cella_pdu7.csv.gz", "17c8b11b6bd5d951bcea974e11afe9537d6ada0f59752f4ac80dc08b6cc1180f"),
    ("cella_pdu8.csv.gz", "5cc51d4a94eda2cb4e9e26a497e67c5784af4501fb9c7795a5d99d00cc09cf7b"),
    ("cella_pdu9.csv.gz", "6bcee9928bdee9c85c56f987003c458a380b52952cbabe4eb1fc8eaee0bb4f50"),
    ("cellb_pdu11.csv.gz", "3e7e3d50e6fe5e1929a595dd226bef06d11ed5d0b959fffe619c611b8f42e58c"),
    ("cellb_pdu12.csv.gz", "a8f4e6090a0b4b6eab75906f71cf12e21860d50c78dced35627dd1d01f90d879"),
    ("cellb_pdu13.csv.gz", "c2a75ae3361d904c5deb5f6a65499ded7b62428c89a7785f236c20ebb27d47e8"),
    ("cellb_pdu14.csv.gz", "aaa1f2cc51db9ad05514cb61e860f548bd4b9bb4311211754a04d69e25aa7fc4"),
    ("cellb_pdu15.csv.gz", "9561a0f72552264f8c1d7acc6f6081167b64072174cf29cb68bc48da13ec7094"),
    ("cellc_pdu38.csv.gz", "fba41238e7c8a41e97a12c5c47dcfa5069bfda4df8bdafca1e4c422b8bb7ce1a"),
    ("cellc_pdu39.csv.gz", "195182218871400ddfae78189e4138c1d1992cb516e7bc23275b7a3d403ab403"),
    ("cella_pdu10.csv.gz", "2493578ef1a2322c345f22cf477cf34997ba048783c73a50440f29393f01b16d"),
    ("cellc_pdu41.csv.gz", "3a097916fe277803c5d61b243ecee7b66d4796a51172724eca97d1424a08252b"),
    ("cellc_pdu42.csv.gz", "91c989471498f798e36c91a004c8f547371258bb25bbaade94347c5fec04caef"),
    ("cellc_pdu43.csv.gz", "f7c723addbf9019e7c9eb3f497ffc4fb33078f70f042cde33f66ef0928edccf7"),
    ("celld_pdu32.csv.gz", "4614ddd36c64218f0755ef469d0c5e8cda475d01b7d30d1663d2757934c6748e"),
    ("celld_pdu33.csv.gz", "27719aea05b1051f58a20e2ca54199873ef480f00176255743af1873f4af66a5"),
    ("celld_pdu34.csv.gz", "b7d9265ca3bf34a0d66b8e73859964ad3f1cbb698640e252ec6bbb601ae664f0"),
    ("celld_pdu35.csv.gz", "e4c40921f351b0addab341ac2970ef8d34cccddb979f8b3b9ed598c3fffb6d27"),
    ("celld_pdu36.csv.gz", "804010422dee70cc19056e1b2c993ca994e7b79933e67dc09c83866f024b0a09"),
    ("celld_pdu37.csv.gz", "42a32a0e2087e93372af07db80cd13c909abbf9b9978c3049482c000e50c789e"),
    ("celle_pdu26.csv.gz", "6eb1fdb032aa1b7617bc796eb1e6ebf960de31f8a98ba9fda689aa3996c899f6"),
    ("celle_pdu27.csv.gz", "bfd662eea7a7248deeae63a876de838332671d7f07c994994b88c5a7839e92d6"),
    ("celle_pdu28.csv.gz", "1caed8b965bb16a98be016e02df1ea53d20f4be7502f3da24d342929f45a4cfa"),
    ("celle_pdu29.csv.gz", "72bd341f6ce4c4e75f133bba07d75e84b948c68e66fabe4ab61036269f310f13"),
    ("celle_pdu30.csv.gz", "a847b3001c7e7bca185b13ed391eb3f3306db6a55795e22f172e53538dfe26fa"),
    ("celle_pdu31.csv.gz", "96597fd820c8e3d989b7d9893af11112aa49986646879591ebf6f5af4a125e0b"),
    ("cellf_pdu16.csv.gz", "b33b513febeb44146c419bed3eabbe94f8b0a9e25b57a86e62efd558dd803ed6"),
    ("cellf_pdu17.csv.gz", "62af3015031d0430c1b6ff82f8b5a692fbe7303a15005a3c2bd2a60b1861d28e"),
    ("cellf_pdu18.csv.gz", "fbe6829ec63866bda8895e4ace05aedf6ad156ba9d0f5d28772f050e83d1e631"),
    ("cellf_pdu19.csv.gz", "b62803f82dd5c118ada7a01a64f9edadb5c43b4e371af062fd7bd95f4cfab1a6"),
    ("cellf_pdu20.csv.gz", "9451e34a7c91cfa0aea7022dccafbd2e5d7c06b4fa17bbb43e7b2e899e2a1faa"),
    ("cellf_pdu21.csv.gz", "92cb9cb5860215ddc9da2122d0bcab76bdcac86e92a986b6f6b121f1d3c9d83b"),
    ("cellf_pdu22.csv.gz", "57944b4d22a20f5fe027b868b7a22271bc6c0de3461f922c2c594dd5661ff189"),
    ("cellf_pdu23.csv.gz", "f0ad526501411bcf809b814eb7f0b9aaf87985b3ed1ecab548387456a09e46c6"),
    ("cellf_pdu24.csv.gz", "b279e8134a95077538a80893874b84889e2f93ebbb0073f177fce81d6fd82da2"),
    ("cellf_pdu25.csv.gz", "67df7ecd1bf2499206cc5ea02be74e31c0a6ff63dfe734e572f54740bc7c3bb0"),
    ("cellg_pdu1.csv.gz", "a36fdd24b677a0a08f6a88db5c9aab48e22f789311263702babc69135fdaa178"),
    ("cellg_pdu2.csv.gz", "fed7419eb18da4da52c8b4e8c7f419671aa14f35f13f731af7de66cd646b69c5"),
    ("cellg_pdu3.csv.gz", "9ae1a0d4c65997dd24f3eb4d9efb425e762696a5b3749bd844d19f281d914c2d"),
    ("cellg_pdu4.csv.gz", "ceadc33f6b9acd7cf9ad7245d7256d1b17945714eae20e2b2fbe6034c816894d"),
    ("cellg_pdu5.csv.gz", "f26ce0d1bf51c1469a82109c9be17c39c2458631339b66ed5991a266a01d1005"),
    ("cella_pdu6.csv.gz", "7c56bcfd1694dadc2abb3d4fd6ba179fb96cf45adea6288b47667e12b1fe734e"),
    ("cellh_pdu45.csv.gz", "6f917495b85ad568c29188ba33c9db2f736a3c603f0622f547df349e4c8a9990"),
    ("cellh_pdu46.csv.gz", "7cb31e257015910eecded98fdd78374e1f767814202746e28fbed672ea2a6c68"),
    ("cellh_pdu47.csv.gz", "b2f045603dfce9d73294a39ae6836aad07355a89481179ed2210c03d9a40616a"),
    ("cellh_pdu48.csv.gz", "b2848d9c15ab3b73625ad048257e0c2b7a38391e59c8fe403c41380165a27017"),
    ("cellh_pdu49.csv.gz", "a2af48fd01cff570ecbc062126d33e91cfc1ae46a3498f5bdab17fa003edd959"),
    ("cellh_pdu50.csv.gz", "3c88c8c9a3dcbcb910cc301b3a804a39e48c8d77ede3a443dc54066278fb7ec5"),
    ("cellh_pdu51.csv.gz", "c04489b68165a378bfed048606d46c590c865e08c56531c1295e741de73d31c9"),
    ("cellh_pdu52.csv.gz", "961fbd5d9225bbd5652cbe6e692ead58a7875b63c79db818498df61d3ea460b5"),
    ("cellh_pdu53.csv.gz", "d4f5c7801ce1275ca83731db57f1523a439c6161e2a65906377526e3c10f78f4"),
    ("cellh_pdu54.csv.gz", "03488de47a8bc0753f5d6c8ec898ddf0b798ee8499b5ff7666100febc4799970"),
    ("cellh_pdu55.csv.gz", "d15353c1a7c32b2f9c3c46ff19e818c0dea4faba73788f27c563d09e9e0d5667"),
]

# cloud-madcim's default URL follows the moving `master` branch; we pin the last
# commit that changed the file (2025-07-25).
ALIBABA_URL = ("https://raw.githubusercontent.com/alibaba/clusterdata/"
               "7deb28c89267cb40d8c4eb4c31d609ff5c12a499/"
               "cluster-trace-v2026-spot-gpu/job_info_df.csv")
ALIBABA_SHA256 = "113ccee4c28f5c3bbaaca974cd164b9280b7d4c39e53b745443b28eea05e03dd"
ALIBABA = CACHE / "job_info_df.csv"


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url: str, dst: Path, headers=None) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(dst.name + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": "lcae-fetch", **(headers or {})})
    with urllib.request.urlopen(req, timeout=300) as r, tmp.open("wb") as f:
        while True:
            b = r.read(1 << 20)
            if not b:
                break
            f.write(b)
    tmp.replace(dst)


def check(path: Path, want: str, url: str | None, verify_only: bool) -> bool:
    if not path.is_file():
        if verify_only or url is None:
            print(f"MISSING  {path.relative_to(HERE.parent)}")
            return False
        print(f"fetch    {url}")
        download(url, path)
    got = sha256(path)
    if got != want:
        rel = path.relative_to(HERE.parent)
        print(f"BAD      {rel} sha256 {got} != {want}")
        print(f"         delete {rel} and run python3 traces/fetch.py again" if url else
              f"         restore it with git checkout -- {rel}, or rebuild it with --azure-excerpt")
        return False
    if not QUIET:
        print(f"ok       {path.relative_to(HERE.parent)}")
    return True


def rebuild_azure_excerpt() -> bool:
    """Download the first ~4 MB of the upstream file and cut the excerpt from it."""
    tmp = HERE / "cache" / "azure_head.part"
    download(AZURE_URL, tmp, headers={"Range": "bytes=0-4000000"})
    lines = tmp.read_bytes().split(b"\n")[:AZURE_EXCERPT_LINES]
    data = b"\n".join(lines) + b"\n"
    tmp.unlink()
    got = hashlib.sha256(data).hexdigest()
    if got != AZURE_EXCERPT_SHA256:
        print(f"BAD      upstream prefix sha256 {got} != {AZURE_EXCERPT_SHA256}")
        return False
    AZURE_EXCERPT.parent.mkdir(parents=True, exist_ok=True)
    AZURE_EXCERPT.write_bytes(data)
    print(f"ok       rebuilt {AZURE_EXCERPT.relative_to(HERE.parent)} from {AZURE_URL}")
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--verify", action="store_true", help="verify only, download nothing")
    ap.add_argument("--quiet", action="store_true", help="print only problems and the summary")
    ap.add_argument("--azure-excerpt", action="store_true", help="rebuild the Azure excerpt from upstream")
    a = ap.parse_args()
    global QUIET
    QUIET = a.quiet
    ok = True
    if a.azure_excerpt:
        ok &= rebuild_azure_excerpt()
    ok &= check(AZURE_EXCERPT, AZURE_EXCERPT_SHA256, None, True)
    for name, want in POWER:
        ok &= check(CACHE / "powerdata_2019" / name, want, POWER_BASE + name, a.verify)
    ok &= check(ALIBABA, ALIBABA_SHA256, ALIBABA_URL, a.verify)
    print("all traces present and verified" if ok else "trace check FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
