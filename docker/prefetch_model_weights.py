"""Fetch verified checkpoint bytes into Torch's runtime checkpoint cache.

This build-time helper deliberately does not import HLOC or deserialize weights.
"""

import hashlib
import os
import tempfile
from pathlib import Path


CHECKPOINTS = (
    {
        "filename": "ResNet101_2048_eigenplaces.pth",
        "url": "https://github.com/gmberton/EigenPlaces/releases/download/v1.0/ResNet101_2048_eigenplaces.pth",
        "sha256": "31dfd0eddc2589a23fb51b8343522935a053929ccbf260fec605d0a1b05bcac5",
    },
    {
        "filename": "ResNet101_512_cosplace.pth",
        "url": "https://github.com/gmberton/CosPlace/releases/download/v1.0/ResNet101_512_cosplace.pth",
        "sha256": "bdd00dd15fe2ca31097a4264630e523bdf489b8e3436e424e1191a16aa6b5734",
    },
    {
        "filename": "resnet101-cd907fc2.pth",
        "url": "https://download.pytorch.org/models/resnet101-cd907fc2.pth",
        "sha256": "cd907fc2a0de2292b2ba2b27d2216bc672d84632d1cf20058d01c0c03b5e020e",
    },
    {
        "filename": "aliked-n16.pth",
        "url": "https://github.com/Shiaoming/ALIKED/raw/main/models/aliked-n16.pth",
        "sha256": "5be8704840ed662d9d8c561bf7279c222092674e7eb05fd0feab94899e9d82f2",
    },
    {
        "filename": "aliked_lightglue_v0-1_arxiv.pth",
        "url": "https://github.com/cvg/LightGlue/releases/download/v0.1_arxiv/aliked_lightglue.pth",
        "sha256": "d975e965b105311a6143194852297dff4f02aea5cc2e10cecfed966ca0e22503",
    },
)


def _expected_hub_dir():
    torch_home = os.environ.get("TORCH_HOME")
    if torch_home is None:
        cache_home = os.environ.get("XDG_CACHE_HOME")
        if cache_home is None:
            cache_home = str(Path.home() / ".cache")
        torch_home = str(Path(cache_home) / "torch")
    return (Path(torch_home).expanduser() / "hub").resolve()


def _sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as checkpoint_file:
        for chunk in iter(lambda: checkpoint_file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _download_checkpoint(torch_hub, cache_dir, checkpoint):
    filename = checkpoint["filename"]
    target = cache_dir / filename
    expected_sha256 = checkpoint["sha256"]

    if target.is_file() and _sha256(target) == expected_sha256:
        print(f"Verified cached checkpoint {target}", flush=True)
        return
    if target.exists():
        target.unlink()

    temp_path = None
    try:
        temp_fd, temp_name = tempfile.mkstemp(
            prefix=f".{filename}.", suffix=".part", dir=cache_dir
        )
        temp_path = Path(temp_name)
        os.close(temp_fd)
    except OSError as error:
        if temp_path is not None:
            try:
                temp_path.unlink()
            except OSError:
                pass
        raise RuntimeError(
            f"Failed to create temporary checkpoint file for {filename}: {error}"
        ) from error
    try:
        try:
            torch_hub.download_url_to_file(checkpoint["url"], str(temp_path))
        except Exception as error:
            raise RuntimeError(
                f"Failed to download checkpoint {filename} from "
                f"{checkpoint['url']}: {error}"
            ) from error

        actual_sha256 = _sha256(temp_path)
        if actual_sha256 != expected_sha256:
            raise RuntimeError(
                f"SHA-256 mismatch for checkpoint {filename}: expected "
                f"{expected_sha256}, got {actual_sha256}"
            )
        os.replace(temp_path, target)
        print(f"Cached verified checkpoint {target}", flush=True)
    finally:
        try:
            temp_path.unlink()
        except FileNotFoundError:
            pass


def prefetch_checkpoints():
    """Download and verify the raw checkpoint files in Torch's hub cache."""
    import torch

    hub_dir = Path(torch.hub.get_dir()).expanduser().resolve()
    expected_hub_dir = _expected_hub_dir()
    if hub_dir != expected_hub_dir:
        raise RuntimeError(
            f"Torch hub cache is {hub_dir}, expected the runtime-user cache "
            f"{expected_hub_dir}"
        )

    cache_dir = hub_dir / "checkpoints"
    cache_dir.mkdir(parents=True, exist_ok=True)
    print(f"Prefetching verified checkpoint files into {cache_dir}", flush=True)
    for checkpoint in CHECKPOINTS:
        _download_checkpoint(torch.hub, cache_dir, checkpoint)
    return cache_dir


if __name__ == "__main__":
    prefetch_checkpoints()
