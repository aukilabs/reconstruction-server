import builtins
import hashlib
import importlib.util
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[1]
PREFETCH_SCRIPT = REPO_ROOT / "docker" / "prefetch_model_weights.py"
EXPECTED_CHECKPOINTS = (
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


class ModelWeightPrefetchTests(unittest.TestCase):
    def test_final_image_prefetches_under_the_runtime_user_home(self):
        dockerfile = (REPO_ROOT / "docker" / "Dockerfile").read_text()
        home_setting = "ENV HOME=/home/$USERNAME"
        torch_home_setting = "ENV TORCH_HOME=/home/$USERNAME/.cache/torch"
        script_copy = (
            "COPY docker/prefetch_model_weights.py "
            "/app/scripts/prefetch_model_weights.py"
        )
        prefetch_command = "RUN python3 /app/scripts/prefetch_model_weights.py"

        self.assertIn(home_setting, dockerfile)
        self.assertIn(torch_home_setting, dockerfile)
        self.assertIn(script_copy, dockerfile)
        self.assertIn("USER $USERNAME", dockerfile)
        self.assertIn(prefetch_command, dockerfile)
        self.assertLess(
            dockerfile.index(home_setting), dockerfile.index(prefetch_command)
        )
        self.assertLess(
            dockerfile.index(script_copy), dockerfile.index(prefetch_command)
        )
        self.assertLess(
            dockerfile.rindex("USER $USERNAME"), dockerfile.index(prefetch_command)
        )
        self.assertLess(
            dockerfile.index(prefetch_command), dockerfile.index("ENTRYPOINT ")
        )

    def test_manifest_contains_all_five_verified_checkpoints(self):
        spec = importlib.util.spec_from_file_location(
            "prefetch_model_weights_under_test", PREFETCH_SCRIPT
        )
        if spec is None or spec.loader is None:
            self.fail("could not load prefetch script")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        self.assertEqual(module.CHECKPOINTS, EXPECTED_CHECKPOINTS)

    def test_raw_checkpoint_is_placed_in_torch_hub_checkpoints_cache(self):
        self.assertTrue(PREFETCH_SCRIPT.is_file(), "model prefetch script is missing")
        payload = b"raw checkpoint bytes"
        checkpoint = {
            "filename": "fixture.pth",
            "url": "https://example.invalid/fixture.pth",
            "sha256": hashlib.sha256(payload).hexdigest(),
        }
        downloads = []

        def download_url_to_file(url, destination, **_kwargs):
            downloads.append(url)
            Path(destination).write_bytes(payload)

        with tempfile.TemporaryDirectory() as home:
            torch_home = Path(home) / "torch-home"
            hub_dir = torch_home / "hub"
            torch = types.ModuleType("torch")
            setattr(
                torch,
                "hub",
                types.SimpleNamespace(
                    get_dir=lambda: str(hub_dir),
                    download_url_to_file=download_url_to_file,
                ),
            )
            spec = importlib.util.spec_from_file_location(
                "prefetch_model_weights_under_test", PREFETCH_SCRIPT
            )
            if spec is None or spec.loader is None:
                self.fail("could not load prefetch script")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            setattr(module, "CHECKPOINTS", (checkpoint,))

            real_import = builtins.__import__

            def reject_hloc_import(name, *args, **kwargs):
                if name == "hloc" or name.startswith("hloc."):
                    raise AssertionError("build-time prefetch must not import HLOC")
                return real_import(name, *args, **kwargs)

            with patch.dict(
                os.environ,
                {"HOME": home, "TORCH_HOME": str(torch_home)},
            ), patch.dict(sys.modules, {"torch": torch}), patch(
                "builtins.__import__", side_effect=reject_hloc_import
            ):
                cache_dir = module.prefetch_checkpoints()

            expected_cache = hub_dir / "checkpoints"
            self.assertEqual(Path(cache_dir), expected_cache)
            self.assertEqual((expected_cache / checkpoint["filename"]).read_bytes(), payload)
            self.assertEqual(downloads, [checkpoint["url"]])
            self.assertEqual(
                list(expected_cache.iterdir()),
                [expected_cache / checkpoint["filename"]],
            )

    def test_checksum_mismatch_rejects_download_without_leaving_bad_cache_file(self):
        payload = b"unverified payload"
        checkpoint = {
            "filename": "fixture.pth",
            "url": "https://example.invalid/fixture.pth",
            "sha256": hashlib.sha256(b"expected payload").hexdigest(),
        }

        def download_url_to_file(_url, destination, **_kwargs):
            Path(destination).write_bytes(payload)

        with tempfile.TemporaryDirectory() as home:
            torch_home = Path(home) / "torch-home"
            hub_dir = torch_home / "hub"
            torch = types.ModuleType("torch")
            setattr(
                torch,
                "hub",
                types.SimpleNamespace(
                    get_dir=lambda: str(hub_dir),
                    download_url_to_file=download_url_to_file,
                ),
            )
            spec = importlib.util.spec_from_file_location(
                "prefetch_model_weights_under_test", PREFETCH_SCRIPT
            )
            if spec is None or spec.loader is None:
                self.fail("could not load prefetch script")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            setattr(module, "CHECKPOINTS", (checkpoint,))

            with patch.dict(
                os.environ,
                {"HOME": home, "TORCH_HOME": str(torch_home)},
            ), patch.dict(sys.modules, {"torch": torch}):
                with self.assertRaisesRegex(RuntimeError, "SHA-256 mismatch"):
                    module.prefetch_checkpoints()

            cache_dir = hub_dir / "checkpoints"
            self.assertEqual(list(cache_dir.iterdir()), [])

    def test_valid_cached_checkpoint_is_reused_without_download(self):
        payload = b"already verified checkpoint"
        checkpoint = {
            "filename": "fixture.pth",
            "url": "https://example.invalid/fixture.pth",
            "sha256": hashlib.sha256(payload).hexdigest(),
        }

        def unexpected_download(*_args, **_kwargs):
            self.fail("valid cached checkpoint must not be downloaded again")

        with tempfile.TemporaryDirectory() as home:
            torch_home = Path(home) / "torch-home"
            hub_dir = torch_home / "hub"
            cache_dir = hub_dir / "checkpoints"
            cache_dir.mkdir(parents=True)
            cached_file = cache_dir / checkpoint["filename"]
            cached_file.write_bytes(payload)
            torch = types.ModuleType("torch")
            setattr(
                torch,
                "hub",
                types.SimpleNamespace(
                    get_dir=lambda: str(hub_dir),
                    download_url_to_file=unexpected_download,
                ),
            )
            spec = importlib.util.spec_from_file_location(
                "prefetch_model_weights_under_test", PREFETCH_SCRIPT
            )
            if spec is None or spec.loader is None:
                self.fail("could not load prefetch script")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            setattr(module, "CHECKPOINTS", (checkpoint,))

            with patch.dict(
                os.environ,
                {"HOME": home, "TORCH_HOME": str(torch_home)},
            ), patch.dict(sys.modules, {"torch": torch}):
                result = module.prefetch_checkpoints()

            self.assertEqual(Path(result), cache_dir)
            self.assertEqual(list(cache_dir.iterdir()), [cached_file])

    def test_temporary_file_creation_failure_has_clear_error(self):
        payload = b"checkpoint"
        checkpoint = {
            "filename": "fixture.pth",
            "url": "https://example.invalid/fixture.pth",
            "sha256": hashlib.sha256(payload).hexdigest(),
        }

        def unexpected_download(*_args, **_kwargs):
            self.fail("download must not begin when temporary-file creation fails")

        with tempfile.TemporaryDirectory() as home:
            torch_home = Path(home) / "torch-home"
            hub_dir = torch_home / "hub"
            torch = types.ModuleType("torch")
            setattr(
                torch,
                "hub",
                types.SimpleNamespace(
                    get_dir=lambda: str(hub_dir),
                    download_url_to_file=unexpected_download,
                ),
            )
            spec = importlib.util.spec_from_file_location(
                "prefetch_model_weights_under_test", PREFETCH_SCRIPT
            )
            if spec is None or spec.loader is None:
                self.fail("could not load prefetch script")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            setattr(module, "CHECKPOINTS", (checkpoint,))

            with patch.dict(
                os.environ,
                {"HOME": home, "TORCH_HOME": str(torch_home)},
            ), patch.dict(sys.modules, {"torch": torch}), patch(
                "tempfile.mkstemp", side_effect=OSError("disk full")
            ):
                with self.assertRaisesRegex(
                    RuntimeError, "Failed to create temporary checkpoint file"
                ):
                    module.prefetch_checkpoints()

            self.assertEqual(list((hub_dir / "checkpoints").iterdir()), [])


if __name__ == "__main__":
    unittest.main()
