#!/usr/bin/env python3
"""Exercise image attribution against a real temporary Git repository."""
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock


def load():
    spec = importlib.util.spec_from_file_location('production_image', Path(__file__).with_name('production-image.py'))
    image = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(image)
    return image


class CandidateSignatureTest(unittest.TestCase):
    def test_publish_signs_the_runtime_inside_the_pushed_index(self):
        image = load()
        index, runtime = [image.REGISTRY + '@sha256:' + char * 64 for char in 'ab']
        image.need_cosign = mock.Mock()
        image.snapshot = lambda: ('tree', 'f' * 64)
        image.signed_off = lambda: True
        image.available = lambda ref: True
        image.output = lambda *args: f'["{index}"]'
        image.digest = mock.Mock(return_value=runtime)
        image.run = mock.Mock()
        with mock.patch.dict(os.environ):
            image.publish()
        image.digest.assert_called_once_with(index)
        self.assertEqual(image.run.call_args.args[-1], runtime)

    # The input tag and its labels are whatever the last pusher wrote; only the publisher's
    # signature for these build inputs may promote the digest behind it.
    def test_resolve_promotes_only_a_candidate_signed_for_these_inputs(self):
        image = load()
        candidate = image.REGISTRY + '@sha256:' + 'c' * 64
        image.snapshot = lambda: ('tree', 'f' * 64)
        image.digest = lambda ref: candidate
        with tempfile.TemporaryDirectory() as directory, mock.patch.dict(os.environ):
            root = Path(directory)
            signatures = root / 'signatures'
            cosign = root / 'cosign'
            cosign.write_text(f"""#!/bin/sh
[ "$1" = verify ] && [ -f "$3" ] || exit 2
grep -qxF "$6 $5" {signatures}
""")
            cosign.chmod(0o755)
            os.environ['PATH'] = f'{directory}:{os.environ["PATH"]}'
            image.PUBKEY = root / 'cosign.pub'
            with self.assertRaises(SystemExit) as missing:
                image.resolve()
            self.assertEqual(missing.exception.code, 2)
            image.PUBKEY.write_text('public key')
            for signed in ('', f'{candidate} {image.ANNOTATION}{"e" * 64}\n'):
                signatures.write_text(signed)
                with self.subTest(signed=signed), self.assertRaises(SystemExit) as refused:
                    image.resolve()
                self.assertEqual(refused.exception.code, 1)
            signatures.write_text(f'{candidate} {image.ANNOTATION}{"f" * 64}\n')
            self.assertEqual(image.resolve(), candidate)


class ImageSnapshotTest(unittest.TestCase):
    def test_promoted_index_identifies_runtime_image(self):
        image = load()
        runtime = {'digest': 'sha256:' + 'a' * 64, 'platform': {'os': 'linux', 'architecture': 'amd64'}}
        attestation = {'digest': 'sha256:' + 'b' * 64, 'platform': {'os': 'unknown', 'architecture': 'unknown'}}
        index = {'digest': 'sha256:' + 'c' * 64, 'manifests': [attestation, runtime]}
        self.assertEqual(image.runtime_digest(index), image.runtime_digest(runtime))
        for entries in ([], [attestation], [runtime, runtime]):
            with self.subTest(entries=entries), self.assertRaises(RuntimeError):
                image.runtime_digest(dict(index, manifests=entries))

    def test_build_inputs_and_frozen_context(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            script = root / 'scripts/production-image.py'
            script.parent.mkdir()
            shutil.copyfile(Path(__file__).with_name('production-image.py'), script)
            spec = importlib.util.spec_from_file_location('production_image', script)
            image = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(image)
            for name in image.INPUTS:
                path = root / name
                if name in ('src', 'schemas', 'vendor'):
                    path.mkdir()
                    (path / 'input').write_text('initial')
                elif not path.exists():
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text('initial')
            def git(*args):
                return subprocess.check_output(['git', *args], cwd=root, stderr=subprocess.DEVNULL)
            git('init')
            git('add', '.')
            git('-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', 'commit', '-m', 'fixture')
            tree, original = image.snapshot()
            (root / 'notes.md').write_text('Documentation does not change the image')
            self.assertEqual(image.snapshot()[1], original)
            for name in ('Dockerfile', 'Cargo.lock', 'src/input', 'schemas/input', 'vendor/input', 'ci/smoke.Dockerfile'):
                path = root / name
                before = path.read_bytes()
                path.write_bytes(before + b' changed')
                with self.subTest(path=name):
                    self.assertNotEqual(image.snapshot()[1], original)
                path.write_bytes(before)
            (root / 'src/input').write_text('staged')
            git('add', 'src/input')
            staged = git('diff', '--cached', '--binary')
            (root / 'src/input').write_text('working')
            frozen, _ = image.snapshot()
            self.assertEqual(git('diff', '--cached', '--binary'), staged)
            (root / 'src/input').write_text('later edit')
            self.assertEqual(git('show', frozen + ':src/input'), b'working')
            self.assertEqual(git('show', tree + ':src/input'), b'initial')
            archive = root / 'snapshot.tar'
            image.run('git', 'archive', '--format=tar', '-o', str(archive), frozen, '--', *image.INPUTS)
            self.assertGreater(archive.stat().st_size, 0)


if __name__ == '__main__':
    unittest.main()
