from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from app import artifacts


class EmptyPages:
    def iter_pages(self):
        return []


class FakeClient:
    def __init__(self, files):
        self._files = files
        self.containers = SimpleNamespace(files=SimpleNamespace(list=self._list_files))
        self.responses = SimpleNamespace(
            retrieve=lambda rid: {
                'id': rid,
                'status': 'completed',
                'output': [
                    {'type': 'code_interpreter_call', 'id': 'ci', 'container_id': 'cntr',
                     'status': 'completed', 'code': '', 'outputs': []}
                ],
            },
            input_items=SimpleNamespace(list=lambda *args, **kwargs: EmptyPages()),
        )

    def _list_files(self, cid, **kwargs):
        assert cid == 'cntr'
        return list(self._files)

    def with_options(self, **kwargs):
        return nullcontext(self)


def test_history_recovery_accepts_one_unique_basename_alias(monkeypatch):
    files = [
        SimpleNamespace(id='file-result', path='/mnt/data/build/result.zip',
                        source='assistant', bytes=3, created_at=1),
        SimpleNamespace(id='file-other', path='/mnt/data/build/checkpoint.json',
                        source='assistant', bytes=2, created_at=1),
    ]
    monkeypatch.setattr(artifacts, 'make_client', lambda _: FakeClient(files))
    source = artifacts.find_in_history(
        SimpleNamespace(), ['resp'], '/mnt/data/result.zip', known_containers=['cntr'])
    assert source['file_id'] == 'file-result'
    assert source['sandbox_path'] == '/mnt/data/result.zip'


def test_history_recovery_does_not_guess_ambiguous_basename(monkeypatch):
    files = [
        SimpleNamespace(id='one', path='/mnt/data/a/result.zip',
                        source='assistant', bytes=3, created_at=1),
        SimpleNamespace(id='two', path='/mnt/data/b/result.zip',
                        source='assistant', bytes=3, created_at=1),
    ]
    monkeypatch.setattr(artifacts, 'make_client', lambda _: FakeClient(files))
    with pytest.raises(ValueError, match='share this filename'):
        artifacts.find_in_history(
            SimpleNamespace(), ['resp'], '/mnt/data/result.zip', known_containers=['cntr'])


def test_code_interpreter_instructions_require_verified_regular_download_file():
    from pathlib import Path
    source = Path('app/main.py').read_text(encoding='utf-8')
    assert 'Downloadable file instructions:' in source
    assert 'regular file' in source
    assert 'exact /mnt/data path' in source
    assert 'reopen that exact path in binary mode' in source
