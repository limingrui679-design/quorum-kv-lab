"""Archive exactly the Go files enumerated by a benchmark's existing hash manifest."""

from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


def verify_source(archive, manifest, fallback):
    if archive.is_file():
        with ZipFile(archive) as files:
            if sorted(files.namelist()) != sorted(manifest):
                raise ValueError("benchmark source archive has different members")
            check = {name: sha256(files.read(name)).hexdigest() for name in manifest}
    else:
        check = {name: sha256((fallback / name).read_bytes()).hexdigest() for name in manifest}
    if check != manifest:
        changed = [name for name, digest in manifest.items() if check[name] != digest]
        raise ValueError(f"benchmark source digest mismatch: {changed}")


def archive_source(destination, manifest, read):
    with NamedTemporaryFile(dir=destination.parent, delete=False) as tmp:
        name = Path(tmp.name)
    try:
        with ZipFile(name, "w") as dest:
            for relative, digest in sorted(manifest.items()):
                content = read(relative)
                if sha256(content).hexdigest() != digest:
                    raise ValueError(f"source changed while archiving: {relative}")
                member = ZipInfo(relative, (1980, 1, 1, 0, 0, 0))
                member.compress_type = ZIP_DEFLATED
                dest.writestr(member, content)
        name.replace(destination)
    finally:
        name.unlink(missing_ok=True)
