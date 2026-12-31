"""Write docs/products/<dataset>.md from every contract."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))

from onboard import docs  # noqa: E402

if __name__ == "__main__":
    for path in docs.write_all():
        print("wrote", path.relative_to(pathlib.Path(__file__).resolve().parents[1]))
