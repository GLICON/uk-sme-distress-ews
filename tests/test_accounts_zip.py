"""Test the unzip step with a small made-up zip, built the same way as the real one."""

import io
import zipfile

from sme.accounts_zip import extract_accounts


def make_batch_zip(path):
    """Two accounts files, one nested CIC zip package and one stray file, like the real daily zip."""
    nested = io.BytesIO()
    with zipfile.ZipFile(nested, "w") as inner:
        inner.writestr("accounts.html", "<html>CIC accounts</html>")

    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("Prod223_0001_01234567_20260331.html", "<html>one</html>")
        zf.writestr("Prod223_0002_07654321_20260331.html", "<html>two</html>")
        zf.writestr("Prod223_0003_08888888_20260331_CIC.zip", nested.getvalue())
        zf.writestr("readme.txt", "not accounts")


def test_keeps_accounts_files_and_skips_nested_zips(tmp_path):
    zip_path = tmp_path / "Accounts_Bulk_Data-2026-12-09.zip"
    make_batch_zip(zip_path)
    out_dir = tmp_path / "accounts" / "Accounts_Bulk_Data-2026-12-09"

    counts = extract_accounts(str(zip_path), str(out_dir))

    assert counts == {"extracted": 2, "skipped": 2}
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "Prod223_0001_01234567_20260331.html",
        "Prod223_0002_07654321_20260331.html",
    ]
    assert (out_dir / "Prod223_0001_01234567_20260331.html").read_text() == "<html>one</html>"


def test_rerunning_gives_the_same_result(tmp_path):
    zip_path = tmp_path / "batch.zip"
    make_batch_zip(zip_path)
    out_dir = tmp_path / "out"

    extract_accounts(str(zip_path), str(out_dir))
    counts = extract_accounts(str(zip_path), str(out_dir))

    assert counts == {"extracted": 2, "skipped": 2}
    assert len(list(out_dir.iterdir())) == 2
