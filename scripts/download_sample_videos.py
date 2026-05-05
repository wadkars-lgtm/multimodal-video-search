"""
Download the FiftyOne quickstart-video dataset and copy the clips into data/videos/.

The quickstart-video zoo dataset ships 10 short ActivityNet clips (~5–30 seconds each,
~20–30 MB total).  It is enough to exercise the full ingestion and search pipeline
without downloading a multi-GB corpus.

FiftyOne downloads the clips to its own cache (~/.fiftyone/) on first run.
This script copies them to the repo's data/videos/ directory so the ingestion
pipeline can find them at the expected path.

Usage:
    python scripts/download_sample_videos.py
    python scripts/download_sample_videos.py --dest data/videos
    python scripts/download_sample_videos.py --list   # print clip paths, no copy

Prerequisites:
    pip install -e ".[dataset]"
"""

import argparse
import shutil
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Download FiftyOne quickstart-video clips to data/videos/"
    )
    parser.add_argument(
        "--dest",
        type=Path,
        default=Path("data/videos"),
        help="Destination directory (default: data/videos)",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="Print clip paths without copying anything",
    )
    args = parser.parse_args()

    try:
        import fiftyone.zoo as foz  # noqa: PLC0415
    except ImportError:
        print(
            "ERROR: fiftyone is not installed.\n"
            "Run:  pip install -e '.[dataset]'",
            file=sys.stderr,
        )
        sys.exit(1)

    print("Downloading quickstart-video dataset from FiftyOne Zoo …")
    print("(First run fetches ~20–30 MB; subsequent runs use the local cache.)\n")

    dataset = foz.load_zoo_dataset("quickstart-video")

    if args.list:
        for sample in dataset:
            print(sample.filepath)
        return

    args.dest.mkdir(parents=True, exist_ok=True)

    copied = skipped = 0
    for sample in dataset:
        src = Path(sample.filepath)
        dst = args.dest / src.name
        if dst.exists():
            print(f"  skip  {src.name}  (already in {args.dest})")
            skipped += 1
        else:
            shutil.copy2(src, dst)
            print(f"  copy  {src.name}")
            copied += 1

    print(f"\nDone — {copied} copied, {skipped} already present → {args.dest.resolve()}")
    if copied + skipped > 0:
        print("\nNext step:")
        print("  python -m pipelines.ingest_videos --dry-run")


if __name__ == "__main__":
    main()
