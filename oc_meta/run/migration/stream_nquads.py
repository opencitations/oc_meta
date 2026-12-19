#!/usr/bin/env python

# Copyright 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

import argparse
import gzip
import multiprocessing
import os
import sys
import zipfile
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from io import BytesIO
from itertools import islice
from multiprocessing.pool import Pool
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import IO

from pyoxigraph import Quad, RdfFormat, parse, serialize
from rich.console import Console
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich_argparse import RichHelpFormatter

from oc_meta.lib.file_manager import collect_zip_files

DEFAULT_LINES_PER_FILE = 10000000


def read_zip_quads(zip_path: str) -> Iterator[Quad]:
    with zipfile.ZipFile(zip_path, "r") as zf:
        json_file = next(n for n in zf.namelist() if n.endswith(".json"))
        content = zf.read(json_file)
    # Without lenient, the parser silently drops quads containing invalid IRIs.
    return parse(content, format=RdfFormat.JSON_LD, lenient=True)


def serialize_nquads(quads: Iterable[Quad]) -> bytes:
    output = BytesIO()
    serialize(quads, output, format=RdfFormat.N_QUADS)
    return output.getvalue()


def convert_zip_to_nquads(zip_path: str) -> bytes:
    try:
        return serialize_nquads(read_zip_quads(zip_path))
    except Exception:
        print(f"Failed to convert: {zip_path}", file=sys.stderr, flush=True)
        raise


def convert_zip_to_nquads_file(task: tuple[str, str]) -> str:
    zip_path, output_path = task
    Path(output_path).write_bytes(convert_zip_to_nquads(zip_path))
    return output_path


def open_output_file(
    output_dir: Path, prefix: str, file_index: int, compress: bool
) -> gzip.GzipFile | IO[bytes]:
    extension = "nq.gz" if compress else "nq"
    output_path = output_dir / f"{prefix}.{file_index:06d}.{extension}"
    if compress:
        return gzip.open(output_path, "wb")
    return output_path.open("wb")


def split_nquads_results(results: Iterable[bytes]) -> Iterator[list[bytes]]:
    for result in results:
        yield result.splitlines(keepends=True)


def read_nquads_file_groups(result_paths: Iterable[str]) -> Iterator[Iterator[bytes]]:
    for result_path in result_paths:
        path = Path(result_path)
        with path.open("rb") as file:
            yield iter(file.readline, b"")
        path.unlink()


def write_nquads_line_groups(
    line_groups: Iterable[Iterable[bytes]],
    output_dir: Path,
    prefix: str,
    lines_per_file: int,
    compress: bool,
    progress: Progress | None = None,
    task_id: TaskID | None = None,
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    file_index = 0
    line_count = 0
    output_file: gzip.GzipFile | IO[bytes] | None = None

    try:
        for lines in line_groups:
            for line in lines:
                if output_file is None or line_count == lines_per_file:
                    if output_file is not None:
                        output_file.close()
                    output_file = open_output_file(
                        output_dir, prefix, file_index, compress
                    )
                    file_index += 1
                    line_count = 0
                output_file.write(line)
                line_count += 1
            if progress is not None and task_id is not None:
                progress.advance(task_id)
    finally:
        if output_file is not None:
            output_file.close()


def write_nquads_chunks(
    results: Iterable[bytes],
    output_dir: Path,
    prefix: str,
    lines_per_file: int,
    compress: bool,
    progress: Progress | None = None,
    task_id: TaskID | None = None,
) -> None:
    write_nquads_line_groups(
        split_nquads_results(results),
        output_dir,
        prefix,
        lines_per_file,
        compress,
        progress,
        task_id,
    )


def write_nquads_stdout(results: Iterable[bytes]) -> None:
    stdout = sys.stdout.buffer
    for result in results:
        stdout.write(result)
        stdout.flush()


def bounded_nquads_results(
    pool: Pool,
    zip_paths: Iterable[str],
    workers: int,
    converter: Callable[[str], bytes] = convert_zip_to_nquads,
) -> Iterator[bytes]:
    paths = iter(zip_paths)
    pending = deque(
        pool.apply_async(converter, (path,)) for path in islice(paths, workers)
    )
    while pending:
        yield pending.popleft().get()
        for path in islice(paths, 1):
            pending.append(pool.apply_async(converter, (path,)))


def create_progress() -> Progress:
    return Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=Console(stderr=True),
    )


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(
        description="Streams or writes chunked N-Quads from JSON-LD ZIP archives.",
        formatter_class=RichHelpFormatter,
    )
    parser.add_argument(
        "rdf_dir", type=str, help="Root directory containing RDF ZIP archives"
    )
    parser.add_argument(
        "-m",
        "--mode",
        type=str,
        choices=["all", "data", "prov"],
        default="all",
        help="Mode: 'all' for all ZIP files (default), 'data' for entity data only, 'prov' for provenance only",
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=None,
        help="Number of worker processes (defaults to min(8, CPU count))",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        type=str,
        default=None,
        help="Directory where chunked N-Quads files are written instead of stdout",
    )
    parser.add_argument(
        "--lines-per-file",
        type=int,
        default=DEFAULT_LINES_PER_FILE,
        help="Number of N-Quads lines per output file when --output-dir is used",
    )
    parser.add_argument(
        "--gzip",
        action="store_true",
        help="Compress chunked output files with gzip when --output-dir is used",
    )
    parser.add_argument(
        "--prefix",
        type=str,
        default="output",
        help="Output file prefix when --output-dir is used",
    )
    args = parser.parse_args()

    rdf_path = Path(args.rdf_dir).resolve()
    output_dir = Path(args.output_dir).resolve() if args.output_dir else None
    num_workers = args.workers if args.workers else min(8, multiprocessing.cpu_count())

    zip_files = collect_zip_files(
        str(rdf_path),
        only_data=args.mode == "data",
        only_prov=args.mode == "prov",
    )

    ctx = (
        multiprocessing.get_context("spawn")
        if os.name == "nt"
        else multiprocessing.get_context("forkserver")
    )
    with ctx.Pool(processes=num_workers) as pool:
        if output_dir:
            output_dir.mkdir(parents=True, exist_ok=True)
            with create_progress() as progress:
                task_id = progress.add_task(
                    "Writing N-Quads files", total=len(zip_files)
                )
                with TemporaryDirectory(
                    prefix=f".{args.prefix}.", dir=output_dir
                ) as temp_dir:
                    temp_path = Path(temp_dir)
                    conversion_tasks = (
                        (zip_path, str(temp_path / f"{index:06d}.nq"))
                        for index, zip_path in enumerate(zip_files)
                    )
                    result_paths = pool.imap_unordered(
                        convert_zip_to_nquads_file, conversion_tasks, chunksize=10
                    )
                    write_nquads_line_groups(
                        read_nquads_file_groups(result_paths),
                        output_dir,
                        args.prefix,
                        args.lines_per_file,
                        args.gzip,
                        progress,
                        task_id,
                    )
        else:
            results = bounded_nquads_results(pool, zip_files, num_workers)
            write_nquads_stdout(results)


if __name__ == "__main__":  # pragma: no cover
    main()
