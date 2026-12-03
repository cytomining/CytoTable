"""
Utility functions for CytoTable
"""

import fnmatch
import logging
import os
import pathlib
import sys
from pathlib import Path, PurePosixPath
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple, Union, cast

import boto3
import duckdb
import parsl
import pyarrow as pa
from botocore import UNSIGNED
from botocore.config import Config as BotoConfig
from cloudpathlib import AnyPath, CloudPath, S3Client, S3Path
from cloudpathlib.exceptions import InvalidPrefixError
from parsl.app.app import AppBase
from parsl.config import Config
from parsl.errors import NoDataFlowKernelError
from parsl.executors import (
    HighThroughputExecutor,
)
from parsl.executors import ThreadPoolExecutor as ParslThreadPoolExecutor

from cytotable.exceptions import CytoTableException

logger = logging.getLogger(__name__)


def _resolve_source_page_keys(
    *, source_group_names: List[str], page_keys: Dict[str, str]
) -> Dict[str, str]:
    """
    Resolve source pagination keys without overlapping-name collisions.

    Exact group names or stems take precedence. A shorthand substring is
    accepted only when it identifies one group, and the reserved join key
    never applies to raw sources.

    Args:
        source_group_names (List[str]):
            Names of all source groups in the export.
        page_keys (Dict[str, str]):
            Caller-provided or inferred pagination keys.

    Returns:
        Dict[str, str]:
            Pagination columns keyed by resolved source group name.

    Raises:
        CytoTableException:
            Raised when conflicting shorthand keys identify the same group.
    """
    stems = {name: pathlib.Path(name).stem.lower() for name in source_group_names}
    candidates: Dict[str, List[Tuple[str, bool]]] = {}
    for key, column in page_keys.items():
        if key.lower() == "join":
            continue
        exact = [
            name for name, stem in stems.items() if key.lower() in (stem, name.lower())
        ]
        matches = exact or [name for name, stem in stems.items() if key.lower() in stem]
        if len(matches) == 1:
            candidates.setdefault(matches[0], []).append((column, bool(exact)))

    resolved = {}
    for name, options in candidates.items():
        columns = {column for column, exact in options if exact} or {
            column for column, _ in options
        }
        if len(columns) != 1:
            raise CytoTableException(
                f"Ambiguous pagination keys for source group '{name}'. "
                "Provide a pagination key using its exact group name or stem."
            )
        resolved[name] = next(iter(columns))
    return resolved


CYTOTABLE_THREAD_EXECUTOR_LABEL = "cytotable_threads"


def _ensure_thread_executor(config: Config) -> Config:
    """
    Add CytoTable's ThreadPoolExecutor to a Parsl Config if not already present.

    The thread executor is used for I/O-bound image processing tasks so they
    run in-process (no Arrow serialization cost) alongside the HighThroughputExecutor
    that handles the data-preparation pipeline.
    """
    labels = {e.label for e in config.executors}
    if CYTOTABLE_THREAD_EXECUTOR_LABEL not in labels:
        return Config(
            executors=list(config.executors)
            + [
                ParslThreadPoolExecutor(
                    label=CYTOTABLE_THREAD_EXECUTOR_LABEL,
                    max_threads=4,
                )
            ]
        )
    return config


# reference the original init
original_init = AppBase.__init__


def Parsl_AppBase_init_for_docs(self, func, *args, **kwargs):
    """
    A function to extend Parsl.app.app.AppBase with
    docstring from decorated functions rather than
    the decorators from Parsl. Used for
    Sphinx documentation purposes.
    """
    original_init(self, func, *args, **kwargs)
    # add function doc as the app doc
    self.__doc__ = func.__doc__


# set the AppBase to the new init for the docstring.
AppBase.__init__ = Parsl_AppBase_init_for_docs


def _parsl_loaded() -> bool:
    """
    Checks whether Parsl configuration has already been loaded.
    """

    try:
        # try to reference Parsl dataflowkernel
        parsl.dfk()
    except NoDataFlowKernelError:
        # if we detect a Parsl NoDataFlowKernelError
        # return false to indicate parsl config has not yet been loaded.
        return False

    # otherwise we indicate parsl config has already been loaded
    return True


def _default_parsl_config():
    """
    Return a default Parsl configuration for use with CytoTable.

    Only a single executor (HighThroughputExecutor) is included by default.
    Use of Parsl's ThreadPoolExecutor may result in unfreed memory within
    certain systems because of Apache Arrow's memory allocators, so
    _ensure_thread_executor adds it only for workflows -- such as Iceberg
    image-crop export -- that specifically require it.
    """
    return Config(
        executors=[
            HighThroughputExecutor(
                label="htex_default_for_cytotable",
            ),
        ]
    )


# custom sort for resulting columns
def _column_sort(value: str):
    """
    A custom sort for column values as a list.
    To be used with sorted and Pyarrow tables.
    """

    # lowercase str which will be used for comparisons
    # to avoid any capitalization challenges
    value_lower = value.lower()

    # first sorted values (by list index)
    sort_first = [
        "tablenumber",
        "metadata_tablenumber",
        "imagenumber",
        "metadata_imagenumber",
        "objectnumber",
        "object_number",
    ]

    # middle sort value
    sort_middle = "metadata"

    # sorted last (by list order enumeration)
    sort_later = [
        "image",
        "cytoplasm",
        "cells",
        "nuclei",
    ]

    # if value is in the sort_first list
    # return the index from that list
    if value_lower in sort_first:
        return sort_first.index(value_lower)

    # if sort_middle is anywhere in value return
    # next index value after sort_first values
    if sort_middle in value_lower:
        return len(sort_first)

    # if any sort_later are found as the first part of value
    # return enumerated index of sort_later value (starting from
    # relative len based on the above conditionals and lists)
    if any(value_lower.startswith(val) for val in sort_later):
        for _k, _v in enumerate(sort_later, start=len(sort_first) + 1):
            if value_lower.startswith(_v):
                return _k

    # else we return the total length of all sort values
    return len(sort_first) + len(sort_later) + 1


def _duckdb_reader() -> duckdb.DuckDBPyConnection:
    """
    Creates a DuckDB connection for reading source data.

    Note: using this function assumes implementation will
    close the subsequently created DuckDB connection using
    `_duckdb_reader().close()` or using a context manager,
    for ex., using: `with _duckdb_reader() as ddb_reader:`

    Extensions (sqlite_scanner, httpfs) are intentionally not
    installed or loaded here. INSTALL statements take an exclusive
    lock on the extension `.info` file even when the extension is
    already installed, so issuing them per connection fails when
    many threads connect at once on filesystems with unreliable file
    locking (for ex. NFS; see cytomining/CytoTable#525). Instead,
    DuckDB's autoload setting (enabled by default) loads each
    extension on demand the first time a query needs it, which only
    takes shared locks once the extension is installed.

    Returns:
        duckdb.DuckDBPyConnection:
            A configured DuckDB connection. Extension-dependent
            functionality (for ex. sqlite_scan, http(s)/s3 reads)
            relies on DuckDB's autoload of installed extensions.
    """

    import duckdb

    from cytotable.constants import MAX_THREADS

    return duckdb.connect().execute(
        # note: we use an f-string here to
        # dynamically configure threads as appropriate
        f"""
        /*
        Set threads available to duckdb
        See the following for more information:
        https://duckdb.org/docs/sql/pragmas#memory_limit-threads
        */
        PRAGMA threads={MAX_THREADS};

        /*
        Allow unordered results for performance increase possibilities
        See the following for more information:
        https://duckdb.org/docs/sql/configuration#configuration-reference
        */
        PRAGMA preserve_insertion_order=FALSE;
        """,
    )


def _relation_to_arrow_table(relation: duckdb.DuckDBPyRelation) -> pa.Table:
    """
    Materializes a DuckDB relation as an Arrow table, keeping duplicate column names.

    Relation Arrow export renames repeated names (for ex. `id` and `id_1`),
    whereas `con.execute()` results kept them, which callers collapsing
    duplicates by name (for ex. a `SELECT *` over a join) depend on.
    The `con.execute()` Arrow export is deprecated in DuckDB 2.0.

    Args:
        relation (duckdb.DuckDBPyRelation):
            Relation from `con.sql(...)`.

    Returns:
        pa.Table:
            The relation's rows, with the column names as written in the query.
    """

    return relation.to_arrow_table().rename_columns(relation.columns)


def _raise_if_sqlite_readonly_error(
    duckdb_exc: duckdb.Error, source_path: Union[str, pathlib.Path]
) -> None:
    """
    Detects the "attempt to write a readonly database" error which
    DuckDB's sqlite_scanner raises when a SQLite source is in WAL
    journal mode and lacks write access to its directory (SQLite
    requires the ability to create '-wal'/'-shm' companion files even
    for read-only queries against a WAL-mode database, so this is not
    avoidable via read-only connection settings). When detected, this
    raises a more actionable SQLiteReadOnlyException with a suggested
    fix; otherwise it returns without raising, leaving the original
    exception for the caller to handle.

    Args:
        duckdb_exc (duckdb.Error):
            The duckdb error raised while scanning a SQLite source.
        source_path (Union[str, pathlib.Path]):
            Path to the SQLite source which triggered the error.

    Raises:
        SQLiteReadOnlyException:
            When the underlying error matches the known WAL/readonly
            failure mode.
    """

    import shlex

    from cytotable.exceptions import SQLiteReadOnlyException

    if "attempt to write a readonly database" not in str(duckdb_exc).lower():
        return

    source_path_arg = shlex.quote(str(source_path))

    raise SQLiteReadOnlyException(
        f"Unable to read SQLite source '{source_path}' because it appears to be in "
        "WAL journal mode without write access to its directory. SQLite requires "
        "the ability to create '-wal'/'-shm' companion files even for read-only "
        "queries against a WAL-mode database, so this cannot be resolved through "
        "read-only connection settings alone. This commonly happens when a .sqlite "
        "file is copied without its '-wal'/'-shm' companion files, or is accessed "
        "from read-only storage.\n\n"
        "To fix this, run the following once on a system where you have write "
        "access to the file, then retry:\n\n"
        f"    sqlite3 {source_path_arg} 'PRAGMA journal_mode=DELETE;'\n\n"
        "This checkpoints the database out of WAL mode permanently. This is a safe "
        "change to make: DELETE is SQLite's original and still most widely used "
        "journal mode, it does not alter or remove any data in the database, and it "
        "does not require the database to be closed or otherwise unavailable "
        "beforehand. The only trade-off is that DELETE mode does not allow readers "
        "and writers to access the database simultaneously (unlike WAL mode), which "
        "is not a concern for a database that is being read from as a static "
        "source, as is the case here."
    ) from duckdb_exc


def _sqlite_mixed_type_query_to_parquet(
    source_path: str,
    table_name: str,
    page_key: Optional[str],
    pageset: Optional[Tuple[Union[int, float], Union[int, float]]],
    sort_output: bool,
    tablenumber: Optional[int] = None,
    limit: Optional[int] = None,
) -> pa.Table:
    """
    Performs SQLite table data extraction where one or many
    columns include data values of potentially mismatched type
    such that the data may be exported to Arrow for later use.

    Args:
        source_path (str):
            A str which is a path to a SQLite database file.
        table_name (str):
            The name of the table being queried.
        page_key (Optional[str]):
            Column identifying pagination chunks, or None for an unpaged read.
        pageset (Optional[Tuple[Union[int, float], Union[int, float]]]):
            Pagination bounds, or None to read without a range filter.
        sort_output (bool):
            Specifies whether to sort cytotable output or not.
        tablenumber (Optional[int]):
            An optional table number to append to the results.
            Defaults to None.
        limit (Optional[int]):
            Maximum rows to read, for bounded schema samples before pagination.

    Returns:
        pa.Table:
            A PyArrow table containing the extracted rows, with mixed-type
            cells coerced to nulls where storage class disagrees with column
            type.

    Raises:
        ValueError:
            Raised when pagination bounds are supplied without a page key.
    """
    import sqlite3

    import pyarrow as pa

    from cytotable.constants import SQLITE_AFFINITY_DATA_TYPE_SYNONYMS
    from cytotable.exceptions import DatatypeException

    if pageset is not None and page_key is None:
        raise ValueError("A page key is required when pagination bounds are supplied.")

    # open sqlite3 connection
    with sqlite3.connect(source_path) as conn:
        cursor = conn.cursor()

        # Gather table column details including datatype.
        # Note: uses SQLite pragma for table information.
        # See the following for more information:
        # https://sqlite.org/pragma.html#pragma_table_info
        cursor.execute(
            """
            SELECT :table_name as table_name,
                    name as column_name,
                    type as column_type
            FROM pragma_table_info(:table_name)
            /* explicit column ordering by 'cid' */
            ORDER BY cid ASC;
            """,
            {"table_name": table_name},
        )

        # gather column metadata details as list of dictionaries
        column_info = [
            dict(zip([desc[0] for desc in cursor.description], row))
            for row in cursor.fetchall()
        ]

        def _sqlite_affinity_data_type_lookup(col_type: str) -> str:
            # seek the translated type from SQLITE_AFFINITY_DATA_TYPE_SYNONYMS
            translated_type = [
                key
                for key, values in SQLITE_AFFINITY_DATA_TYPE_SYNONYMS.items()
                if col_type in values
            ]

            # if we're unable to find a synonym for the type, raise an error
            if not translated_type:
                raise DatatypeException(
                    f"Unable to find SQLite data type synonym for {col_type}."
                )

            # return the translated type for use in SQLite
            return translated_type[0]

        # build tablenumber segment addition (if necessary)
        tablenumber_sql = (
            # to become tablenumber in sql select later with integer
            f"CAST({tablenumber} AS INTEGER) as TableNumber, "
            if tablenumber is not None
            # if we don't have a tablenumber value, don't introduce the column
            else ""
        )

        # create cases for mixed-type handling in each column discovered above
        query_parts = tablenumber_sql + ", ".join([f"""
            CASE
                /* when the storage class type doesn't match the column, return nulltype */
                WHEN typeof({col["column_name"]}) !=
                '{_sqlite_affinity_data_type_lookup(col["column_type"].lower())}' THEN NULL
                /* else, return the normal value */
                ELSE {col["column_name"]}
            END AS {col["column_name"]}
            """ for col in column_info])

        # Schema inspection can sample rows before a pagination key exists.
        where_sql = (
            f"WHERE {page_key} BETWEEN {pageset[0]} AND {pageset[1]}"
            if pageset is not None
            else ""
        )
        order_sql = (
            f"ORDER BY {page_key}" if sort_output and page_key is not None else ""
        )
        limit_sql = "LIMIT :limit" if limit is not None else ""
        sql_stmt = f"""
            SELECT
                {query_parts}
            FROM {table_name}
            {where_sql}
            {order_sql}
            {limit_sql};
            """

        # execute the sql stmt
        cursor.execute(sql_stmt, {"limit": limit})
        # collect the results and include the column name with values
        results = [
            dict(zip([desc[0] for desc in cursor.description], row))
            for row in cursor.fetchall()
        ]

        # close the sqlite3 cursor
        cursor.close()

    # close the sqlite3 connection
    # note: context manager does not automatically close the connection
    # as per notes found under:
    # https://docs.python.org/3/library/sqlite3.html#sqlite3-connection-context-manager
    conn.close()

    # return arrow table with results
    return pa.Table.from_pylist(results)


def _cache_cloudpath_to_local(path: AnyPath) -> pathlib.Path:
    """
    Takes a cloudpath and uses cache to convert to a local copy
    for use in scenarios where remote work is not possible (sqlite).

    Args:
        path (AnyPath):
            A filepath which will be checked and potentially
            converted to a local filepath.

    Returns:
        pathlib.Path:
            A local pathlib.Path to cached version of cloudpath file.
    """

    # check that the path is a file (caching won't work with a dir)
    # and check that the file is of sqlite type
    # (other file types will be handled remotely in cloud)
    if (
        isinstance(path, CloudPath)
        and path.is_file()
        and path.suffix.lower() in [".sqlite", ".npz"]
    ):
        try:
            # update the path to be the local filepath for reference in CytoTable ops
            # note: incurs a data read which will trigger caching of the file
            path = pathlib.Path(path.fspath)
        except InvalidPrefixError:
            # share information about not finding a cloud path
            logger.info(
                "Did not detect a cloud path based on prefix. Defaulting to use local path operations."
            )

    return path


def _arrow_type_cast_if_specified(
    column: Dict[str, str], data_type_cast_map: Dict[str, str]
) -> Dict[str, str]:
    """
    Attempts to cast data types for an PyArrow field using provided a data_type_cast_map.

    Args:
        column (Dict[str, str]):
            Dictionary which includes a column idx, name, and dtype
        data_type_cast_map (Dict[str, str]):
            A dictionary mapping data type groups to specific types.
            Roughly includes Arrow data types language from:
            https://arrow.apache.org/docs/python/api/datatypes.html
            Example: {"float": "float32"}

    Returns:
        Dict[str, str]:
            A potentially data type updated dictionary of column information
    """

    from cytotable.constants import DDB_DATA_TYPE_SYNONYMS

    # for casting to new float type
    if "float" in data_type_cast_map.keys() and column["column_dtype"] in [
        "REAL",
        "DOUBLE",
    ]:
        return {
            "column_id": column["column_id"],
            "column_name": column["column_name"],
            "column_dtype": [
                key
                for key, value in DDB_DATA_TYPE_SYNONYMS.items()
                if data_type_cast_map["float"] in value
            ][0],
        }

    # for casting to new int type
    elif "integer" in data_type_cast_map.keys() and column["column_dtype"] in [
        "TINYINT",
        "SMALLINT",
        "INTEGER",
        "BIGINT",
        "HUGEINT",
        "UTINYINT",
        "USMALLINT",
        "UINTEGER",
        "UBIGINT",
    ]:
        return {
            "column_id": column["column_id"],
            "column_name": column["column_name"],
            "column_dtype": [
                key
                for key, value in DDB_DATA_TYPE_SYNONYMS.items()
                if data_type_cast_map["integer"] in value
            ][0],
        }

    # else we retain the existing data field type
    return column


def _expand_path(
    path: Union[str, pathlib.Path, AnyPath],
) -> Union[pathlib.Path, AnyPath]:
    """
    Expands "~" user directory references with the user's home directory, and expands variable references with values from the environment. After user/variable expansion, the path is resolved and an absolute path is returned.

    Args:
        path (Union[str, pathlib.Path, AnyPath]):
            Path to expand.

    Returns:
        Union[pathlib.Path, AnyPath]:
            A local pathlib.Path or Cloudpathlib.AnyPath type path.
    """

    import os
    import pathlib

    from cloudpathlib import AnyPath

    # expand environment variables and resolve the path as absolute
    modifed_path = AnyPath(os.path.expandvars(path))

    # note: we use pathlib.Path here to help expand local paths (~, etc)
    if isinstance(modifed_path, pathlib.Path):
        modifed_path = modifed_path.expanduser()

    return modifed_path.resolve()


def _get_cytotable_version() -> str:
    """
    Seeks the current version of CytoTable from package metadata.

    Returns:
        str:
            A string representing the version of CytoTable currently being used.
    """

    import cytotable

    return cytotable.__version__


def _write_parquet_table_with_metadata(table: pa.Table, **kwargs) -> None:
    """
    Adds metadata to parquet output from CytoTable.
    Note: this mostly wraps pyarrow.parquet.write_table
    https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html

    Args:
        table (pa.Table):
            Pyarrow table to be serialized as parquet table.
        **kwargs:
            kwargs provided to this function roughly align with
            pyarrow.parquet.write_table. The following might be
            examples of what to expect here:
            - where: str or pyarrow.NativeFile
    """

    from pyarrow import parquet

    from cytotable.constants import CYTOTABLE_DEFAULT_PARQUET_METADATA
    from cytotable.utils import _get_cytotable_version

    parquet.write_table(
        table=table.replace_schema_metadata(
            metadata=CYTOTABLE_DEFAULT_PARQUET_METADATA
        ),
        **kwargs,
    )


def _gather_tablenumber_checksum(pathname: str, buffer_size: int = 1048576) -> int:
    """
    Build and return a checksum for use as a unique identifier across datasets
    referenced from cytominer-database:
    https://github.com/cytomining/cytominer-database/blob/master/cytominer_database/ingest_variable_engine.py#L129

    Args:
        pathname (str):
            A path to a file with which to generate the checksum on.
        buffer_size (int):
            Buffer size to use for reading data.

    Returns:
        int:
            an integer representing the checksum of the pathname file.
    """

    import os
    import zlib

    # check whether the buffer size is larger than the file_size
    file_size = os.path.getsize(pathname)
    if file_size < buffer_size:
        buffer_size = file_size

    # open file
    with open(str(pathname), "rb") as stream:
        # begin result formation
        result = zlib.crc32(bytes(0))
        while True:
            # read data from stream using buffer size
            buffer = stream.read(buffer_size)
            if not buffer:
                # if we have no more data to use, break while loop
                break
            # use buffer read data to form checksum
            result = zlib.crc32(buffer, result)

    return result & 0xFFFFFFFF


def _unwrap_value(val: Union[parsl.dataflow.futures.AppFuture, Any]) -> Any:
    """
    Helper function to unwrap futures from values or return values
    where there are no futures.

    Args:
        val (Union[parsl.dataflow.futures.AppFuture, Any]):
            A value which may or may not be a Parsl future which
            needs to be evaluated.

    Returns:
        Any:
            Returns the value as-is if there's no future, the future
            result if Parsl futures are encountered.
    """

    # if we have a future value, evaluate the result
    if isinstance(val, parsl.dataflow.futures.AppFuture):
        return val.result()
    elif isinstance(val, list):
        # if we have a list of futures, return the results
        if isinstance(val[0], parsl.dataflow.futures.AppFuture):
            return [elem.result() for elem in val]
    # otherwise return the value
    return val


def _unwrap_source(
    source: Union[
        Dict[str, Union[parsl.dataflow.futures.AppFuture, Any]],
        Union[parsl.dataflow.futures.AppFuture, Any],
    ],
) -> Union[Dict[str, Any], Any]:
    """
    Helper function to unwrap futures from sources.

    Args:
        source (Union[Dict[str, Union[parsl.dataflow.futures.AppFuture, Any]], Union[parsl.dataflow.futures.AppFuture, Any]]):
            A source is a portion of an internal data structure used by
            CytoTable for processing and organizing data results. May be a
            dictionary of values (some of which may be Parsl futures) or
            a single value or future.

    Returns:
        Union[Dict[str, Any], Any]:
            An evaluated dictionary or other value type.
    """
    # if we have a dictionary, unwrap any values which may be futures
    if isinstance(source, dict):
        return {key: _unwrap_value(val) for key, val in source.items()}
    else:
        # otherwise try to unwrap the source as-is without dictionary nesting
        return _unwrap_value(source)


def evaluate_futures(
    sources: Union[Dict[str, List[Dict[str, Any]]], List[Any], str],
) -> Any:
    """
    Evaluates any Parsl futures for use within other tasks.
    This enables a pattern of Parsl app usage as "tasks" and delayed
    future result evaluation for concurrency.

    Args:
        sources (Union[Dict[str, List[Dict[str, Any]]], List[Any], str]):
            Sources are an internal data structure used by CytoTable for
            processing and organizing data results. They may include futures
            which require asynchronous processing through Parsl, so we
            process them through this function.

    Returns:
        Any:
            A data structure which includes evaluated futures where they were found.
    """

    return (
        {
            source_group_name: [
                # unwrap sources into future results
                _unwrap_source(source)
                for source in (
                    source_group_vals.result()
                    # if we have a future, return the result
                    if isinstance(source_group_vals, parsl.dataflow.futures.AppFuture)
                    # otherwise return the value
                    else source_group_vals
                )
            ]
            for source_group_name, source_group_vals in sources.items()
            # if we have a dict, use the above, otherwise unwrap the value in case of future
        }
        if isinstance(sources, dict)
        else _unwrap_value(sources)
    )


def _remove_empty_dirs(path: Union[str, pathlib.Path]) -> None:
    """
    Recursively remove empty directories beneath ``path`` (bottom-up).

    Used to clean up intermediate staging directories left behind after chunked
    parquet output has been moved or concatenated to its final location. Only
    empty directories are removed, so output files (and any directory that still
    contains them) are preserved. ``path`` itself is always left in place, and
    a non-existent or non-directory ``path`` is a no-op.

    Performing this cleanup once, after all Parsl tasks have completed, avoids
    races between concurrent per-chunk tasks which previously removed shared
    staging directories while sibling tasks were still writing into them
    (see cytomining/CytoTable#442).

    Args:
        path (Union[str, pathlib.Path]):
            Root directory to sweep for empty subdirectories.
    """

    root = pathlib.Path(path)
    if not root.is_dir():
        return

    # Walk bottom-up so child directories are removed before their parents,
    # letting a parent become empty and be removed within the same pass.
    for current_dir, _dirs, _files in os.walk(root, topdown=False):
        directory = pathlib.Path(current_dir)
        # never remove the provided root itself, only its empty descendants
        if directory == root:
            continue
        try:
            directory.rmdir()
        except OSError:
            # directory still holds output (or was already removed); leave it
            pass


def _generate_pagesets(
    keys: List[Union[int, float]], chunk_size: int
) -> List[Tuple[Union[int, float], Union[int, float]]]:
    """
    Generate a pageset (keyset pagination) from a list of keys.

    Args:
        keys (List[Union[int, float]]):
            List of keys to paginate.
        chunk_size (int):
            Size of each chunk/page.

    Returns:
        List[Tuple[Union[int, float], Union[int, float]]]:
            List of (start_key, end_key) tuples representing each page.
    """

    # Initialize an empty list to store the chunks/pages
    chunks = []

    # Start index for iteration through the keys
    i = 0

    while i < len(keys):
        # Get the start key for the current chunk
        start_key = keys[i]

        # Calculate the end index for the current chunk
        end_index = min(i + chunk_size, len(keys)) - 1

        # Get the end key for the current chunk
        end_key = keys[end_index]

        # Ensure non-overlapping by incrementing the start of the next range if there are duplicates
        while end_index + 1 < len(keys) and keys[end_index + 1] == end_key:
            end_index += 1

        # Append the current chunk (start_key, end_key) to the list of chunks
        chunks.append((start_key, end_key))

        # Update the index to start from the next chunk
        i = end_index + 1

    # Return the list of chunks/pages
    return chunks


def _natural_sort(list_to_sort: List[Any]) -> List[Any]:
    """
    Sorts the given iterable using natural sort adapted from approach
    provided by the following link:
    https://stackoverflow.com/a/4836734

    Args:
        list_to_sort (List[Any]):
            The list to sort.

    Returns:
        List[Any]:
            The sorted list.
    """
    import re

    return sorted(
        list_to_sort,
        # use a custom key to sort the list
        key=lambda key: [
            # use integer of c if it's a digit, otherwise str
            int(c) if c.isdigit() else c
            # Split the key into parts, separating numbers from alphabetic characters
            for c in re.split("([0-9]+)", str(key))
        ],
    )


def _extract_npz_to_parquet(
    source_path: str,
    dest_path: str,
    tablenumber: Optional[int] = None,
) -> str:
    """
    Extract data from an .npz file created by DeepProfiler
    as a tabular dataset and write to parquet.

    DeepProfiler creates datasets which look somewhat like this:
    Keys in the .npz file: ['features', 'metadata', 'locations']

    Variable: features
    Shape: (229, 6400)
    Data type: float32

    Variable: locations
    Shape: (229, 2)
    Data type: float64

    Variable: metadata
    Shape: ()
    Data type: object
    Whole object: {
    'Metadata_Plate': 'SQ00014812',
    'Metadata_Well': 'A01',
    'Metadata_Site': 1,
    'Plate_Map_Name': 'C-7161-01-LM6-022',
    'RNA': 'SQ00014812/r01c01f01p01-ch3sk1fk1fl1.png',
    'ER': 'SQ00014812/r01c01f01p01-ch2sk1fk1fl1.png',
    'AGP': 'SQ00014812/r01c01f01p01-ch4sk1fk1fl1.png',
    'Mito': 'SQ00014812/r01c01f01p01-ch5sk1fk1fl1.png',
    'DNA': 'SQ00014812/r01c01f01p01-ch1sk1fk1fl1.png',
    'Treatment_ID': 0,
    'Treatment_Replicate': 1,
    'Treatment': 'DMSO@NA',
    'Compound': 'DMSO',
    'Concentration': '',
    'Split': 'Training',
    'Metadata_Model': 'efficientnet'
    }

    Args:
        source_path (str):
            Path to the .npz file.
        dest_path (str):
            Destination path for the parquet file.
        tablenumber (Optional[int]):
            Optional tablenumber to be added to the data.

    Returns:
        str:
            Path to the exported parquet file.
    """

    import pathlib

    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as parquet

    # Load features from the .npz file
    with open(source_path, "rb") as data:
        loaded_npz = np.load(file=data, allow_pickle=True)
        # find the shape of the features, which will help structure
        # data which doesn't yet conform to the same shape (by row count).
        rows = loaded_npz["features"].shape[0]
        # note: we use [()] to load the numpy array as a python dict
        metadata = loaded_npz["metadata"][()]
        # fetch the metadata model name, falling back to "DP" if not found
        feature_prefix = metadata.get("Metadata_Model", "DP")
        # we transpose the feature data for more efficient
        # columnar-focused access
        feature_data = loaded_npz["features"].T

        npz_as_pydict = {
            # add metadata to the table
            # note: metadata within npz files corresponds to a dictionary of
            # various keys and values related to the feature and location data.
            "Metadata_TableNumber": pa.array([tablenumber] * rows, type=pa.int64()),
            "Metadata_NPZSource": pa.array(
                [pathlib.Path(source_path).name] * rows, type=pa.string()
            ),
            **{key: [metadata[key]] * rows for key in metadata.keys()},
            # add locations data to the table
            "Location_Center_X": [loaded_npz["locations"][i][0] for i in range(rows)],
            "Location_Center_Y": [loaded_npz["locations"][i][1] for i in range(rows)],
            # add features data to the table
            **{
                f"{feature_prefix}_{feature_idx + 1}": feature_data[feature_idx]
                for feature_idx in range(feature_data.shape[0])
            },
        }

    # convert the numpy arrays to a PyArrow table and write to parquet
    parquet.write_table(pa.Table.from_pydict(npz_as_pydict), dest_path)

    return dest_path


def map_pyarrow_type(
    field_type: pa.DataType, data_type_cast_map: Optional[Dict[str, str]]
) -> pa.DataType:
    """
    Map PyArrow types dynamically to handle nested types and casting.

    This function takes a PyArrow `field_type` and dynamically maps
    it to a valid PyArrow type, handling nested types (e.g., lists,
    structs) and resolving type conflicts (e.g., integer to float).
    It also supports custom type casting using the
    `data_type_cast_map` parameter.

    Args:
        field_type (pa.DataType):
            The PyArrow data type to be mapped.
            This can include simple types (e.g., int, float, string)
            or nested types (e.g., list, struct).
        data_type_cast_map (Optional[Dict[str, str]]):
            A dictionary mapping data type groups to specific types.
            This allows for custom type casting.
            For example:
            - {"float": "float32"} maps
            floating-point types to `float32`.
            - {"int": "int64"} maps integer
            types to `int64`.
            If `data_type_cast_map` is
            None, default PyArrow types are used.

    Returns:
        pa.DataType:
            The mapped PyArrow data type.
            If no mapping is needed, the original
            `field_type` is returned.
    """

    if pa.types.is_list(field_type):
        # Handle list types (e.g., list<element: float>)
        return pa.list_(
            map_pyarrow_type(
                field_type=field_type.value_type, data_type_cast_map=data_type_cast_map
            )
        )
    elif pa.types.is_struct(field_type):
        # Handle struct types recursively
        return pa.struct(
            [
                (
                    field.name,
                    map_pyarrow_type(
                        field_type=field.type, data_type_cast_map=data_type_cast_map
                    ),
                )
                for field in field_type
            ]
        )
    elif pa.types.is_floating(field_type):
        # Handle floating-point types
        if data_type_cast_map and "float" in data_type_cast_map:
            return pa.type_for_alias(data_type_cast_map["float"])
        return pa.float64()  # Default to float64 if no mapping is provided
    elif pa.types.is_integer(field_type):
        # Handle integer types
        if data_type_cast_map and "integer" in data_type_cast_map:
            return pa.type_for_alias(data_type_cast_map["integer"])
        return pa.int64()  # Default to int64 if no mapping is provided
    elif pa.types.is_string(field_type):
        # Handle string types
        return pa.string()
    elif pa.types.is_null(field_type):
        # Handle null types
        return pa.null()
    else:
        # Default to the original type if no mapping is needed
        return field_type


def find_anndata_metadata_field_names(
    source: Union[str, pathlib.Path],
) -> tuple[list[str], list[str]]:
    """
    Classify the source table columns as
    numeric and non-numeric.

    Scans the Parquet file schema
    and returns two lists of column names:
    those with numeric types (float, integer, decimal)
    and those with any other type. This is handy for
    separating AnnData metadata fields by basic
    numeric-ness for downstream processing.

    Args:
        source (Union[str, pathlib.Path]):
            Path to a Parquet file to inspect.

    Returns:
        tuple[list[str], list[str]]:
            A 2-tuple ``(numeric_fields, non_numeric_fields)``, where each
            element is a list of column names.
    """

    import pyarrow.parquet as parquet

    # read the schema from the parquet file
    schema = parquet.read_schema(str(source))

    # gather numeric fields based on PyArrow types
    numeric_fields = [
        field.name
        for field in schema
        if pa.types.is_floating(field.type)
        or pa.types.is_integer(field.type)
        or pa.types.is_decimal(field.type)
    ]

    # gather everything else as non-numeric
    non_numeric_fields = [
        field.name for field in schema if field.name not in numeric_fields
    ]

    return numeric_fields, non_numeric_fields


def _glob_pattern_matches(rel_parts: Tuple[str, ...], pat_parts: List[str]) -> bool:
    """
    Match path components against pattern components using pathlib-glob
    semantics: ``**`` matches zero or more components, ``*`` and ``?`` are
    fnmatch wildcards within a single component, and matching is anchored at
    the left of ``rel_parts``.

    Args:
        rel_parts (Tuple[str, ...]):
            Path components of the candidate, relative to the search root
            (e.g. ``("analysis", "Cells.csv")``).
        pat_parts (List[str]):
            Pattern components produced by splitting the glob on ``"/"``
            (e.g. ``["**", "*.csv"]``).

    Returns:
        bool:
            ``True`` if ``rel_parts`` matches ``pat_parts`` under the semantics
            described above, else ``False``.
    """
    if not pat_parts:
        return not rel_parts
    head, *rest = pat_parts
    if head == "**":
        for i in range(len(rel_parts) + 1):
            if _glob_pattern_matches(rel_parts[i:], rest):
                return True
        return False
    if not rel_parts:
        return False
    if fnmatch.fnmatchcase(rel_parts[0], head):
        return _glob_pattern_matches(rel_parts[1:], rest)
    return False


def _glob_follow_symlinks(start: Path, pattern: str) -> Iterator[Path]:
    """
    Like ``Path.glob(pattern)``, but follows symlinked directories on every
    Python version CytoTable supports. Intended for local and network
    filesystems only - cloud object stores have no filesystem symlinks and
    must use the ``CloudPath`` branches in :func:`cloud_glob`. ``Path.glob``
    only gained ``recurse_symlinks=True`` in 3.13; on 3.10-3.12 we walk the
    tree with ``os.walk(followlinks=True)`` and match each entry's relative
    path against the full pattern, so any pattern accepted by ``Path.glob``
    works across versions.

    Args:
        start (Path):
            Root directory to glob under. Must reference a local or network
            filesystem path.
        pattern (str):
            Glob pattern relative to ``start`` (e.g. ``"**/*.csv"``).

    Yields:
        Path:
            ``pathlib.Path`` entries matching ``pattern``, deduplicated so
            that two paths resolving to the same real file are only yielded
            once.
    """
    if sys.version_info >= (3, 13):
        # ``Path.glob(recurse_symlinks=True)`` yields each reachable path,
        # so two symlinks pointing at the same target produce duplicate
        # entries. Deduplicate by real path. The 3.10-3.12 walker prunes
        # alias directories before descent and so already yields unique
        # paths.
        seen: Set[str] = set()
        for path in start.glob(pattern, recurse_symlinks=True):
            real = os.path.realpath(path)
            if real in seen:
                continue
            seen.add(real)
            yield path
        return

    yield from _walk_and_match(start, pattern)


def _walk_and_match(start: Path, pattern: str) -> Iterator[Path]:
    """
    Walk ``start`` with ``os.walk(followlinks=True)`` and yield entries
    whose path (relative to ``start``) matches ``pattern`` under
    pathlib-glob semantics. Implements the 3.10-3.12 fallback used by
    :func:`_glob_follow_symlinks`. Subdirectories whose real path has
    already been entered are pruned before descent so that cyclic or
    aliasing symlinks neither hang the walk nor produce duplicate yields.

    Args:
        start (Path):
            Root directory of the walk. Must reference a local or network
            filesystem path.
        pattern (str):
            Glob pattern relative to ``start`` (e.g. ``"**/*.csv"``).

    Yields:
        Path:
            ``pathlib.Path`` entries (files or directories) matching
            ``pattern``.
    """
    pat_parts = pattern.split("/")
    visited_dirs: Set[str] = {os.path.realpath(start)}
    for root, dirs, files in os.walk(start, followlinks=True):
        # Prune subdirectories whose real path we've already entered, so that
        # cyclic symlinks (e.g. ``start/foo -> start/``) cannot trap os.walk
        # in an infinite descent.
        kept = []
        for d in dirs:
            d_real = os.path.realpath(os.path.join(root, d))
            if d_real in visited_dirs:
                continue
            visited_dirs.add(d_real)
            kept.append(d)
        dirs[:] = kept

        root_path = Path(root)
        for name in (*dirs, *files):
            full = root_path / name
            rel_parts = full.relative_to(start).parts
            if _glob_pattern_matches(rel_parts, pat_parts):
                yield full


def cloud_glob(
    start: Union[str, CloudPath, Path],
    pattern: str,
    max_matches: Optional[int] = None,
    cp_client: Optional[S3Client] = None,
    boto_s3_client: Optional[Any] = None,
) -> Iterator[Union[CloudPath, Path]]:
    """
    Globs under `start` and yields matching paths.
    We provide cloud-platform specific optimizations
    as needed based on platform SDK's.

    Behavior by input type:
      - S3 (cloudpathlib S3Path or 's3://...'):
          Use unsigned boto3 to list keys and yield unsigned cloudpathlib.S3Path.
      - Other CloudPath (e.g., GCS/Azure/local providers via cloudpathlib):
          Fallback to CloudPath.glob(pattern), yielding CloudPath.
      - Local or network filesystem (pathlib.Path or non-s3 string):
          Walk with symlinked subdirectories followed, yielding pathlib.Path.

    Symlink-following is only applied to the local-/network-filesystem
    branch. Object stores (S3, GCS, Azure) do not have filesystem-level
    symlinks, so the CloudPath branches are unaffected.

    Args:
        start (Union[str, CloudPath, Path]):
            CloudPath, pathlib.Path, or URI string.
        pattern (str):
            Glob pattern *relative to* `start` (supports ** for S3 branch).
        max_matches (Optional[int]):
            Optional cap on yielded results.
        cp_client (Optional[S3Client]):
            cloudpathlib S3Client (unsigned recommended).
        boto_s3_client (Optional[Any]):
            boto3 S3 client (unsigned recommended).

    Yields:
        Union[CloudPath, Path]:
            cloudpathlib.S3Path for S3, CloudPath for other cloud providers,
            or pathlib.Path for local filesystem entries.

    Raises:
        TypeError:
            Raised when ``start`` is not a ``CloudPath``, ``pathlib.Path``,
            or string URI.
    """

    def _ensure_trailing_slash(s: str) -> str:
        return s if s.endswith("/") else s + "/"

    def _matches(rel: str, pat: str) -> bool:
        """
        Pathlib semantics: '**/*.csv' does NOT match 'file.csv'.
        If pattern starts with '**/', also try the root-level variant(s).
        """
        if PurePosixPath(rel).match(pat):
            return True
        # if pattern starts with one or more '**/', progressively strip them
        # so '**/*.csv' also tries '*.csv', etc.
        while pat.startswith("**/"):
            pat = pat[3:]
            if PurePosixPath(rel).match(pat):
                return True
        return False

    # ---- Branch 1: already a CloudPath ----
    if isinstance(start, CloudPath):
        cp = start
        if isinstance(cp, S3Path):
            s3cli = boto_s3_client or boto3.client(
                "s3", config=BotoConfig(signature_version=UNSIGNED)
            )
            s3_cp_client = cp_client or S3Client(no_sign_request=True)

            bucket = cp.bucket
            base_prefix = _ensure_trailing_slash(cp.key)

            paginator = s3cli.get_paginator("list_objects_v2")
            yielded = 0
            for page in paginator.paginate(Bucket=bucket, Prefix=base_prefix):
                for obj in page.get("Contents") or []:
                    key = obj["Key"]
                    rel = (
                        key[len(base_prefix) :] if key.startswith(base_prefix) else key
                    )
                    if _matches(rel, pattern):
                        yield S3Path(f"s3://{bucket}/{key}", client=s3_cp_client)
                        yielded += 1
                        if max_matches is not None and yielded >= max_matches:
                            return
            return

        # Non-S3 CloudPath fallback
        yielded = 0
        for child in cp.glob(pattern):
            yield child
            yielded += 1
            if max_matches is not None and yielded >= max_matches:
                return
        return

    # ---- Branch 2: local Path ----
    if isinstance(start, Path):
        yielded = 0
        for child in _glob_follow_symlinks(start, pattern):
            yield child
            yielded += 1
            if max_matches is not None and yielded >= max_matches:
                return
        return

    # ---- Branch 3: string path ----
    if isinstance(start, str):
        if start.startswith("s3://"):
            s3_cp_client = cp_client or S3Client(no_sign_request=True)
            cp_root = s3_cp_client.CloudPath(start)
            # re-enter CloudPath branch
            yield from cloud_glob(
                cp_root,
                pattern,
                max_matches=max_matches,
                cp_client=s3_cp_client,
                boto_s3_client=boto_s3_client,
            )
            return
        else:
            base = Path(start)
            yielded = 0
            for child in _glob_follow_symlinks(base, pattern):
                yield child
                yielded += 1
                if max_matches is not None and yielded >= max_matches:
                    return
            return

    raise TypeError(f"Unsupported path type: {type(start)!r}")
