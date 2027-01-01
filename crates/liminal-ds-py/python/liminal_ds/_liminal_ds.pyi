"""Type stubs for the liminal_ds._liminal_ds native extension module."""

import datetime
from collections.abc import AsyncIterator
from typing import Any, Literal, NotRequired, TypedDict, overload

# ---------------------------------------------------------------------------
# Shared type aliases
# ---------------------------------------------------------------------------

#: Full LDS version: ``{timestamp}.{tail}``, with a 32-character lowercase hex tail.
#: Example: ``"LDS20260308.143022.518734Z.0123456789abcdef0123456789abcdef"``.
LdsVersionStr = str

#: Accepted user_metadata argument: any JSON-serialisable value.
UserMetadata = Any

#: Valid Arrow compression codec values.
Compression = Literal["lz4", "zstd", "none"]

#: Compression argument for :meth:`~LiminalDS.put`, which additionally accepts
#: ``"default"`` (resolves to ``"none"`` for JSON and ``"lz4"`` for Feather).
PutCompression = Literal["lz4", "zstd", "none", "default"]

# ---------------------------------------------------------------------------
# Metadata dict
# ---------------------------------------------------------------------------
#
# Returned by every put/get/list call.  Defined as a plain dict alias rather
# than a TypedDict so callers don't need to import it; the fields below are
# documented for reference.
#
# Keys:
#   metadata_version : int
#   name             : str
#   version          : str  (full LDS version)
#   size             : int  (bytes)
#   content_type     : dict[str, str]  – {"type": "json"|"feather"|"binary"|"deleted", ...}
#   written_at       : datetime.datetime  (timezone-aware UTC)
#   user_metadata    : dict[str, Any] | None
#   is_deleted       : bool
#   uri              : str  (lds:// URI)

MetadataDict = dict[str, Any]

# ---------------------------------------------------------------------------
# Lightweight list-entry dict
# ---------------------------------------------------------------------------
#
# Returned by ``list`` / ``get_history`` when ``fetch_metadata=False``
# (the default).  No extra S3 round-trips beyond ``ListObjectsV2``.

class ListEntryDict(TypedDict):
    """Lightweight listing entry returned when ``fetch_metadata=False``."""

    name: str
    version: str
    is_deleted: bool
    uri: str

class DeleteOutcomeDict(TypedDict):
    """Per-version deletion outcome; error is None on success."""

    name: str
    version: str | None
    error: str | None

class PrefixEntryDict(TypedDict):
    """Entry yielded by hierarchical or label-inclusive listings.

    Directory entries have ``type="directory"`` and ``name``, plus ``labels``
    when ``include_labels=True``. Labels describe only that exact prefix.
    Leaf entries have ``type="leaf"`` plus all :class:`ListEntryDict` fields
    (or full metadata fields when ``fetch_metadata=True``). Hierarchical
    metadata leaves omit ``uri``.
    """

    type: str
    name: str
    labels: NotRequired[list[str]]
    version: NotRequired[str]
    is_deleted: NotRequired[bool]
    uri: NotRequired[str]
    metadata_version: NotRequired[int]
    size: NotRequired[int]
    content_type: NotRequired[dict[str, str]]
    written_at: NotRequired[datetime.datetime]
    user_metadata: NotRequired[UserMetadata]

# ---------------------------------------------------------------------------
# LdsUri
# ---------------------------------------------------------------------------

class LdsUri:
    """A parsed liminal_ds URI identifying an item (optionally at a specific version).

    Supports absolute S3 (``lds://s3:{bucket}/{prefix}/{name}?version=...``),
    File (``lds://file:/{path}/{name}?version=...``) and relative
    (``{name}?version=...``) forms. A File URI embeds an absolute machine path
    and resolves only where that path holds the store.

    Examples::

        version = "LDS20260308.143022.518734Z.0123456789abcdef0123456789abcdef"
        uri = LdsUri.parse(f"features/extraction?version={version}")
        uri.name        # "features/extraction"
        uri.version     # "LDS20260308.143022.518734Z.0123456789abcdef0123456789abcdef"
        uri.is_absolute # False

        uri = LdsUri.relative("features/extraction", version)
        str(uri) == f"features/extraction?version={version}"  # True

        uri = LdsUri.absolute("s3://my-bucket/prefix", "features/extraction", version)
        str(uri)
        # "lds://s3:my-bucket/prefix/features/extraction?version=LDS20260308.143022.518734Z.0123456789abcdef0123456789abcdef"
    """

    @staticmethod
    def parse(s: str) -> LdsUri:
        """Parse a URI string (absolute or relative)."""
        ...

    @staticmethod
    def relative(name: str, version: str) -> LdsUri:
        """Create a relative URI pinned to a specific version."""
        ...

    @staticmethod
    def relative_unversioned(name: str) -> LdsUri:
        """Create a relative URI referring to the latest version (no version pinned)."""
        ...

    @staticmethod
    def absolute(root: str, name: str, version: str) -> LdsUri:
        """Create an absolute URI from a store root URL, item name, and version."""
        ...

    @staticmethod
    def absolute_unversioned(root: str, name: str) -> LdsUri:
        """Create an absolute URI from a store root, referring to the latest version."""
        ...

    @property
    def name(self) -> str:
        """Item name."""
        ...

    @property
    def version(self) -> str | None:
        """Version string, or ``None`` if unversioned."""
        ...

    @property
    def bucket(self) -> str | None:
        """S3 bucket, or ``None`` for relative and File URIs."""
        ...

    @property
    def prefix(self) -> str | None:
        """S3 key prefix or File store root path without its leading ``/``.
        ``None`` for relative URIs and absolute URIs constructed via :meth:`parse`
        (where the prefix/name boundary is ambiguous until resolution)."""
        ...

    @property
    def is_versioned(self) -> bool:
        """``True`` if this URI specifies a version."""
        ...

    @property
    def is_absolute(self) -> bool:
        """``True`` if this is an absolute URI (names a backend)."""
        ...

    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...

# ---------------------------------------------------------------------------
# LiminalDS
# ---------------------------------------------------------------------------

class LiminalDS:
    """Async S3-backed append-only data store.

    Construct directly (synchronous)::

        store = LiminalDS(["s3://my-bucket/prefix"])

    Or with the async factory (preferred in async code)::

        store = await LiminalDS.create(["s3://my-bucket/prefix"])

    Multiple layers are merged via last-writer-wins in full-version order
    (timestamp, then tail); writes go to the last layer.
    Versions have the form ``{timestamp}.{tail}`` and version arguments are strings.
    """

    def __init__(
        self,
        layers: list[str],
        *,
        clock_check: Literal["off", "warn", "error"] | None = None,
    ) -> None:
        """Create a store synchronously from one or more S3 root URLs.

        Blocks until AWS credentials are loaded. For use inside async
        code, prefer :meth:`create` instead.
        ``clock_check`` overrides the clock policy; ``None`` uses the environment/default.
        """
        ...

    @staticmethod
    async def create(
        layers: list[str],
        *,
        clock_check: Literal["off", "warn", "error"] | None = None,
    ) -> LiminalDS:
        """Async factory — creates a store from one or more S3 root URLs.

        Non-blocking alternative to direct instantiation — preferred
        when called from within an async context.
        ``clock_check`` overrides the clock policy; ``None`` uses the environment/default.
        """
        ...

    @property
    def layers(self) -> list[str]:
        """S3 root URLs for all layers."""
        ...

    # -- Untyped API ----------------------------------------------------------

    async def put(
        self,
        name: str,
        data: Any,
        content_type: Literal["json", "feather", "binary"],
        user_metadata: UserMetadata | None = None,
        mime_type: str | None = None,
        compression: PutCompression = "default",
    ) -> MetadataDict:
        """Store *data* under *name* with automatic serialization. Returns a metadata dict.

        ``user_metadata["parents"]`` may contain version-pinned URI strings.
        Use relative, versioned same-store parents so lineage survives copying
        the store to another root. Cross-store parents must be absolute and
        versioned. The store preserves parents as written. Unversioned
        parents are rejected. ``parents_from`` returns absolute metadata URIs
        unchanged; callers must explicitly choose relative same-store references.

        *data* may be a bytes-like object (``bytes``, ``bytearray``,
        ``memoryview``) for any content type, or a native Python object
        that is auto-serialized based on *content_type*:

        - ``"binary"`` — *data* must be bytes-like.
        - ``"json"`` — bytes-like data is stored directly; any other object
          is serialized via ``json.dumps`` (same path as :meth:`put_json`).
        - ``"feather"`` — bytes-like data is stored directly; a ``pyarrow``
          RecordBatch/Table is serialized via Feather; a ``pandas``
          DataFrame is first converted to a pyarrow Table (same path as
          :meth:`put_dataframe`).

        *compression* is used when ``content_type="feather"`` — for
        serializing objects and for recording the compression format in
        metadata.

        *name* may be a bare item name or an unversioned ``lds://`` URI
        matching the store's write layer.
        """
        ...

    async def put_feather(
        self,
        name: str,
        data: Any,
        compression: Compression = "lz4",
        user_metadata: UserMetadata | None = None,
    ) -> MetadataDict:
        """Store a pyarrow RecordBatch or Table. Returns a metadata dict.

        *name* may be a bare item name or an unversioned ``lds://`` URI
        matching the store's write layer.
        """
        ...

    async def get(
        self,
        name: str,
        version: str | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* with automatic deserialization. Returns ``(data, metadata_dict)``.

        The returned *data* type depends on the stored ``content_type``:

        - ``json`` → Python object (``dict``, ``list``, etc.)
        - ``feather`` → ``pyarrow.RecordBatch``
        - ``binary`` → ``bytes``

        *name* may be a bare item name or an ``lds://`` URI.
        """
        ...

    async def get_metadata(
        self,
        name: str,
        version: str | None = None,
    ) -> MetadataDict:
        """Fetch metadata for *name*, optionally at *version*, without
        downloading the data blob.

        *name* may be a bare item name or an ``lds://`` URI. A version may
        come from *version* or from the URI's ``?version=``, not both.

        Returns a metadata dict identical in shape to the one returned by
        :meth:`get`.  Raises ``KeyError`` if the item is not found.
        """
        ...

    async def stream(
        self,
        name: str,
        version: str | None = None,
        range: tuple[int, int] | None = None,
    ) -> tuple[MetadataDict, AsyncIterator[bytes]]:
        """Return metadata and an async iterator of raw stored bytes.

        Chunks are at most 8 MiB, never decoded or decompressed. The optional
        half-open ``(start, end)`` range uses non-negative byte offsets;
        ``end`` is clipped to the payload size. Resolution errors raise from
        the await (``KeyError`` for a missing or deleted version); chunk errors
        raise from the iterator.
        """
        ...

    async def get_feather(
        self,
        name: str,
        version: str | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* as a pyarrow RecordBatch. Returns ``(RecordBatch, metadata_dict)``.

        *name* may be a bare item name or an ``lds://`` URI.
        """
        ...

    async def put_dataframe(
        self,
        name: str,
        df: Any,
        compression: Compression = "lz4",
        preserve_index: bool = False,
        user_metadata: UserMetadata | None = None,
    ) -> MetadataDict:
        """Store a pandas DataFrame. Returns a metadata dict.

        *name* may be a bare item name or an unversioned ``lds://`` URI
        matching the store's write layer.
        """
        ...

    async def get_dataframe(
        self,
        name: str,
        version: str | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* as a pandas DataFrame. Returns ``(DataFrame, metadata_dict)``.

        *name* may be a bare item name or an ``lds://`` URI.
        """
        ...

    async def set_prefix_labels(
        self,
        prefix: str,
        *,
        add: list[str] = ...,
        remove: list[str] = ...,
    ) -> None:
        """Add and remove labels on one exact prefix, without inheritance.

        *prefix* must be store-relative, end in ``/``, and be neither a URI nor
        the root. Labels contain 1–40 characters from ``a-z``, ``0-9``, ``-``
        and ``_``. At most 16 labels are allowed when adding. Adds are written
        before removals, not atomically. Invalid arguments raise ``ValueError``.
        """
        ...

    async def get_prefix_labels(self, prefix: str) -> list[str]:
        """Return the labels of one exact prefix in byte order, without inheritance.

        *prefix* must be store-relative, end in ``/``, and be neither a URI nor
        the root. Labels contain 1–40 characters from ``a-z``, ``0-9``, ``-``
        and ``_``. Setting labels allows at most 16 when adding, and writes
        adds before removals, not atomically. Invalid arguments raise ``ValueError``.
        """
        ...

    @overload
    def list(
        self,
        prefix: str | None = None,
        include_deleted: bool = False,
        *,
        fetch_metadata: bool = False,
        hierarchical: bool = False,
        include_labels: Literal[True],
    ) -> AsyncIterator[PrefixEntryDict]: ...
    @overload
    def list(
        self,
        prefix: str | None = None,
        include_deleted: bool = False,
        *,
        fetch_metadata: Literal[False] = False,
        hierarchical: Literal[False] = False,
        include_labels: Literal[False] = False,
    ) -> AsyncIterator[ListEntryDict]: ...
    @overload
    def list(
        self,
        prefix: str | None = None,
        include_deleted: bool = False,
        *,
        fetch_metadata: Literal[True],
        hierarchical: Literal[False] = False,
        include_labels: Literal[False] = False,
    ) -> AsyncIterator[MetadataDict]: ...
    @overload
    def list(
        self,
        prefix: str | None = None,
        include_deleted: bool = False,
        *,
        fetch_metadata: bool = False,
        hierarchical: Literal[True],
        include_labels: bool = False,
    ) -> AsyncIterator[PrefixEntryDict]: ...
    def list(
        self,
        prefix: str | None = None,
        include_deleted: bool = False,
        *,
        fetch_metadata: bool = False,
        hierarchical: bool = False,
        include_labels: bool = False,
    ) -> (
        AsyncIterator[ListEntryDict] | AsyncIterator[MetadataDict] | AsyncIterator[PrefixEntryDict]
    ):
        """List all versions of all items matching *prefix*.

        Every ``(name, version)`` pair is yielded — callers that want only the
        latest version per item must reduce client-side.

        Returns an async iterator.  When *fetch_metadata* is ``False``
        (default), yields lightweight dicts with keys ``name``, ``version``,
        ``is_deleted``, ``uri`` — no extra S3 round-trips beyond
        ``ListObjectsV2`` pagination.

        When *fetch_metadata* is ``True``, yields full metadata dicts (adds
        ``metadata_version``, ``size``, ``content_type``, ``written_at``,
        ``user_metadata``).

        When *hierarchical* is ``True``, uses delimiter-based grouping.
        Directory prefixes are yielded as
        ``{"type": "directory", "name": "..."}`` dicts, interleaved with
        leaves in one byte-ordered stream. Leaf entries
        include a ``"type": "leaf"`` field in addition to the standard fields.

        When *include_labels* is ``True``, directory dicts include a ``labels``
        list (empty for unlabeled hierarchical directories). Flat listings also
        yield labeled prefixes as directory dicts, and add ``type="leaf"`` to
        each otherwise unchanged leaf, including its ``uri``. Labels apply only
        to the exact prefix; the listed prefix's own labels are not included.
        Leaves never gain a ``labels`` key. With the option disabled, directory
        dicts have no ``labels`` key.

        By default, deletion markers are excluded. Pass ``include_deleted=True``
        to include them.
        """
        ...

    @overload
    def get_history(
        self,
        name: str,
        fetch_metadata: Literal[False] = False,
        include_deleted: bool = False,
    ) -> AsyncIterator[ListEntryDict]: ...
    @overload
    def get_history(
        self,
        name: str,
        *,
        fetch_metadata: Literal[True],
        include_deleted: bool = False,
    ) -> AsyncIterator[MetadataDict]: ...
    def get_history(
        self,
        name: str,
        fetch_metadata: bool = False,
        include_deleted: bool = False,
    ) -> AsyncIterator[ListEntryDict] | AsyncIterator[MetadataDict]:
        """Return the full version history of *name*.

        *name* may be a bare item name or an ``lds://`` URI.

        Returns an async iterator.  When *fetch_metadata* is ``False``
        (default), yields lightweight dicts.  When ``True``, yields full
        metadata dicts.

        By default, deletion markers are excluded. Pass ``include_deleted=True``
        to include them.
        """
        ...

    async def delete(
        self,
        name: str,
        version: str,
    ) -> None:
        """Write a deletion marker for exactly one version of *name*.

        *name* may be a bare name, a relative URI, or an ``lds://`` URI
        matching the write layer. *version* is required and accepts only a full
        LDS version string. A URI containing
        ``?version=...`` raises ``ValueError`` because it also specifies a
        version alongside the required ``version`` argument.
        """
        ...

    def batch_delete(
        self,
        versions: list[tuple[str, str]] = ...,
        all_versions: list[str] = ...,
        prefixes: list[str] = ...,
        concurrency: int | None = None,
    ) -> AsyncIterator[DeleteOutcomeDict]:
        """Logically delete multiple items according to a spec.

        - **versions** — each ``(name, version)`` pair is looked up before writing
          its deletion marker.
          Multiple versions of the same item are supported.
        - **all_versions** — every live (non-deleted) version of each name
          is enumerated and deleted.
        - **prefixes** — live items matching each prefix are discovered and
          deleted.
        - **concurrency** — max in-flight lookups and marker writes (default 16).

        Returns an async iterator yielding ``name``, ``version`` (a full LDS
        version string or ``None``), and ``error`` (a message or ``None``).
        ``version`` is ``None`` for invalid names or listing failures that
        cannot be tied to a particular version.
        Outcomes arrive as writes finish, in any order. Each explicit ``versions``
        tuple and each live version actually yielded by ``all_versions`` or
        ``prefixes`` gets an outcome; repeated targets are not deduplicated.
        Expansion and writes overlap, so later listings may skip versions already
        deleted by this batch. Overlapping listings have no fixed outcome count.
        Expansion and results use bounded memory.
        """
        ...

    # -- Batch API ------------------------------------------------------------

    async def batch_get_metadata(
        self,
        uris: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[MetadataDict | Exception]:
        """Fetch metadata for multiple items concurrently.

        Returns a list of the same length as *uris*.  Each element is either
        a metadata dict (on success) or an exception object (on per-item failure).
        """
        ...

    async def batch_get_raw(
        self,
        uris: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[tuple[bytes, MetadataDict] | Exception]:
        """Fetch raw bytes for multiple items concurrently.

        Returns a list of the same length as *uris*.  Each element is either
        a ``(bytes, metadata_dict)`` tuple or an exception object.
        """
        ...

    async def batch_get_feather(
        self,
        uris: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[tuple[Any, MetadataDict] | Exception]:
        """Fetch and decode Feather items concurrently.

        Returns a list of the same length as *uris*.  Each element is either
        a ``(pyarrow.RecordBatch, metadata_dict)`` tuple or an exception object.
        """
        ...

    async def batch_get_json(
        self,
        uris: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[tuple[Any, MetadataDict] | Exception]:
        """Fetch and deserialize JSON items concurrently.

        Returns a list of the same length as *uris*.  Each element is either
        a ``(object, metadata_dict)`` tuple or an exception object.
        """
        ...

    async def batch_get(
        self,
        uris: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[tuple[Any, MetadataDict] | Exception]:
        """Fetch multiple items concurrently with automatic type-based deserialization.

        Each item is deserialized according to its stored ``content_type``:
        ``json`` → Python object, ``feather`` → ``pyarrow.RecordBatch``,
        ``binary`` → ``bytes``.

        Returns a list of the same length as *uris*.  Each element is either
        a ``(data, metadata_dict)`` tuple or an exception object.
        """
        ...

    # -- Typed methods --------------------------------------------------------

    async def put_json(
        self,
        name: str,
        data: Any,
        user_metadata: UserMetadata | None = None,
        *,
        compression: Compression = "none",
    ) -> MetadataDict:
        """Store a JSON-serializable Python object. Returns a metadata dict.

        *name* may be a bare item name or an unversioned ``lds://`` URI
        matching the store's write layer.
        """
        ...

    async def get_json(
        self,
        name: str,
        version: str | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* as a deserialized Python object. Returns ``(data, metadata_dict)``.

        *name* may be a bare item name or an ``lds://`` URI.
        """
        ...

# ---------------------------------------------------------------------------
# Module-level functions
# ---------------------------------------------------------------------------

def lds_to_datetime(cds: str) -> datetime.datetime:
    """Extract the UTC timestamp from a full LDS version string.

    Returns a timezone-aware UTC ``datetime.datetime``.
    """
    ...

async def get_lineage(
    stores: list[LiminalDS],
    name: str,
    *,
    version: str | None = None,
    depth: int | None = None,
    check_fresh: bool = False,
    concurrency: int | None = None,
) -> dict[str, dict[str, Any]]:
    """Walk the parent chain from *name* and return a lineage graph.

    Relative, versioned parents resolve against the store containing the child,
    preserving same-store lineage after copying to another root. Absolute,
    versioned cross-store parents resolve against the supplied stores. Graph
    keys are canonical, absolute, versioned URIs. Graph parent references become
    canonical only when those parents are fetched; depth-limited, unfetched
    parents remain as written. Stored metadata is unchanged.

    Parameters
    ----------
    stores:
        Stores to resolve URIs against (matched by longest prefix).
    name:
        Item name (e.g. ``"features/extraction"``) or absolute ``lds://``
        URI. Bare names are resolved by trying each store in order.
    version:
        Optional full LDS version string to pin the seed lookup.
    depth:
        Max hops to follow. ``None`` = full ancestry. ``0`` = seed only.
    check_fresh:
        When ``True``, calls ``get_history`` per unique item to populate
        ``latest_version``. **Warning:** incurs one extra S3 call per unique
        item in the graph.
    concurrency:
        Cap on in-flight S3 operations per store. Defaults to 64.

    Returns
    -------
    dict[str, LineageNode]
        Keyed by URI string. Each value has ``"metadata"``, ``"parents"``,
        ``"children"``, and ``"latest_version"`` fields.
    """
    ...

def _reset_log_filter_cache() -> None:
    """Reset the pyo3-log level cache.

    Call after changing Python logging configuration so that Rust log
    events respect the new levels.
    """
    ...

def _resolve_uri(uri: str, layer_roots: list[str]) -> tuple[str, str | None]:
    """Resolve a URI string against a list of S3 layer root URLs.

    Returns ``(item_name, version_str_or_None)``.
    Raises ``KeyError`` if an absolute URI does not match any layer root.
    """
    ...
