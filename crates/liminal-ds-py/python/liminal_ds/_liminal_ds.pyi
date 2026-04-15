"""Type stubs for the liminal_ds._liminal_ds native extension module."""

import datetime
from collections.abc import AsyncIterator
from typing import Any, Literal, TypedDict, overload

# ---------------------------------------------------------------------------
# Shared type aliases
# ---------------------------------------------------------------------------

#: LDS timestamp string e.g. ``"LDS20260308.143022.518734Z"``.
LdsTimestampStr = str

#: Accepted version argument: an LDS timestamp string or a UTC datetime.
VersionArg = str | datetime.datetime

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
#   id               : str  (UUID)
#   name             : str
#   version          : str  (LDS timestamp)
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
# Returned by ``list`` / ``list_versions`` when ``fetch_metadata=False``
# (the default).  No extra S3 round-trips beyond ``ListObjectsV2``.

class ListEntryDict(TypedDict):
    """Lightweight listing entry returned when ``fetch_metadata=False``."""

    name: str
    version: str
    is_deleted: bool
    id: str
    uri: str

# ---------------------------------------------------------------------------
# LdsUri
# ---------------------------------------------------------------------------

class LdsUri:
    """A parsed liminal_ds URI identifying an item (optionally at a specific version).

    Supports both absolute (``lds://{bucket}/{prefix}/{name}?version=...``)
    and relative (``{name}?version=...``) forms.

    Examples::

        uri = LdsUri.parse("features/extraction?version=LDS20260308.143022.518734Z")
        uri.name        # "features/extraction"
        uri.version     # "LDS20260308.143022.518734Z"
        uri.is_absolute # False

        uri = LdsUri.relative("features/extraction", "LDS20260308.143022.518734Z")
        str(uri)  # "features/extraction?version=LDS20260308.143022.518734Z"

        uri = LdsUri.absolute(
            "s3://my-bucket/prefix", "features/extraction", "LDS20260308.143022.518734Z"
        )
        str(uri)
        # "lds://my-bucket/prefix/features/extraction?version=LDS20260308.143022.518734Z"
    """

    @staticmethod
    def parse(s: str) -> LdsUri:
        """Parse a URI string (absolute or relative)."""
        ...

    @staticmethod
    def relative(name: str, version: str, id: str | None = None) -> LdsUri:
        """Create a relative URI pinned to a specific version."""
        ...

    @staticmethod
    def relative_unversioned(name: str) -> LdsUri:
        """Create a relative URI referring to the latest version (no version pinned)."""
        ...

    @staticmethod
    def absolute(s3_root: str, name: str, version: str, id: str | None = None) -> LdsUri:
        """Create an absolute URI from an S3 root URL, item name, and version."""
        ...

    @staticmethod
    def absolute_unversioned(s3_root: str, name: str) -> LdsUri:
        """Create an absolute URI referring to the latest version (no version pinned)."""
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
    def id(self) -> str | None:
        """UUID of the item version, or ``None`` if not present."""
        ...

    @property
    def bucket(self) -> str | None:
        """S3 bucket, or ``None`` for relative URIs."""
        ...

    @property
    def prefix(self) -> str | None:
        """S3 key prefix, or ``None`` for relative URIs, bucket-only URIs, or
        absolute URIs constructed via :meth:`parse` (where the prefix/name
        boundary is ambiguous until the URI is resolved against a store)."""
        ...

    @property
    def is_versioned(self) -> bool:
        """``True`` if this URI specifies a version."""
        ...

    @property
    def is_absolute(self) -> bool:
        """``True`` if this is an absolute URI (has a bucket)."""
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

    Multiple layers are merged via last-writer-wins on LDS timestamp;
    writes go to the last layer.
    """

    def __init__(self, layers: list[str]) -> None:
        """Create a store synchronously from one or more S3 root URLs.

        Blocks until AWS credentials are loaded. For use inside async
        code, prefer :meth:`create` instead.
        """
        ...

    @staticmethod
    async def create(layers: list[str]) -> LiminalDS:
        """Async factory — creates a store from one or more S3 root URLs.

        Non-blocking alternative to direct instantiation — preferred
        when called from within an async context.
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
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* with automatic deserialization. Returns ``(data, metadata_dict)``.

        The returned *data* type depends on the stored ``content_type``:

        - ``json`` → Python object (``dict``, ``list``, etc.)
        - ``feather`` → ``pyarrow.RecordBatch``
        - ``binary`` → ``bytes``

        *name* may be a bare item name or an ``lds://`` URI.
        """
        ...

    async def get_by_id(self, id: str) -> tuple[Any, MetadataDict]:
        """Retrieve an item by UUID with automatic deserialization.

        Returns ``(data, metadata_dict)``.  Auto-deserializes based on stored
        content type (same as :meth:`get`).  Raises ``KeyError`` if no live
        item with this UUID exists.
        """
        ...

    async def get_metadata(self, uri: str) -> MetadataDict:
        """Fetch metadata for *uri* without downloading the data blob.

        *uri* may be a relative URI (``"name"`` or ``"name?version=..."``) or
        an absolute ``lds://`` URI.  Absolute URIs are resolved against the
        store's configured layers to strip the layer prefix.

        Returns a metadata dict identical in shape to the one returned by
        :meth:`get`.  Raises ``KeyError`` if the item is not found.
        """
        ...

    async def get_metadata_by_id(self, id: str) -> MetadataDict:
        """Fetch metadata for an item by UUID without downloading the data blob.

        *id* is a UUID string.  Returns a metadata dict identical in shape to
        the one returned by :meth:`get_metadata`.  Raises ``KeyError`` if no
        live item with this UUID exists.
        """
        ...

    async def get_feather(
        self,
        name: str,
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* as a pyarrow RecordBatch. Returns ``(RecordBatch, metadata_dict)``.

        *name* may be a bare item name or an ``lds://`` URI.
        """
        ...

    async def get_feather_by_id(self, id: str) -> tuple[Any, MetadataDict]:
        """Retrieve an item by UUID as a pyarrow RecordBatch.

        Returns ``(RecordBatch, metadata_dict)``.  Raises ``ValueError`` if the
        stored content type is not Feather.  Raises ``KeyError`` if no live item
        with this UUID exists.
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
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* as a pandas DataFrame. Returns ``(DataFrame, metadata_dict)``.

        *name* may be a bare item name or an ``lds://`` URI.
        """
        ...

    @overload
    def list(
        self,
        prefix: str | None = None,
        include_deleted: bool = False,
        fetch_metadata: Literal[False] = False,
    ) -> AsyncIterator[ListEntryDict]: ...
    @overload
    def list(
        self,
        prefix: str | None = None,
        include_deleted: bool = False,
        *,
        fetch_metadata: Literal[True],
    ) -> AsyncIterator[MetadataDict]: ...
    def list(
        self,
        prefix: str | None = None,
        include_deleted: bool = False,
        fetch_metadata: bool = False,
    ) -> AsyncIterator[ListEntryDict] | AsyncIterator[MetadataDict]:
        """List items, optionally filtered by *prefix*.

        Returns an async iterator.  When *fetch_metadata* is ``False``
        (default), yields lightweight dicts with keys ``name``, ``version``,
        ``is_deleted``, ``id``, ``uri`` — no extra S3 round-trips beyond
        ``ListObjectsV2`` pagination.

        When *fetch_metadata* is ``True``, yields full metadata dicts (adds
        ``id``, ``size``, ``content_type``, ``written_at``, ``user_metadata``,
        ``is_deleted``).

        By default, deletion markers are excluded. Pass ``include_deleted=True``
        to include them.
        """
        ...

    @overload
    def list_versions(
        self,
        name: str,
        fetch_metadata: Literal[False] = False,
    ) -> AsyncIterator[ListEntryDict]: ...
    @overload
    def list_versions(
        self,
        name: str,
        *,
        fetch_metadata: Literal[True],
    ) -> AsyncIterator[MetadataDict]: ...
    def list_versions(
        self,
        name: str,
        fetch_metadata: bool = False,
    ) -> AsyncIterator[ListEntryDict] | AsyncIterator[MetadataDict]:
        """List all versions of *name*.

        *name* may be a bare item name or an ``lds://`` URI.

        Returns an async iterator.  When *fetch_metadata* is ``False``
        (default), yields lightweight dicts.  When ``True``, yields full
        metadata dicts.
        """
        ...

    async def delete(self, name: str) -> None:
        """Write a deletion marker for *name*.

        *name* may be a bare item name or an unversioned ``lds://`` URI
        matching the store's write layer.
        """
        ...

    async def delete_by_id(self, id: str) -> None:
        """Delete an item by UUID. Writes a deletion marker.

        Raises ``KeyError`` if no live item with this UUID exists.
        """
        ...

    async def batch_delete(
        self,
        names: list[str] = ...,
        prefixes: list[str] = ...,
        concurrency: int | None = None,
    ) -> dict[str, list]:
        """Logically delete multiple items by name and/or prefix.

        For each name, a deletion marker is written directly.  For each prefix,
        live items matching the prefix are discovered and then deleted.

        Returns a dict with ``deleted`` (list of names) and ``errors``
        (list of ``(name, message)`` pairs).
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

    async def batch_get_metadata_by_id(
        self,
        ids: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[MetadataDict | Exception]:
        """Fetch metadata for multiple items by UUID concurrently.

        Each element of *ids* is a UUID string.  Returns a list of the same
        length as *ids*.  Each element is either a metadata dict (on success)
        or an exception object (on per-item failure).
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

    async def batch_get_by_id(
        self,
        ids: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[tuple[Any, MetadataDict] | Exception]:
        """Fetch multiple items by UUID concurrently with automatic deserialization.

        Each element of *ids* is a UUID string.  Returns a list of the same
        length as *ids*.  Each element is either a ``(data, metadata_dict)``
        tuple or an exception object.
        """
        ...

    async def batch_delete_by_id(
        self,
        ids: list[str],
        *,
        concurrency: int | None = None,
    ) -> dict[str, list]:
        """Delete multiple items by UUID concurrently.

        Returns a dict with ``deleted`` (list of UUID strings) and ``errors``
        (list of ``(id, message)`` pairs).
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
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* as a deserialized Python object. Returns ``(data, metadata_dict)``.

        *name* may be a bare item name or an ``lds://`` URI.
        """
        ...

    async def get_json_by_id(self, id: str) -> tuple[Any, MetadataDict]:
        """Retrieve an item by UUID as a deserialized JSON value.

        Returns ``(data, metadata_dict)``.  Raises ``ValueError`` if the stored
        content type is not JSON.  Raises ``KeyError`` if no live item with this
        UUID exists.
        """
        ...

# ---------------------------------------------------------------------------
# Module-level functions
# ---------------------------------------------------------------------------

def lds_to_datetime(cds: str) -> datetime.datetime:
    """Convert a LDS timestamp string to a timezone-aware UTC ``datetime.datetime``."""
    ...

def datetime_to_lds(dt: datetime.datetime) -> str:
    """Convert a timezone-aware ``datetime.datetime`` to a LDS timestamp string."""
    ...

async def get_lineage(
    stores: list[LiminalDS],
    name: str,
    *,
    version: str | datetime.datetime | None = None,
    depth: int | None = None,
    check_fresh: bool = False,
    concurrency: int | None = None,
) -> dict[str, dict[str, Any]]:
    """Walk the parent chain from *name* and return a lineage graph.

    Parameters
    ----------
    stores:
        Stores to resolve URIs against (matched by longest prefix).
    name:
        Item name (e.g. ``"features/extraction"``) or absolute ``lds://``
        URI. Bare names are resolved by trying each store in order.
    version:
        Optional version to pin the seed lookup. Accepts an LDS timestamp
        string or a timezone-aware ``datetime``.
    depth:
        Max hops to follow. ``None`` = full ancestry. ``0`` = seed only.
    check_fresh:
        When ``True``, calls ``list_versions`` per unique item to populate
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
