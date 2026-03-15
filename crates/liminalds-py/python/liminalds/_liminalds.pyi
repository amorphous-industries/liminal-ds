"""Type stubs for the liminalds._liminalds native extension module."""

import datetime
from typing import Any, Literal

# ---------------------------------------------------------------------------
# Shared type aliases
# ---------------------------------------------------------------------------

#: LDS timestamp string e.g. ``"LDS20260308.143022.518734Z"``.
LdsTimestampStr = str

#: Accepted version argument: an LDS timestamp string or a UTC datetime.
VersionArg = str | datetime.datetime

#: Accepted user_metadata argument: any JSON-serialisable value.
UserMetadata = Any

#: Valid Arrow compression values.
Compression = Literal["lz4", "zstd", "none"]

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
#   content_type     : dict[str, str]  – {"type": "json"|"arrow"|"binary"|"deleted", ...}
#   written_at       : datetime.datetime  (timezone-aware UTC)
#   user_metadata    : dict[str, Any] | None
#   uri              : str  (lds:// URI)

MetadataDict = dict[str, Any]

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
    def relative(name: str, version: str) -> LdsUri:
        """Create a relative URI pinned to a specific version."""
        ...

    @staticmethod
    def relative_unversioned(name: str) -> LdsUri:
        """Create a relative URI referring to the latest version (no version pinned)."""
        ...

    @staticmethod
    def absolute(s3_root: str, name: str, version: str) -> LdsUri:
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
# Typed accessors
# ---------------------------------------------------------------------------

class JsonAccessor:
    """Name-bound accessor for JSON data.

    Obtain via :meth:`LiminalDS.json`::

        js = store.json("config/settings")
        meta = await js.put({"key": "value"})
        data, meta = await js.get()
    """

    @property
    def name(self) -> str:
        """The item name this accessor is bound to."""
        ...

    async def put(
        self,
        data: Any,
        user_metadata: UserMetadata | None = None,
    ) -> MetadataDict:
        """Store a JSON-serializable Python object. Returns a metadata dict."""
        ...

    async def get(
        self,
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve and deserialize the item. Returns ``(data, metadata_dict)``."""
        ...

    async def list_versions(self) -> list[MetadataDict]:
        """List all versions of this item."""
        ...

    async def delete(self) -> None:
        """Write a deletion marker."""
        ...


class ArrowAccessor:
    """Name-bound accessor for Arrow (Feather v2) data.

    Obtain via :meth:`LiminalDS.arrow`::

        ar = store.arrow("models/embeddings")
        meta = await ar.put(record_batch)
        batch, meta = await ar.get()
        df, meta = await ar.get_pandas()
    """

    @property
    def name(self) -> str:
        """The item name this accessor is bound to."""
        ...

    @property
    def compression(self) -> str:
        """Compression algorithm in use (``"lz4"``, ``"zstd"``, or ``"none"``)."""
        ...

    async def put(
        self,
        data: Any,
        user_metadata: UserMetadata | None = None,
    ) -> MetadataDict:
        """Store a pyarrow RecordBatch or Table. Returns a metadata dict."""
        ...

    async def get(
        self,
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve as a pyarrow RecordBatch. Returns ``(RecordBatch, metadata_dict)``."""
        ...

    async def put_pandas(
        self,
        df: Any,
        preserve_index: bool = False,
        user_metadata: UserMetadata | None = None,
    ) -> MetadataDict:
        """Store a pandas DataFrame. Returns a metadata dict."""
        ...

    async def get_pandas(
        self,
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve as a pandas DataFrame. Returns ``(DataFrame, metadata_dict)``."""
        ...

    async def list_versions(self) -> list[MetadataDict]:
        """List all versions of this item."""
        ...

    async def delete(self) -> None:
        """Write a deletion marker."""
        ...


class BinaryAccessor:
    """Name-bound accessor for binary data.

    Obtain via :meth:`LiminalDS.binary`::

        bin = store.binary("attachments/report", mime_type="application/pdf")
        meta = await bin.put(pdf_bytes)
        data, meta = await bin.get()
    """

    @property
    def name(self) -> str:
        """The item name this accessor is bound to."""
        ...

    @property
    def mime_type(self) -> str:
        """The MIME type this accessor is locked to."""
        ...

    async def put(
        self,
        data: bytes,
        user_metadata: UserMetadata | None = None,
    ) -> MetadataDict:
        """Store binary data. Returns a metadata dict."""
        ...

    async def get(
        self,
        version: VersionArg | None = None,
    ) -> tuple[bytes, MetadataDict]:
        """Retrieve the binary payload. Returns ``(bytes, metadata_dict)``."""
        ...

    async def list_versions(self) -> list[MetadataDict]:
        """List all versions of this item."""
        ...

    async def delete(self) -> None:
        """Write a deletion marker."""
        ...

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
        data: bytes,
        content_type: Literal["json", "arrow", "binary"],
        user_metadata: UserMetadata | None = None,
        mime_type: str | None = None,
    ) -> MetadataDict:
        """Store raw bytes under *name*. Returns a metadata dict."""
        ...

    async def put_arrow(
        self,
        name: str,
        data: Any,
        compression: Compression = "lz4",
        user_metadata: UserMetadata | None = None,
    ) -> MetadataDict:
        """Store a pyarrow RecordBatch or Table. Returns a metadata dict."""
        ...

    async def get(
        self,
        name: str,
        version: VersionArg | None = None,
    ) -> tuple[bytes, MetadataDict]:
        """Retrieve *name* as raw bytes. Returns ``(bytes, metadata_dict)``."""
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

    async def get_arrow(
        self,
        name: str,
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* as a pyarrow RecordBatch. Returns ``(RecordBatch, metadata_dict)``."""
        ...

    async def put_pandas(
        self,
        name: str,
        df: Any,
        compression: Compression = "lz4",
        preserve_index: bool = False,
        user_metadata: UserMetadata | None = None,
    ) -> MetadataDict:
        """Store a pandas DataFrame. Returns a metadata dict."""
        ...

    async def get_pandas(
        self,
        name: str,
        version: VersionArg | None = None,
    ) -> tuple[Any, MetadataDict]:
        """Retrieve *name* as a pandas DataFrame. Returns ``(DataFrame, metadata_dict)``."""
        ...

    async def list(
        self,
        prefix: str | None = None,
    ) -> list[MetadataDict]:
        """List items, optionally filtered by *prefix*. Returns a list of metadata dicts."""
        ...

    async def list_versions(self, name: str) -> list[MetadataDict]:
        """List all versions of *name*. Returns a list of metadata dicts."""
        ...

    async def delete(self, name: str) -> None:
        """Write a deletion marker for *name*."""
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

    async def batch_get_arrow(
        self,
        uris: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[tuple[Any, MetadataDict] | Exception]:
        """Fetch and decode Arrow items concurrently.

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

    async def batch_get_auto(
        self,
        uris: list[str],
        *,
        concurrency: int | None = None,
    ) -> list[tuple[Any, MetadataDict] | Exception]:
        """Fetch multiple items concurrently with automatic type-based deserialization.

        Each item is deserialized according to its stored ``content_type``:
        ``json`` → Python object, ``arrow`` → ``pyarrow.RecordBatch``,
        ``binary`` → ``bytes``.

        Returns a list of the same length as *uris*.  Each element is either
        a ``(data, metadata_dict)`` tuple or an exception object.
        """
        ...

    # -- Typed accessor factories ---------------------------------------------

    def json(self, name: str) -> JsonAccessor:
        """Return a name-bound JSON accessor."""
        ...

    def arrow(self, name: str, compression: Compression = "lz4") -> ArrowAccessor:
        """Return a name-bound Arrow accessor."""
        ...

    def binary(
        self,
        name: str,
        mime_type: str = "application/octet-stream",
    ) -> BinaryAccessor:
        """Return a name-bound binary accessor."""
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

def _resolve_uri(uri: str, layer_roots: list[str]) -> tuple[str, str | None]:
    """Resolve a URI string against a list of S3 layer root URLs.

    Returns ``(item_name, version_str_or_None)``.
    Raises ``KeyError`` if an absolute URI does not match any layer root.
    """
    ...
