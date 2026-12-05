"""
===============================================================================
This file is auto-generated from the Async API modules, - do not edit manually!
===============================================================================
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, overload

from cognite.client import AsyncCogniteClient
from cognite.client._api.data_modeling.files import COGNITE_FILE_VIEW_ID
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client._sync_api_client import SyncAPIClient
from cognite.client.data_classes.data_modeling.ids import NodeId, ViewId
from cognite.client.data_classes.data_modeling.instances import InstanceSort, Node, NodeApply, NodeList
from cognite.client.data_classes.data_modeling.views import View
from cognite.client.data_classes.files import FileContentEncoding
from cognite.client.data_classes.filters import Filter
from cognite.client.utils._async_helpers import run_sync
from cognite.client.utils.useful_types import SequenceNotStr

if TYPE_CHECKING:
    from typing import BinaryIO


class SyncDataModelingFilesAPI(SyncAPIClient):
    """Auto-generated, do not modify manually."""

    def __init__(self, async_client: AsyncCogniteClient) -> None:
        self.__async_client = async_client

    def retrieve_download_urls(
        self,
        node_ids: NodeId | tuple[str, str] | Sequence[NodeId | tuple[str, str]],
        *,
        extended_expiration: bool = False,
    ) -> dict[NodeId, str]:
        """
        `Get download URLs for one or more files by instance ID <https://api-docs.cognite.com/20230101/tag/Files/operation/downloadLinks>`_.

        Note:
            If you pass instance IDs as tuple(s), the returned mapping will always use NodeIds as keys.

        Args:
            node_ids (NodeId | tuple[str, str] | Sequence[NodeId | tuple[str, str]]): Instance ID or list of instance IDs.
            extended_expiration (bool): Extend expiration time of download URL to 1 hour. Defaults to False.

        Returns:
            dict[NodeId, str]: Dictionary mapping each instance ID to its download URL.

        Examples:

            Get a download URL for a single file:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling import NodeId
                >>> client = CogniteClient()
                >>> urls = client.data_modeling.files.retrieve_download_urls(
                ...     NodeId("my-space", "my-file")
                ... )

            Get download URLs for multiple files:

                >>> urls = client.data_modeling.files.retrieve_download_urls(
                ...     [("my-space", "file-1"), ("my-space", "file-2")]
                ... )
        """
        return run_sync(
            self.__async_client.data_modeling.files.retrieve_download_urls(
                node_ids=node_ids, extended_expiration=extended_expiration
            )
        )

    def download(
        self,
        directory: Path,
        node_ids: NodeId | tuple[str, str] | Sequence[NodeId | tuple[str, str]],
        keep_directory_structure: bool = False,
        resolve_duplicate_file_names: bool = False,
    ) -> None:
        """
        `Download files by instance ID <https://api-docs.cognite.com/20230101/tag/Files/operation/downloadLinks>`_.

        Streams all files to disk one chunk at a time. By default, chunk size is dynamic to maximize
        throughput; set ``global_config.file_download_chunk_size`` (bytes) to enforce a fixed size.

        Args:
            directory (Path): Directory to download the file(s) to.
            node_ids (NodeId | tuple[str, str] | Sequence[NodeId | tuple[str, str]]): Instance ID or list of instance IDs.
            keep_directory_structure (bool): Whether to keep the directory hierarchy from CDF, creating subdirectories as needed.
            resolve_duplicate_file_names (bool): Whether to resolve duplicate file names by appending a number.

        Examples:

            Download files by instance ID into directory 'my_directory':

                >>> from pathlib import Path
                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling import NodeId
                >>> client = CogniteClient()
                >>> client.data_modeling.files.download(
                ...     directory=Path("my_directory"),
                ...     node_ids=[NodeId("my-space", "file-1"), NodeId("my-space", "file-2")],
                ... )
        """
        return run_sync(
            self.__async_client.data_modeling.files.download(
                directory=directory,
                node_ids=node_ids,
                keep_directory_structure=keep_directory_structure,
                resolve_duplicate_file_names=resolve_duplicate_file_names,
            )
        )

    def download_to_path(self, path: Path, node_id: NodeId | tuple[str, str]) -> None:
        """
        Download a file to a specific path by instance ID.

        Args:
            path (Path): Download to this path.
            node_id (NodeId | tuple[str, str]): Instance ID of the file to download.

        Examples:

            Download a file by instance ID:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling import NodeId
                >>> client = CogniteClient()
                >>> client.data_modeling.files.download_to_path(
                ...     Path("~/mydir/my_file.txt"), NodeId("my-space", "my-file")
                ... )
        """
        return run_sync(self.__async_client.data_modeling.files.download_to_path(path=path, node_id=node_id))

    def download_bytes(self, node_id: NodeId | tuple[str, str]) -> bytes:
        """
        Download a file as bytes by instance ID.

        Args:
            node_id (NodeId | tuple[str, str]): Instance ID of the file.

        Returns:
            bytes: The file content.

        Examples:

            Download a file's content into memory by instance ID:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling import NodeId
                >>> client = CogniteClient()
                >>> content = client.data_modeling.files.download_bytes(NodeId("my-space", "my-file"))
        """
        return run_sync(self.__async_client.data_modeling.files.download_bytes(node_id=node_id))

    def upload(self, path: Path, node: NodeApply, content_encoding: FileContentEncoding | None = None) -> None:
        """
        `Create a file node and upload content in one step <https://api-docs.cognite.com/20230101/tag/Files/operation/getUploadLink>`_.

        The node is created (or updated) via ``instances.apply``, then the file content is uploaded.

        Args:
            path (Path): Path to the file to upload.
            node (NodeApply): The file node to apply before uploading.
            content_encoding (FileContentEncoding | None): The encoding the content is already compressed with, e.g. 'gzip'. The SDK does not compress the content for you. Downloads of the file get a matching 'Content-Encoding' header.

        Examples:

            Create a file node and upload content:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling.cdm.v1 import CogniteFileApply
                >>> client = CogniteClient()
                >>> file_name = "Quarterly-Report.pdf"
                >>> client.data_modeling.files.upload(
                ...     Path(file_name),
                ...     CogniteFileApply(
                ...         space="my-space",
                ...         external_id="my-file",
                ...         name=file_name,
                ...         mime_type="application/pdf",
                ...     ),
                ... )
        """
        return run_sync(
            self.__async_client.data_modeling.files.upload(path=path, node=node, content_encoding=content_encoding)
        )

    def upload_bytes(
        self, content: str | bytes | BinaryIO, node: NodeApply, content_encoding: FileContentEncoding | None = None
    ) -> None:
        """
        Create a file node and upload in-memory content in one step.

        The node is created (or updated) via ``instances.apply``, then the content is uploaded.

        Args:
            content (str | bytes | BinaryIO): The content to upload.
            node (NodeApply): The file node to apply before uploading.
            content_encoding (FileContentEncoding | None): The encoding the content is already compressed with, e.g. 'gzip'. The SDK does not compress the content for you. Downloads of the file get a matching 'Content-Encoding' header.

        Examples:

            Create a file node and upload bytes:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling.cdm.v1 import CogniteFileApply
                >>> client = CogniteClient()
                >>> client.data_modeling.files.upload_bytes(
                ...     b"some important notes",
                ...     CogniteFileApply(
                ...         space="my-space",
                ...         external_id="my-file",
                ...         name="notes.txt",
                ...         mime_type="text/plain",
                ...     ),
                ... )
        """
        return run_sync(
            self.__async_client.data_modeling.files.upload_bytes(
                content=content, node=node, content_encoding=content_encoding
            )
        )

    def upload_content(
        self, path: Path, node_id: NodeId | tuple[str, str], content_encoding: FileContentEncoding | None = None
    ) -> None:
        """
        `Upload content to an existing file node by instance ID <https://api-docs.cognite.com/20230101/tag/Files/operation/getUploadLink>`_.

        Args:
            path (Path): Path to the file to upload.
            node_id (NodeId | tuple[str, str]): Instance ID of the file node.
            content_encoding (FileContentEncoding | None): The encoding the content is already compressed with, e.g. 'gzip'. The SDK does not compress the content for you. Downloads of the file get a matching 'Content-Encoding' header.

        Examples:

            Upload file content by instance ID:

                >>> from pathlib import Path
                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling import NodeId
                >>> client = CogniteClient()
                >>> client.data_modeling.files.upload_content(
                ...     Path("/path/to/file.txt"), NodeId("my-space", "my-file")
                ... )
        """
        return run_sync(
            self.__async_client.data_modeling.files.upload_content(
                path=path, node_id=node_id, content_encoding=content_encoding
            )
        )

    def upload_content_bytes(
        self,
        content: str | bytes | BinaryIO,
        node_id: NodeId | tuple[str, str],
        content_encoding: FileContentEncoding | None = None,
    ) -> None:
        """
        Upload bytes or string content to an existing file node by instance ID.

        Args:
            content (str | bytes | BinaryIO): The content to upload.
            node_id (NodeId | tuple[str, str]): Instance ID of the file node.
            content_encoding (FileContentEncoding | None): The encoding the content is already compressed with, e.g. 'gzip'. The SDK does not compress the content for you. Downloads of the file get a matching 'Content-Encoding' header.

        Examples:

            Upload bytes to an existing file node by instance ID:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling import NodeId
                >>> client = CogniteClient()
                >>> client.data_modeling.files.upload_content_bytes(
                ...     b"some content", NodeId("my-space", "my-file")
                ... )
        """
        return run_sync(
            self.__async_client.data_modeling.files.upload_content_bytes(
                content=content, node_id=node_id, content_encoding=content_encoding
            )
        )

    @overload
    def retrieve(
        self, node_ids: NodeId | tuple[str, str], *, source: View | ViewId | tuple[str, str, str] = COGNITE_FILE_VIEW_ID
    ) -> Node | None: ...

    @overload
    def retrieve(
        self,
        node_ids: Sequence[NodeId] | Sequence[tuple[str, str]],
        *,
        source: View | ViewId | tuple[str, str, str] = COGNITE_FILE_VIEW_ID,
    ) -> NodeList[Node]: ...

    def retrieve(
        self,
        node_ids: NodeId | tuple[str, str] | Sequence[NodeId] | Sequence[tuple[str, str]],
        *,
        source: View | ViewId | tuple[str, str, str] = COGNITE_FILE_VIEW_ID,
    ) -> Node | NodeList[Node] | None:
        """
        `Retrieve one or more files by instance ID <https://api-docs.cognite.com/20230101/tag/Instances/operation/byExternalIdsInstances>`_.

        Only nodes that are files (i.e. have data in the CogniteFile view) will be returned.
        If a single instance ID is requested and it is not found, ``None`` is returned.

        Args:
            node_ids (NodeId | tuple[str, str] | Sequence[NodeId] | Sequence[tuple[str, str]]): Single instance ID or a list of instance IDs.
            source (View | ViewId | tuple[str, str, str]): The view to fetch properties from. Defaults to CogniteFile.

        Returns:
            Node | NodeList[Node] | None: A single ``Node`` (or ``None`` if not found) when given a single identifier, or a ``NodeList`` when given a sequence.

        Examples:

            Retrieve a single file by instance ID:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.data_modeling import NodeId
                >>> client = CogniteClient()
                >>> res = client.data_modeling.files.retrieve(NodeId("my-space", "my-file"))

            Using a tuple shorthand:

                >>> res = client.data_modeling.files.retrieve(("my-space", "my-file"))

            Retrieve multiple file nodes:

                >>> res = client.data_modeling.files.retrieve(
                ...     [("my-space", "file-1"), ("my-space", "file-2")]
                ... )

            Fetch properties from a custom view (note, only files will be returned):

                >>> from cognite.client.data_classes.data_modeling import ViewId
                >>> res = client.data_modeling.files.retrieve(
                ...     NodeId("my-space", "my-file"),
                ...     source=ViewId("my-space", "MyFileExtension", "v1"),
                ... )
        """
        return run_sync(self.__async_client.data_modeling.files.retrieve(node_ids=node_ids, source=source))

    def list(
        self,
        *,
        source: View | ViewId | tuple[str, str, str] = COGNITE_FILE_VIEW_ID,
        space: str | SequenceNotStr[str] | None = None,
        sort: Sequence[InstanceSort | dict] | InstanceSort | dict | None = None,
        filter: Filter | dict[str, Any] | None = None,
        limit: int | None = DEFAULT_LIMIT_READ,
    ) -> NodeList[Node]:
        """
        `List file nodes <https://api-docs.cognite.com/20230101/tag/Instances/operation/advancedListInstance>`_.

        Only file nodes will be returned, regardless of the source passed.

        Args:
            source (View | ViewId | tuple[str, str, str]): The view to fetch properties from. Defaults to CogniteFile.
            space (str | SequenceNotStr[str] | None): Restrict results to this space (or list of spaces).
            sort (Sequence[InstanceSort | dict] | InstanceSort | dict | None): Sort order for the results.
            filter (Filter | dict[str, Any] | None): Advanced filter to apply. See :class:`~cognite.client.data_classes.filters`.
            limit (int | None): Maximum number of results to return. Defaults to 25. Set to -1, float("inf") or None to return all items.

        Returns:
            NodeList[Node]: The matching files.

        Examples:

            List a few files:

                >>> from cognite.client import CogniteClient
                >>> client = CogniteClient()
                >>> res = client.data_modeling.files.list(limit=5)

            List all files in a specific space:

                >>> res = client.data_modeling.files.list(space="my-space", limit=None)

            Fetch properties from a custom view (note, only files will be returned), and
            apply a custom filter on the file name:

                >>> from cognite.client.data_classes.data_modeling import ViewId
                >>> from cognite.client.data_classes import filters
                >>> view_id = ViewId("my-space", "MyFileExtension", "v1")
                >>> res = client.data_modeling.files.list(
                ...     source=view_id,
                ...     filter=filters.Prefix(view_id.as_property_ref("name"), "report"),
                ...     limit=None,
                ... )
        """
        return run_sync(
            self.__async_client.data_modeling.files.list(
                source=source, space=space, sort=sort, filter=filter, limit=limit
            )
        )
